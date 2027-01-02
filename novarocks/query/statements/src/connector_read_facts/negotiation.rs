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

//! Negotiating and freezing one query's connector reads.
//!
//! This is the fourth kind of question the compiler asks, and the only one
//! that is not a lookup. The other three ask an owner what is already true;
//! this one asks a connector what it will take on, and then commits it. What it
//! commits is what the plan is built against, so it happens exactly once per
//! scan and cannot be re-asked later with a different answer.
//!
//! Negotiation offers the whole list at once - projection, then filter, then
//! limit - because order is part of the question: a limit means one thing above
//! a filter and another below it. The connector answers each offer in turn, and
//! only an answer that says `Exact` relieves the engine of that work.
//!
//! Freezing yields two things of different kinds, and they leave here by
//! different doors. The static facts become the read's contract and travel with
//! the plan to every worker. The capability to perform the read belongs to this
//! attempt alone: it is deposited the moment it is taken and never appears in a
//! fact, a plan, or anything encoded.

use super::ConnectorReadError;
use super::control_binding;

use crate::preparation::bindings::{
    BindingScope, CatalogBindings, QueryFrozenCohortRead, QueryScanMaterialization,
    QueryTableBinding,
};
use novarocks_sql::binding::SqlTableBindingId;

/// Read only through the generation retained at planning.
pub trait PlanningReads: Send + Sync {
    fn read_for_planning_pin(
        &self,
        pin: &ConnectorControlPlanningPin,
    ) -> Result<ConnectorControlReadBinding, ConnectorError>;
}
/// A read can consult admitted tokens. It cannot add or replace table bindings.
pub trait ReadBindings: Send + Sync {
    fn access_context(
        &self,
        id: SqlTableBindingId,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorRequestContext, String>;
    fn binding(&self, id: SqlTableBindingId) -> Result<Arc<QueryTableBinding>, String>;
    fn frozen_read_input(
        &self,
        id: SqlTableBindingId,
        input: QueryFrozenReadInput,
    ) -> Result<QueryScanMaterialization, String>;
    fn frozen_cohort_read(
        &self,
        id: SqlTableBindingId,
        input: QueryFrozenReadInput,
    ) -> Result<QueryFrozenCohortRead, String>;
}
impl<C: CatalogBindings, M: Default> ReadBindings for BindingScope<C, M>
where
    Self: Send + Sync,
{
    fn access_context(
        &self,
        id: SqlTableBindingId,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorRequestContext, String> {
        self.context_for_binding(id, context)
    }
    fn binding(&self, id: SqlTableBindingId) -> Result<Arc<QueryTableBinding>, String> {
        self.binding(id)
    }
    fn frozen_read_input(
        &self,
        id: SqlTableBindingId,
        input: QueryFrozenReadInput,
    ) -> Result<QueryScanMaterialization, String> {
        self.frozen_read_input(id, input)
    }
    fn frozen_cohort_read(
        &self,
        id: SqlTableBindingId,
        input: QueryFrozenReadInput,
    ) -> Result<QueryFrozenCohortRead, String> {
        self.frozen_cohort_read(id, input)
    }
}

use novarocks_coordination::RuntimeSplitPlacement;

#[cfg(any(test, feature = "test-support"))]
use crate::internal_result_cpu::InternalResultCpu;
use crate::internal_result_cpu::{ConnectorCreatorCpuSource, ConnectorReadCpuJob};
use crate::preparation::connector_io::ConnectorBlockingIoResponsibility;
use crate::wake::StatusIntakeWake;
use futures::task::AtomicWaker;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;

use crate::preparation::{
    ConnectorReadFactPort, FrozenReadAccess, ReadAccessDeposit, ReadAccessSink,
};
use crate::sql::session::registry::SessionPropertyInputs;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::read_stack::negotiation::{
    ReadFreezeRequest, ReadNegotiated, ReadNegotiation, ReadPushdownDisposition, ReadPushdownOp,
    ReadPushdownOutcome,
};
use novarocks_connector_api::connector::read_stack::runtime::ConnectorReadAssignment;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnBinding, ConnectorReadColumnHandle, ConnectorReadConstraint,
    ConnectorReadMetadata, ConnectorReadPublicSchema, ConnectorReadRelationPurpose,
    ConnectorReadRequestControl, ConnectorReadTableHandle, ConnectorSession, SchemaTableName,
};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlReadBinding, ConnectorOperationControl,
    ConnectorPlanningContext, ConnectorReadWireEncoder, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorReadRelationVersion;
use novarocks_connector_types::{
    ConnectorError, ConnectorExpression, ConnectorReadDistribution, ConnectorReadMetadataKind,
    ConnectorReadMetadataRequest, ConnectorReadMetadataVersion, ConnectorReadNullOrdering,
    ConnectorReadProperties, ConnectorReadSelector, ConnectorReadSortDirection, ConnectorValueType,
    Constraint, Domain, LocalConnectorBindingKey, Range, TupleDomain, ValueSet,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadReference, ExactInputVersion, NullOrdering,
    SortDirection,
};
use novarocks_plan_codec::physical_connector_read_v2::{
    DomainProjectionError, domain_scalar_bytes,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use novarocks_sql::compiler::ScanFilterDecision;
use novarocks_sql::compiler::{
    ConnectorReadColumnFact, ConnectorReadColumnNeed, ConnectorReadFact, ConnectorReadLimitFact,
    ConnectorReadNeed, ConnectorReadPredicateFact, ConnectorReadRelationNeed,
    ConnectorReadRequestBinding, ConnectorReadStaticContract, ConnectorReadVersionNeed,
    ProjectedReadDistribution, ProjectedReadOrderingKey, ProjectedReadProperties,
};
use novarocks_sql::planning::catalog::MetadataTableKind;

use crate::blocking_io::ConnectorBlockingIoSupervisor;
use crate::preparation::bindings::QueryFrozenReadInput;
use crate::preparation::request::until_stopped;

/// Variable names offered to a connector for one read's projection.
///
/// They are positional on purpose: the connector is being asked about the
/// request's own dense ordinals, not about anything the query calls a column.
const READ_VARIABLE_PREFIX: &str = "r";

use crate::preparation::attempt_access::FrozenConnectorReadAccess;
use crate::preparation::package_reads::FrozenReadEncoding;

use crate::preparation::ConnectorCreatorMode;
mod relations;
pub struct CoordinatorConnectorReadFacts {
    relations: relations::Relations,
    apply_operations_bytes: usize,
    creator_mode: ConnectorCreatorMode,
    for_analyze: bool,
    read_purpose: ConnectorReadRelationPurpose,
    control: Arc<dyn PlanningReads>,
    bindings: Arc<dyn ReadBindings>,
    session: ConnectorSession,
    session_properties: Arc<SessionPropertyInputs>,
    context: ConnectorRequestContext,
    blocking: ConnectorBlockingIoSupervisor,
    capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    source: tokio::sync::Mutex<ConnectorCreatorSource>,
    closing: AtomicBool,
    wake: Arc<ConnectorCreatorWake>,
    #[cfg(any(test, feature = "test-support"))]
    fixture_cpu: Option<InternalResultCpu>,
}

#[derive(Default)]
struct ConnectorCreatorSource {
    creator_request: Option<novarocks_connector_api::connector::ConnectorIoRequest>,
    creator_permit: Option<novarocks_connector_api::connector::ConnectorIoPermit>,
    responsibility: Option<ConnectorBlockingIoResponsibility>,
    prepared: Option<PreparedConnectorRead>,
    job: Option<ConnectorReadCpuJob>,
    result: Option<Result<ConnectorReadFact, ConnectorReadError>>,
}
#[derive(Default)]
pub struct ConnectorCreatorWake(pub AtomicWaker);
impl std::fmt::Debug for ConnectorCreatorWake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConnectorCreatorWake")
    }
}
impl StatusIntakeWake for ConnectorCreatorWake {
    fn wake(&self) {
        self.0.wake();
    }
}

impl CoordinatorConnectorReadFacts {
    pub fn binding_only(
        apply_operations_bytes: usize,
        control: Arc<impl PlanningReads + 'static>,
        bindings: Arc<impl ReadBindings + 'static>,
        session: ConnectorSession,
        session_properties: Arc<SessionPropertyInputs>,
        context: ConnectorRequestContext,
        blocking: ConnectorBlockingIoSupervisor,
        capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    ) -> Self {
        Self {
            apply_operations_bytes,
            creator_mode: ConnectorCreatorMode::BindingOnly,
            for_analyze: false,
            read_purpose: ConnectorReadRelationPurpose::FullObservation,
            control,
            bindings,
            session,
            session_properties,
            context,
            blocking,
            capacity,
            relations: Default::default(),
            source: tokio::sync::Mutex::new(ConnectorCreatorSource::default()),
            closing: AtomicBool::new(false),
            wake: Arc::new(ConnectorCreatorWake::default()),
            #[cfg(any(test, feature = "test-support"))]
            fixture_cpu: None,
        }
    }
    pub fn for_analyze(mut self) -> Self {
        self.for_analyze = true;
        self
    }

    pub fn with_creator_mode(mut self, mode: ConnectorCreatorMode) -> Self {
        self.creator_mode = mode;
        self
    }
    pub fn with_read_purpose(mut self, read_purpose: ConnectorReadRelationPurpose) -> Self {
        self.read_purpose = read_purpose;
        self
    }
    /// Explicit unqualified Counted fixture. Production never takes this path.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_cpu_fixture(mut self, cpu: InternalResultCpu) -> Self {
        self.fixture_cpu = Some(cpu);
        self
    }
    pub fn begin_local_close(&self) {
        self.closing.store(true, Ordering::Release);
        self.wake.wake();
    }
    /// This borrows the same source/job. Cancelling this wait never detaches or
    /// replaces its original worker receipt or forwarder JoinHandle.
    pub async fn join_local_closed(&self) -> Result<(), Arc<dyn std::error::Error + Send + Sync>> {
        self.begin_local_close();
        let mut source = self.source.lock().await;
        self.relations.lock().await.clear();
        if let Some(job) = source.job.as_mut() {
            job.close().await?;
        }
        source.job.take();
        source.prepared.take();
        source.responsibility.take();
        drop(source.creator_request.take());
        drop(source.creator_permit.take());
        Ok(())
    }
    #[cfg(any(test, feature = "test-support"))]
    pub async fn fixture_worker_failure_is<T: std::any::Any>(&self) -> bool {
        self.source
            .lock()
            .await
            .job
            .as_ref()
            .is_some_and(ConnectorReadCpuJob::fixture_worker_failure_is::<T>)
    }
    /// Return the SAME joined job to the fixture for explicit disposition.
    /// Refusal preserves the original field; no foreign Drop runs in this lock.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn take_joined_for_fixture_disposition(
        &self,
        observed: &crate::api::StatementBackendHealthFailure,
    ) -> Result<crate::internal_result_cpu::ConnectorCreatorFixtureDisposition, &'static str> {
        let mut source = self.source.lock().await;
        source
            .job
            .as_mut()
            .ok_or("fixture has no original creator job")?
            .take_joined_for_fixture_disposition(observed)
    }
}

impl CoordinatorConnectorReadFacts {
    /// What a freeze leaves this role: the ability to reacquire exactly the
    /// handle that was frozen, for one attempt, and the connector-side half of
    /// that read's wire form. Neither holds a secret and neither offers a way
    /// to choose a different read.
    pub async fn resolve_connector_reads_typed(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<Vec<ConnectorReadFact>, ConnectorReadError> {
        let mut facts = Vec::with_capacity(needs.len());
        // One original Source serializes its pure creators. This private body
        // lock is never acquired by the worker; no statement/Core/registry lock spans
        // Connector calls, publication, notification, actual Drop or an await.
        let mut source = self.source.lock().await;
        for need in needs {
            if self.closing.load(Ordering::Acquire) {
                return Err("connector read source is closing".into());
            }
            // An interrupted previous borrow is not another request. Its same
            // job/output/cause must be observed/closed by this original owner.
            if source.job.is_some() || source.prepared.is_some() {
                if let Some(cause) = source
                    .job
                    .as_ref()
                    .and_then(ConnectorReadCpuJob::health_failure)
                {
                    return Err(ConnectorReadError::ActualExit(
                        crate::api::StatementBackendHealthFailure::actual_exit_unproven(
                            "completion Connector creator actual exit is unproven",
                            cause,
                        ),
                    ));
                }
                return Err("connector read source has an unresolved creator".into());
            }
            let cpu = {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(cpu) = &self.fixture_cpu {
                    cpu.clone()
                } else {
                    self.blocking
                        .connector_creator_cpu()
                        .map_err(ConnectorReadError::from)?
                }
                #[cfg(not(any(test, feature = "test-support")))]
                self.blocking
                    .connector_creator_cpu()
                    .map_err(ConnectorReadError::from)?
            };
            let fixture = {
                #[cfg(any(test, feature = "test-support"))]
                {
                    self.fixture_cpu.is_some()
                }
                #[cfg(not(any(test, feature = "test-support")))]
                {
                    false
                }
            };
            if fixture {
                source.responsibility = Some(
                    ConnectorBlockingIoResponsibility::admit(
                        self.capacity.scope(),
                        &self.capacity.window_alias(),
                    )
                    .map_err(ConnectorReadError::from)?,
                );
            } else {
                // Catalog resolution already retained this exact admitted
                // generation. Read only its pure route facts; do not construct
                // a request-bound control or perform Connector I/O yet.
                let admitted = self.bindings.binding(need.binding())?;
                let lease = admitted.admission.exact_planning_pin()?;
                let read = self
                    .control
                    .read_for_planning_pin(&lease)
                    .map_err(ConnectorReadError::from)?;
                let factory = read.request_factory().ok_or_else(|| {
                    ConnectorReadError::Contract({
                        "connector creator has no exact request control factory".to_owned()
                    })
                })?;
                let dependencies = control_binding::planning_dependencies(factory.as_ref())?;
                if self.creator_mode == ConnectorCreatorMode::GovernedReadIo {
                    let io = self
                        .context
                        .io_admission()
                        .and_then(|p| p.upgrade())
                        .ok_or_else(|| {
                            ConnectorReadError::Contract({
                                "read Connector source has no original I/O owner".to_owned()
                            })
                        })?;
                    let profile =
                    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::from_geometry(
                        factory.planning_io_geometry().map_err(ConnectorReadError::from)?,
                        dependencies,
                    )
                    .map_err(ConnectorReadError::from)?;
                    io.configure_read_source(&profile)
                        .map_err(ConnectorReadError::from)?;
                    std::future::poll_fn(|cx| io.poll_read_source_ready(cx))
                        .await
                        .map_err(ConnectorReadError::from)?;
                    // Exact factory service facts are joined into the SAME Root
                    // payload/action D before the child can retain this creator.
                    for dependency in profile.initial_dependencies() {
                        source.creator_request = Some(
                            io.request(dependency.clone())
                                .map_err(ConnectorReadError::from)?,
                        );
                        std::future::poll_fn(|cx| {
                            let ConnectorCreatorSource {
                                creator_request,
                                creator_permit,
                                ..
                            } = &mut *source;
                            creator_request
                                .as_ref()
                                .expect("same creator request")
                                .poll_admitted_in(creator_permit, cx)
                        })
                        .await
                        .map_err(ConnectorReadError::from)?;
                        drop(source.creator_request.take());
                        drop(source.creator_permit.take());
                    }
                }
                source.responsibility = Some(
                    ConnectorBlockingIoResponsibility::admit(
                        self.capacity.scope(),
                        &self.capacity.window_alias(),
                    )
                    .map_err(ConnectorReadError::from)?,
                );
            }
            // Original admission precedes need/context/deposit capture. The
            // original opening remains in this source across async prepare.
            source.prepared = Some(begin_one_read(
                need.clone(),
                self.control.as_ref(),
                self.bindings.as_ref(),
                &self.context,
                self.read_purpose,
            )?);
            let prepared = source.prepared.as_mut().expect("stable opening");
            if !self.for_analyze
                && matches!(
                    need.relation(),
                    ConnectorReadRelationNeed::Data {
                        version: ConnectorReadVersionNeed::Current,
                        ..
                    }
                )
                && prepared.opening.original_reference.is_none()
            {
                prepared.opening.require_partition_filter = partition_filter_required(
                    &self.session_properties,
                    &prepared.opening.planning_pin,
                    prepared.opening.table.schema_name(),
                )?;
            }
            let session = bound_read_session(
                &self.session,
                &self.session_properties,
                &prepared.opening.planning_pin,
            )?;
            if let Some(id) = need.selected_relation() {
                prepared.observation = Some(self.selected(id, prepared, &session).await?);
            } else {
                until_stopped(&self.context, prepare_observation(prepared, &session)).await?;
            }
            let responsibility = source.responsibility.as_ref().expect("same original child");
            let scope = responsibility.scope().map_err(ConnectorReadError::from)?;
            #[cfg(any(test, feature = "test-support"))]
            let action = if fixture {
                ConnectorCreatorCpuSource::UnqualifiedFixture
            } else {
                ConnectorCreatorCpuSource::Bound(
                    cpu.connector_creator_source(&scope)
                        .map_err(ConnectorReadError::from)?,
                )
            };
            #[cfg(not(any(test, feature = "test-support")))]
            let action = ConnectorCreatorCpuSource::Bound(
                cpu.connector_creator_source(&scope)
                    .map_err(ConnectorReadError::from)?,
            );
            let window = responsibility.window().map_err(ConnectorReadError::from)?;
            let backing = responsibility.retain_backing();
            let cancellation =
                crate::cancellation::QueryCancellationView::governed(scope.cancellation(), None);
            let input = ConnectorReadCreatorInput::new(
                self.apply_operations_bytes,
                source.prepared.take().expect("stable prepared input"),
                session,
                self.context.clone(),
                taken.deposits(),
            );
            source.job = Some(cpu.submit_connector_creator(
                input,
                window,
                backing,
                action,
                cancellation,
                &tokio::runtime::Handle::current(),
                self.wake.clone(),
            ));
            let ConnectorCreatorSource { job, result, .. } = &mut *source;
            std::future::poll_fn(|cx| {
                self.wake.0.register(cx.waker());
                job.as_mut()
                    .expect("stable original CPU job")
                    .poll_finish_in(cx, result)
            })
            .await
            .map_err(|cause| {
                ConnectorReadError::ActualExit(
                    crate::api::StatementBackendHealthFailure::actual_exit_unproven(
                        "completion Connector creator actual exit is unproven",
                        cause,
                    ),
                )
            })?;
            // Result is already stable before input/worker retirement callbacks.
            // Only a genuinely joined, healthy original job is removed here.
            source.job.take();
            source.responsibility.take();
            drop(source.creator_request.take());
            drop(source.creator_permit.take());
            facts.push(
                source
                    .result
                    .take()
                    .expect("same original result receiver")?,
            );
        }
        self.relations.lock().await.clear();
        Ok(facts)
    }
}

/// Resolve policy at the pinned catalog generation. Schema arrays are FE-only
/// and are never forwarded as scalar Worker session properties.
pub fn partition_filter_required(
    properties: &SessionPropertyInputs,
    pin: &ConnectorControlPlanningPin,
    schema: &str,
) -> Result<bool, ConnectorError> {
    use crate::sql::session::registry::SessionPropertyValue as S;
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
    };
    const REQUIRED: &str = "query_partition_filter_required";
    const SCHEMAS: &str = "query_partition_filter_required_schemas";
    let binding = pin.binding();
    let defaults = binding.session_defaults();
    let Some(default) = defaults.get(REQUIRED) else {
        return Ok(false);
    };
    let key = LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    let invalid = || {
        ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
            "Invalid admitted partition filter settings",
        )
    };
    let enabled = match (
        properties.read_catalog_override_for_binding(&key, REQUIRED),
        default,
    ) {
        (Some(S::Boolean(enabled)), _)
        | (None, D::Public(V::Boolean(enabled)) | D::Private(V::Boolean(enabled))) => *enabled,
        _ => return Err(invalid()),
    };
    if !enabled {
        return Ok(false);
    }
    let schema = schema.to_lowercase();
    match (
        properties.read_catalog_override_for_binding(&key, SCHEMAS),
        defaults.get(SCHEMAS),
    ) {
        (Some(S::ArrayVarchar(names)), _) => {
            Ok(names.is_empty() || names.iter().flatten().any(|name| name == &schema))
        }
        (None, Some(D::Public(V::SchemaNames(names)) | D::Private(V::SchemaNames(names)))) => {
            Ok(names.is_empty() || names.contains(&schema))
        }
        _ => Err(invalid()),
    }
}

pub fn bound_read_session(
    session: &ConnectorSession,
    properties: &SessionPropertyInputs,
    pin: &ConnectorControlPlanningPin,
) -> Result<ConnectorSession, ConnectorError> {
    let key = LocalConnectorBindingKey {
        catalog_name: pin.binding().descriptor().catalog_name.clone(),
        incarnation: pin.binding().incarnation(),
    };
    session.clone().try_with_properties(
        properties.connector_catalog_overrides_for_binding(&key, pin.control_runtime_id()),
    )
}

/// What this request admitted for the relation one read names.
///
/// The two are not interchangeable. A relation is admitted as a
/// materialization -- a table, a schema and the generation it was resolved
/// through -- and the version the read names picks which one. A cohort is
/// admitted as itself: the files or the group *are* the read, and the only
/// thing a name and a version would select is a different read.
pub enum AdmittedRead {
    Relation(crate::preparation::bindings::QueryScanMaterialization),
    RowMutationCurrent {
        materialization: crate::preparation::bindings::QueryScanMaterialization,
        source: novarocks_connector_api::connector::ConnectorRowMutationCurrent,
    },
    RowMutationMatch {
        materialization: crate::preparation::bindings::QueryScanMaterialization,
        original_identity: novarocks_connector_types::ConnectorTableIdentity,
        original_source: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
        snapshot_id: Option<i64>,
        preparation_identity:
            novarocks_connector_api::connector::ConnectorRowMutationPreparationIdentity,
        source_schema_digest: [u8; 32],
    },
    PreparedSource(Arc<crate::preparation::bindings::QueryPreparedSourceRead>),
    MvTarget {
        materialization: crate::preparation::bindings::QueryScanMaterialization,
        object_id: novarocks_connector_types::ConnectorTableObjectId,
        original_source: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    },
    Cohort(crate::preparation::bindings::QueryFrozenCohortRead),
}

impl AdmittedRead {
    /// The generation this read was admitted through, and the only one it may
    /// be frozen through.
    fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        match self {
            Self::Relation(materialization)
            | Self::RowMutationCurrent {
                materialization, ..
            }
            | Self::RowMutationMatch {
                materialization, ..
            }
            | Self::MvTarget {
                materialization, ..
            } => &materialization.planning_pin,
            Self::Cohort(cohort) => cohort.planning_pin(),
            Self::PreparedSource(source) => &source.planning,
        }
    }

    /// The relation to ask the connector about.
    ///
    /// For a relation read that is the name the plan carries, put back
    /// together with the metadata suffix when the read names a metadata
    /// relation. For a cohort it is the connector's own name for the relation
    /// the cohort was frozen from: the name in the plan is query-local and
    /// synthetic, so it names nothing a connector could resolve.
    fn connector_relation(
        &self,
        relation: &ConnectorReadRelationNeed,
    ) -> Result<SchemaTableName, ConnectorReadError> {
        use crate::preparation::bindings::QueryFrozenCohortRead;

        let (namespace, table) = match self {
            Self::PreparedSource(source) => return Ok(source.receipt.request().name().clone()),
            Self::RowMutationMatch {
                original_identity, ..
            } => (
                original_identity.namespace.to_string(),
                original_identity.table.to_string(),
            ),
            Self::Relation(_) | Self::RowMutationCurrent { .. } | Self::MvTarget { .. } => {
                let identity = relation_identity(relation);
                (
                    identity.namespace.clone(),
                    connector_relation_name(relation)?,
                )
            }
            Self::Cohort(QueryFrozenCohortRead::PinnedFileSet(read)) => (
                read.pinned.namespace().to_string(),
                read.pinned.table().to_string(),
            ),
        };
        SchemaTableName::try_new(&namespace, &table).map_err(ConnectorReadError::from)
    }
}

/// The original admitted materialization, exact planning generation, request
/// control and Connector name retained together across physical observation.
pub struct ReadOpening {
    pub table: SchemaTableName,
    require_partition_filter: bool,
    pub request_control: ConnectorReadRequestControl,
    pub read: ConnectorControlReadBinding,
    pub planning_pin: ConnectorControlPlanningPin,
    // Keep the original admitted materialization/generation through the
    // request control and Connector facts' actual destruction.
    pub admitted: AdmittedRead,
    pub original_reference: Option<String>,
    pub original_table: Option<
        novarocks_connector_api::connector::read_stack::ConnectorReadOriginalTableObservation,
    >,
    pub purpose: ConnectorReadRelationPurpose,
    pub name: String,
}

pub fn prepare_read_opening(
    need: &ConnectorReadNeed,
    control: &dyn PlanningReads,
    bindings: &dyn ReadBindings,
    context: &ConnectorRequestContext,
    read_purpose: ConnectorReadRelationPurpose,
) -> Result<ReadOpening, ConnectorReadError> {
    let relation = need.relation();
    let identity = relation_identity(relation);
    let name = format!("{}.{}", identity.namespace, identity.table);
    // What the request admitted for this relation. A version of a table is
    // admitted as a materialization; a cohort a connector froze for this
    // request is admitted as its own carrier, because the cohort is the read
    // and nothing could resolve it from a name and a version.
    let mut original_table = None;
    let mut original_name = None;
    let mut original_reference = None;
    let mut purpose = ConnectorReadRelationPurpose::FullObservation;
    let target = match relation {
        ConnectorReadRelationNeed::MvTarget {
            target_table_uuid,
            target_snapshot_id,
            use_affected_partitions,
            ..
        } => Some((
            target_table_uuid,
            *target_snapshot_id,
            *use_affected_partitions,
        )),
        ConnectorReadRelationNeed::MvContentTarget {
            target_table_uuid,
            target_snapshot_id,
            ..
        } => Some((target_table_uuid, Some(*target_snapshot_id), false)),
        _ => None,
    };
    let admitted = if let Some((target_table_uuid, target_snapshot_id, use_affected_partitions)) =
        target
    {
        let binding = bindings.binding(need.binding())?;
        let target = binding.mv_target_read.as_ref().ok_or_else(|| {
            ConnectorReadError::Contract({
                format!("connector read of {name} has no admitted MV target materialization")
            })
        })?;
        if target.target_table_uuid != *target_table_uuid
            || target.frozen_snapshot_id != target_snapshot_id
        {
            return Err(format!(
                "connector read of {name} names a different MV target UUID or snapshot than its frozen binding"
            ).into());
        }
        AdmittedRead::MvTarget {
            materialization: if use_affected_partitions {
                target.affected_partitions.clone()
            } else {
                target.full.clone()
            },
            object_id: target.target_object_id.clone(),
            original_source: target.original_source.clone(),
        }
    } else {
        let input = frozen_input(relation)?;
        let binding = bindings.binding(need.binding())?;
        use crate::preparation::bindings::QueryTableBindingAdmission;
        match &binding.admission {
            QueryTableBindingAdmission::MvRewriteSnapshot(planning, revision) => {
                let ConnectorReadRelationNeed::FrozenInputSet {
                    version: ConnectorReadVersionNeed::Snapshot(snapshot),
                    ..
                } = relation
                else {
                    return Err("MV rewrite read requires its exact publication snapshot"
                        .to_owned()
                        .into());
                };
                let original = binding.source_metadata.as_ref().ok_or_else(|| {
                    "MV rewrite read lost its original Connector observation".to_owned()
                })?;
                let materialization = bindings.frozen_read_input(need.binding(), input)?;
                use novarocks_connector_types::ConnectorCanonicalReadPoint;
                if !Arc::ptr_eq(materialization.planning_pin.binding(), planning.binding())
                    || materialization.table != original.table
                    || materialization.selector != ConnectorReadSelector::SnapshotId(*snapshot)
                    || revision.canonical_read_point()
                        != Some(ConnectorCanonicalReadPoint::Snapshot(Some(*snapshot)))
                {
                    return Err("MV rewrite read differs from its publication output"
                        .to_owned()
                        .into());
                }
                original_name = Some(SchemaTableName::try_new(
                    &original.identity.namespace,
                    &original.identity.table,
                )?);
                original_table = Some(
                    novarocks_connector_api::connector::read_stack::ConnectorReadOriginalTableObservation {
                        table: original.table.clone(),
                        source: original.source_read_facts().cloned().ok_or_else(|| {
                            "MV rewrite read has no original Connector provenance".to_owned()
                        })?,
                    },
                );
                AdmittedRead::Relation(materialization)
            }
            QueryTableBindingAdmission::OriginalTableObservation(_, reference) => {
                if !matches!(relation, ConnectorReadRelationNeed::Data { .. })
                    || input != QueryFrozenReadInput::Current
                {
                    return Err(
                        "ordinary scan differs from its original Current observation"
                            .to_string()
                            .into(),
                    );
                }
                let original = binding.source_metadata.as_ref().ok_or_else(|| {
                    "ordinary scan lost its original table observation".to_string()
                })?;
                let materialization = bindings.frozen_read_input(need.binding(), input)?;
                if materialization.table != original.table {
                    return Err("ordinary scan names another original table"
                        .to_string()
                        .into());
                }
                original_table = Some(
                    novarocks_connector_api::connector::read_stack::ConnectorReadOriginalTableObservation {
                        table: original.table.clone(),
                        source: original.source_read_facts().cloned().ok_or_else(|| {
                            "ordinary scan has no original connector source provenance".to_string()
                        })?,
                    },
                );
                original_reference = reference.clone();
                AdmittedRead::Relation(materialization)
            }
            QueryTableBindingAdmission::RowMutationCurrent(_, source) => {
                if !matches!(
                    relation,
                    ConnectorReadRelationNeed::Data { .. }
                        | ConnectorReadRelationNeed::FrozenInputSet { .. }
                ) || input != QueryFrozenReadInput::Current
                {
                    return Err("mutation Current source differs from its admitted selector"
                        .to_string()
                        .into());
                }
                AdmittedRead::RowMutationCurrent {
                    materialization: bindings.frozen_read_input(need.binding(), input)?,
                    source: source.clone(),
                }
            }
            QueryTableBindingAdmission::RowMutationMatch(
                _,
                snapshot_id,
                preparation_identity,
                source_schema_digest,
            ) => {
                if !matches!(relation, ConnectorReadRelationNeed::Data { .. })
                    || input != QueryFrozenReadInput::Current
                {
                    return Err("mutation target scan differs from its signed selector"
                        .to_string()
                        .into());
                }
                let original = binding.source_metadata.as_ref().ok_or_else(|| {
                    "mutation target scan lost its original table observation".to_string()
                })?;
                AdmittedRead::RowMutationMatch {
                    materialization: bindings.frozen_read_input(need.binding(), input)?,
                    original_identity: original.identity.clone(),
                    original_source: original.source_read_facts().cloned(),
                    snapshot_id: *snapshot_id,
                    preparation_identity: preparation_identity.clone(),
                    source_schema_digest: *source_schema_digest,
                }
            }
            _ => {
                let prepared = match relation {
                    ConnectorReadRelationNeed::Data { .. }
                    | ConnectorReadRelationNeed::FrozenInputSet { .. } => {
                        binding.prepared_source_read(input)?
                    }
                    ConnectorReadRelationNeed::Delta {
                        from_snapshot_id,
                        to_snapshot_id,
                        ..
                    } => binding.prepared_change_window(*from_snapshot_id, *to_snapshot_id)?,
                    _ => None,
                };
                if let Some(prepared) = prepared {
                    AdmittedRead::PreparedSource(prepared)
                } else {
                    match input {
                        QueryFrozenReadInput::Current | QueryFrozenReadInput::Snapshot(_) => {
                            let materialization = bindings
                                .frozen_read_input(need.binding(), input)
                                .map_err(|error| {
                                    ConnectorReadError::from(error)
                                        .context(format!("connector read of {name}"))
                                })?;
                            if matches!(
                                relation,
                                ConnectorReadRelationNeed::Data { .. }
                                    | ConnectorReadRelationNeed::FrozenInputSet { .. }
                                    | ConnectorReadRelationNeed::TableFunction { .. }
                                    | ConnectorReadRelationNeed::TableChanges { .. }
                            ) && let Some(original) = &binding.source_metadata
                                && let Some(source) = original.source_read_facts()
                            {
                                if original.table != materialization.table {
                                    return Err("statement scan differs from its original table observation".to_owned().into());
                                }
                                original_name = Some(SchemaTableName::try_new(
                                    &original.identity.namespace,
                                    &original.identity.table,
                                )?);
                                original_table = Some(
                                    novarocks_connector_api::connector::read_stack::ConnectorReadOriginalTableObservation {
                                        table: original.table.clone(),
                                        source: source.clone(),
                                    },
                                );
                                if !context.reuses_original_table_preparation()
                                    && let QueryTableBindingAdmission::Exact(pin) =
                                        &binding.admission
                                    && Arc::ptr_eq(
                                        pin.binding(),
                                        materialization.planning_pin.binding(),
                                    )
                                    && binding.mv_target_read.is_none()
                                    && materialization.mv_partition_selection.is_none()
                                    && original.derived_view().is_none()
                                    && is_ordinary_data_selector(relation, materialization.selector)
                                {
                                    purpose = read_purpose;
                                }
                            }
                            AdmittedRead::Relation(materialization)
                        }
                        QueryFrozenReadInput::PinnedFileSet => AdmittedRead::Cohort(
                            bindings.frozen_cohort_read(need.binding(), input).map_err(
                                |error| {
                                    ConnectorReadError::from(error)
                                        .context(format!("connector read of {name}"))
                                },
                            )?,
                        ),
                    }
                }
            }
        }
    };
    let planning_pin = admitted.planning_pin().clone();
    let read = control
        .read_for_planning_pin(&planning_pin)
        .map_err(|error| {
            ConnectorReadError::from(error)
                .context(format!("connector read of {name} has no binding"))
        })?;
    // The control this read is negotiated and frozen through is the same one
    // its attempt access is sealed against. A connector may pin what it
    // resolved while answering -- the sealed access is then a view of that pin
    // -- and asking through a second control would seal against a request that
    // was never asked anything.
    let access = bindings.access_context(need.binding(), context)?;
    let request_control = request_control_for(&read, &access)
        .map_err(|error| error.context(format!("connector read of {name}")))?;
    // A connector spells one of its metadata relations as the base relation
    // plus the kind's suffix; the plan states the two separately, because
    // which metadata relation this is belongs to the read and not to the
    // name. Put them back together where the connector is asked.
    let table = match original_name {
        Some(table) => table,
        None => admitted
            .connector_relation(relation)
            .map_err(|error| error.context(format!("connector read of {name}")))?,
    };

    Ok(ReadOpening {
        require_partition_filter: false,
        name,
        admitted,
        original_table,
        original_reference,
        purpose,
        planning_pin,
        read,
        request_control,
        table,
    })
}

fn is_ordinary_data_selector(
    relation: &ConnectorReadRelationNeed,
    selector: ConnectorReadSelector,
) -> bool {
    match (relation, selector) {
        (
            ConnectorReadRelationNeed::Data {
                version: ConnectorReadVersionNeed::Current,
                ..
            },
            ConnectorReadSelector::Current,
        ) => true,
        (
            ConnectorReadRelationNeed::FrozenInputSet {
                version: ConnectorReadVersionNeed::Snapshot(requested),
                ..
            },
            ConnectorReadSelector::SnapshotId(admitted),
        ) => *requested == admitted,
        _ => false,
    }
}

pub enum ReadObservation {
    Selected(Arc<relations::Planned>),
    Physical(novarocks_connector_api::connector::read_stack::ConnectorReadRelationPreparation),
    OriginalPreparedSource,
}

/// Completed physical facts and exact original request/generation. SDK facts
/// exit before opening; a frozen original source is adopted only in the pure job.
pub struct PreparedConnectorRead {
    pub observation: Option<ReadObservation>,
    pub opening: ReadOpening,
    pub need: ConnectorReadNeed,
}

pub fn begin_one_read(
    need: ConnectorReadNeed,
    control: &dyn PlanningReads,
    bindings: &dyn ReadBindings,
    context: &ConnectorRequestContext,
    read_purpose: ConnectorReadRelationPurpose,
) -> Result<PreparedConnectorRead, ConnectorReadError> {
    let opening = prepare_read_opening(&need, control, bindings, context, read_purpose)?;
    Ok(PreparedConnectorRead {
        observation: None,
        opening,
        need,
    })
}
pub async fn prepare_observation(
    prepared: &mut PreparedConnectorRead,
    session: &ConnectorSession,
) -> Result<(), ConnectorReadError> {
    use crate::preparation::bindings::QueryFrozenCohortRead;
    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadRelationPreparationKind as K,
        ConnectorReadRelationPreparationRequest as Request,
    };
    let PreparedConnectorRead {
        need,
        opening,
        observation,
    } = prepared;
    if observation.is_some() {
        return Ok(());
    }
    if matches!(&opening.admitted, AdmittedRead::PreparedSource(_)) {
        // The original preparation already completed. Projection is pure and
        // remains in the existing paid creator, never an async reopening.
        *observation = Some(ReadObservation::OriginalPreparedSource);
        return Ok(());
    }
    let kind = if let Some(reference) = &opening.original_reference {
        K::Table {
            version: ConnectorReadRelationVersion::Reference,
            reference: Some(reference.clone()),
        }
    } else if let AdmittedRead::RowMutationCurrent { source, .. } = &opening.admitted {
        K::RowMutationCurrent(source.clone())
    } else if let AdmittedRead::RowMutationMatch {
        materialization,
        original_source,
        snapshot_id,
        preparation_identity,
        source_schema_digest,
        ..
    } = &opening.admitted
    {
        K::RowMutationMatch {
            table: materialization.table.clone(),
            original_source: original_source.clone().ok_or_else(|| {
                "mutation target scan has no original connector access provenance".to_string()
            })?,
            snapshot_id: *snapshot_id,
            preparation_identity: preparation_identity.clone(),
            source_schema_digest: *source_schema_digest,
        }
    } else if let AdmittedRead::Cohort(cohort) = &opening.admitted {
        match (need.relation(), cohort) {
            (
                ConnectorReadRelationNeed::PinnedFileSet { .. },
                QueryFrozenCohortRead::PinnedFileSet(read),
            ) => K::PinnedFileSet {
                pinned: read.pinned.clone(),
            },
            (relation, _) => return Err(unsupported_family(relation).into()),
        }
    } else {
        match need.relation() {
            ConnectorReadRelationNeed::Data { version, .. }
            | ConnectorReadRelationNeed::FrozenInputSet { version, .. } => K::Table {
                version: relation_version(*version),
                reference: None,
            },
            ConnectorReadRelationNeed::Metadata { kind, version, .. } => K::Metadata {
                request: Some(
                    ConnectorReadMetadataRequest::try_new(
                        metadata_kind(*kind)?,
                        metadata_version(*version)?,
                    )
                    .map_err(|error| {
                        ConnectorReadError::from(error)
                            .context(format!("connector read of {}", opening.name))
                    })?,
                ),
            },
            ConnectorReadRelationNeed::Delta {
                from_snapshot_id,
                to_snapshot_id,
                ..
            } => K::Delta {
                window: novarocks_connector_types::ConnectorReadChangeWindow::new(
                    *from_snapshot_id,
                    *to_snapshot_id,
                ),
            },
            ConnectorReadRelationNeed::TableFunction { .. } => K::TableFunction,
            ConnectorReadRelationNeed::TableChanges {
                start_snapshot_id,
                end_snapshot_id,
                ..
            } => K::TableChanges {
                window: novarocks_connector_types::ConnectorReadChangeWindow::new(
                    *start_snapshot_id,
                    *end_snapshot_id,
                ),
            },
            ConnectorReadRelationNeed::MvContentTarget {
                target_snapshot_id, ..
            } => {
                let AdmittedRead::MvTarget {
                    materialization,
                    object_id,
                    original_source: Some(original_source),
                } = &opening.admitted
                else {
                    return Err(format!(
                        "connector read of {} lacks its original MV content target observation",
                        opening.name
                    )
                    .into());
                };
                K::FrozenMvContentTarget {
                    table: materialization.table.clone(),
                    original_source: original_source.clone(),
                    object_id: object_id.clone(),
                    snapshot_id: *target_snapshot_id,
                }
            }
            ConnectorReadRelationNeed::MvTarget {
                target_snapshot_id, ..
            } => {
                let AdmittedRead::MvTarget {
                    materialization,
                    object_id,
                    original_source,
                } = &opening.admitted
                else {
                    return Err(format!(
                        "connector read of {} lacks its exact MV target admission",
                        opening.name
                    )
                    .into());
                };
                if let Some(original_source) = original_source {
                    K::FrozenMvTarget {
                        table: materialization.table.clone(),
                        original_source: original_source.clone(),
                        object_id: object_id.clone(),
                        snapshot_id: *target_snapshot_id,
                        selection: materialization.mv_partition_selection.clone(),
                    }
                } else {
                    match &materialization.mv_partition_selection {
                        Some(selection) => {
                            if selection.object_id() != object_id {
                                return Err(format!(
                                "connector read of {} has a different MV target selection object",
                                opening.name
                            )
                            .into());
                            }
                            K::MvTargetPartition {
                                selection: selection.clone(),
                            }
                        }
                        None => K::MvTarget {
                            object_id: object_id.clone(),
                            snapshot_id: *target_snapshot_id,
                        },
                    }
                }
            }
            relation => return Err(unsupported_family(relation).into()),
        }
    };
    let mut request = Request::new(opening.table.clone(), kind)
        .with_partition_filter(need.partition_filter().cloned())
        .with_filter_offer(!need.predicates().is_empty())
        .with_purpose(opening.purpose);
    if let Some(original) = &opening.original_table {
        request = request.with_original_table(original.clone());
    }
    let metadata = opening.request_control.metadata();
    let prepared = metadata
        .prepare_relation(session, &request)
        .await
        .map_err(|error| relation_open_error(need.relation(), opening, error))?
        .ok_or_else(|| relation_open_missing(need.relation(), opening))?;
    *observation = Some(ReadObservation::Physical(prepared));
    Ok(())
}

/// Resolve the exact original DELETE read without producing a plan or split
/// capability. The caller retains the original metadata admission throughout.
pub async fn probe_delete_filter(
    need: &ConnectorReadNeed,
    control: &dyn PlanningReads,
    bindings: &dyn ReadBindings,
    context: &ConnectorRequestContext,
    original: &novarocks_connector_api::connector::ConnectorTableMetadata,
    session: &ConnectorSession,
) -> Result<
    novarocks_connector_api::connector::read_stack::ConnectorDeleteConditionOutcome,
    ConnectorReadError,
> {
    use novarocks_connector_api::connector::read_stack::{
        ConnectorDeleteConditionOutcome as Outcome, ConnectorReadOriginalTableObservation,
        ConnectorReadRelationPreparationKind as Kind,
        ConnectorReadRelationPreparationRequest as Request,
    };

    let original_context = context.clone().with_original_table_preparation_reuse();
    let opening = prepare_read_opening(
        need,
        control,
        bindings,
        &original_context,
        ConnectorReadRelationPurpose::FullObservation,
    )?;
    let Some(source) = original.source_read_facts() else {
        return Ok(Outcome::Refused {
            reason: "DELETE target has no original connector read facts".into(),
        });
    };
    let request = Request::new(
        opening.table.clone(),
        Kind::Table {
            version: relation_version(ConnectorReadVersionNeed::Current),
            reference: None,
        },
    )
    .with_filter_offer(true)
    .with_original_table(ConnectorReadOriginalTableObservation {
        table: original.table.clone(),
        source: source.clone(),
    });
    let metadata = opening.request_control.metadata();
    let prepared = until_stopped(context, metadata.prepare_relation(session, &request))
        .await
        .map_err(|error| relation_open_error(need.relation(), &opening, error))?
        .ok_or_else(|| relation_open_missing(need.relation(), &opening))?;
    let opened = metadata
        .create_prepared_relation(prepared)
        .map_err(|error| relation_open_error(need.relation(), &opening, error))?
        .ok_or_else(|| relation_open_missing(need.relation(), &opening))?;
    let (handle, _) = opened.into_parts();
    let columns = metadata.get_column_bindings(session, &handle)?;
    let assignments = assignments_for(need.columns(), &columns, &opening.name)?;
    if assignments.iter().any(|assignment| {
        columns
            .iter()
            .any(|column| column.is_hidden() && column.column() == assignment.column())
    }) {
        return Ok(Outcome::Refused {
            reason: "DELETE predicate depends on a metadata column".into(),
        });
    }
    let offer = offered_ops(need, &assignments, &column_ordinals(&assignments))?;
    let operation = ReadNegotiation {
        handle,
        ops: offer.ops.clone(),
    };
    let negotiated = metadata.negotiate(session, &operation)?;
    negotiated.verify_shape(operation.ops.len())?;
    if !entire_filter_exact(need, &offer, &negotiated.outcomes) {
        return Ok(Outcome::Refused {
            reason: "Connector did not absorb the complete DELETE predicate".into(),
        });
    }
    opening
        .request_control
        .seal_delete_condition(&negotiated.handle)
        .await
        .map_err(ConnectorReadError::from)
}

fn relation_open_error(
    relation: &ConnectorReadRelationNeed,
    opening: &ReadOpening,
    error: ConnectorError,
) -> ConnectorReadError {
    let name = &opening.name;
    let context = match relation {
        ConnectorReadRelationNeed::Data { .. }
        | ConnectorReadRelationNeed::TableFunction { .. }
        | ConnectorReadRelationNeed::FrozenInputSet { .. } => {
            format!("connector read of {name} cannot be opened")
        }
        ConnectorReadRelationNeed::Metadata { .. } => {
            format!("connector read of {name} cannot be opened as metadata")
        }
        ConnectorReadRelationNeed::Delta { .. } => {
            format!("connector read of {name} cannot open change window")
        }
        ConnectorReadRelationNeed::TableChanges { .. } => {
            format!("connector read of {name} cannot open file events")
        }
        ConnectorReadRelationNeed::MvTarget { .. }
        | ConnectorReadRelationNeed::MvContentTarget { .. } => {
            format!("connector read of {name} cannot open frozen MV target")
        }
        ConnectorReadRelationNeed::PinnedFileSet { .. } => {
            let AdmittedRead::Cohort(
                crate::preparation::bindings::QueryFrozenCohortRead::PinnedFileSet(read),
            ) = &opening.admitted
            else {
                return ConnectorReadError::Contract(unsupported_family(relation));
            };
            format!(
                "connector read of {name} cannot be opened restricted to the {} data files pinned at version {}",
                read.pinned.files().len(),
                read.pinned.version_ordinal()
            )
        }
    };
    ConnectorReadError::from(error).context(context)
}

fn relation_open_missing(
    relation: &ConnectorReadRelationNeed,
    opening: &ReadOpening,
) -> ConnectorReadError {
    let name = &opening.name;
    ConnectorReadError::Contract(match relation {
        ConnectorReadRelationNeed::Data { .. }
        | ConnectorReadRelationNeed::TableFunction { .. }
        | ConnectorReadRelationNeed::FrozenInputSet { .. } => {
            format!("connector read of {name} is no longer resolvable after admission pinned it")
        }
        ConnectorReadRelationNeed::Metadata { .. } => {
            format!("connector read of {name} is not a metadata relation of this connector")
        }
        ConnectorReadRelationNeed::Delta { .. } => {
            format!("connector read of {name} exposes no change window")
        }
        ConnectorReadRelationNeed::TableChanges { .. } => {
            format!("connector read of {name} exposes no file events")
        }
        ConnectorReadRelationNeed::MvTarget { .. }
        | ConnectorReadRelationNeed::MvContentTarget { .. } => {
            format!("connector read of {name} exposes no frozen MV target")
        }
        ConnectorReadRelationNeed::PinnedFileSet { .. } => {
            format!("connector read of {name} exposes no pinned file set read")
        }
    })
}

/// One closed Connector creator's original stable input/output. The fixed CPU
/// factory only borrows this value; its request/generation/context and rejected
/// access are not moved into, or destroyed at the tail of, that worker F.
/// There is no generic closure or caller-selected finite qualification here.
pub struct ConnectorReadCreatorInput {
    apply_operations_bytes: usize,
    prepared: PreparedConnectorRead,
    session: ConnectorSession,
    context: ConnectorRequestContext,
    deposits: ReadAccessDeposit<FrozenConnectorReadAccess>,
    rejected_access: Option<FrozenReadAccess<FrozenConnectorReadAccess>>,
    result: Option<Result<ConnectorReadFact, ConnectorReadError>>,
    started: bool,
}
impl ConnectorReadCreatorInput {
    pub fn new(
        apply_operations_bytes: usize,
        prepared: PreparedConnectorRead,
        session: ConnectorSession,
        context: ConnectorRequestContext,
        deposits: ReadAccessDeposit<FrozenConnectorReadAccess>,
    ) -> Self {
        Self {
            apply_operations_bytes,
            prepared,
            session,
            context,
            deposits,
            rejected_access: None,
            result: None,
            started: false,
        }
    }
    /// The same finite factory invokes this once while its original packet
    /// retains self. A panic poisons this attempt before any foreign callback.
    pub fn run_once(&mut self) {
        assert!(!self.started, "one original Connector creator invocation");
        self.started = true;
        let result = finish_prepared_read_borrowed(
            self.apply_operations_bytes,
            &mut self.prepared,
            &self.session,
            &self.context,
            &self.deposits,
            Some(&mut self.rejected_access),
        );
        self.result = Some(result);
    }
    /// Delivery does not retire this input or its original rejected capability.
    pub fn take_result_in(
        &mut self,
        target: &mut Option<Result<ConnectorReadFact, ConnectorReadError>>,
    ) -> Result<(), &'static str> {
        if target.is_some() {
            return Err("Connector creator target is occupied");
        }
        if self.result.is_none() {
            return Err("Connector creator has no completed result");
        }
        *target = self.result.take();
        Ok(())
    }
}

fn finish_prepared_read_borrowed(
    apply_operations_bytes: usize,
    prepared: &mut PreparedConnectorRead,
    session: &ConnectorSession,
    context: &ConnectorRequestContext,
    deposits: &ReadAccessDeposit<FrozenConnectorReadAccess>,
    rejected_access: Option<&mut Option<FrozenReadAccess<FrozenConnectorReadAccess>>>,
) -> Result<ConnectorReadFact, ConnectorReadError> {
    let selected = match prepared.observation.as_ref() {
        Some(ReadObservation::Selected(r)) if !r.partition_selection => Some(r.clone()),
        _ => None,
    };
    let opened = open_prepared(prepared, session)?;
    finish_read_from_opened(
        apply_operations_bytes,
        &prepared.need,
        session,
        context,
        deposits,
        &prepared.opening,
        opened,
        selected.as_deref(),
        rejected_access,
    )
}

type OpenedRelation = (
    ConnectorReadTableHandle,
    Option<RuntimeSplitPlacement>,
    Option<ConnectorReadMetadataKind>,
);
fn open_prepared(
    prepared: &mut PreparedConnectorRead,
    session: &ConnectorSession,
) -> Result<OpenedRelation, ConnectorReadError> {
    let PreparedConnectorRead {
        need,
        observation,
        opening,
    } = prepared;
    let observation = observation.take().ok_or_else(|| {
        ConnectorReadError::Contract(
            "Connector creator observation was already consumed".to_owned(),
        )
    })?;
    let metadata = opening.request_control.metadata();
    let opened = match observation {
        ReadObservation::Selected(r) => (r.handle.clone(), None, None),
        ReadObservation::OriginalPreparedSource => open_relation(
            metadata.as_ref(),
            session,
            &opening.table,
            need.relation(),
            &opening.admitted,
            &opening.name,
        )?,
        ReadObservation::Physical(prepared) => {
            let relation = metadata
                .create_prepared_relation(prepared)
                .map_err(|error| relation_open_error(need.relation(), opening, error))?
                .ok_or_else(|| relation_open_missing(need.relation(), opening))?;
            let (handle, hint) = relation.into_parts();
            let (placement, kind) = if let ConnectorReadRelationNeed::Metadata { kind, .. } =
                need.relation()
            {
                let hint = hint.ok_or_else(|| {
                    ConnectorReadError::Contract({
                        format!(
                            "connector read of {} has no metadata unit hint",
                            opening.name
                        )
                    })
                })?;
                let placement = match hint {
                        novarocks_connector_api::connector::read_stack::SystemTableUnitHint::ManyUnits => {
                            RuntimeSplitPlacement::Spread
                        }
                        novarocks_connector_api::connector::read_stack::SystemTableUnitHint::SingleUnit => {
                            RuntimeSplitPlacement::SingleUnit
                        }
                    };
                (Some(placement), Some(metadata_kind(*kind)?))
            } else {
                (None, None)
            };
            (handle, placement, kind)
        }
    };
    Ok(opened)
}

fn finish_read_from_opened(
    apply_operations_bytes: usize,
    need: &ConnectorReadNeed,
    session: &ConnectorSession,
    context: &ConnectorRequestContext,
    deposits: &ReadAccessDeposit<FrozenConnectorReadAccess>,
    opening: &ReadOpening,
    opened: (
        ConnectorReadTableHandle,
        Option<RuntimeSplitPlacement>,
        Option<ConnectorReadMetadataKind>,
    ),
    selected: Option<&relations::Planned>,
    rejected_access: Option<&mut Option<FrozenReadAccess<FrozenConnectorReadAccess>>>,
) -> Result<ConnectorReadFact, ConnectorReadError> {
    let relation = need.relation();
    let name = &opening.name;
    let planning_pin = &opening.planning_pin;
    let read = &opening.read;
    let request_control = &opening.request_control;
    let metadata = request_control.metadata();
    let (handle, metadata_placement, frozen_metadata_kind) = opened;
    let placement = placement_of(relation, metadata_placement);

    let assignments = if let Some(relation) = selected {
        relation.assignments(need)?
    } else {
        // 2. Bind the requested projection to the connector's own columns. The
        //    request's ordinals are the output authority; the connector is asked for
        //    each column by its own schema spelling.
        let column_bindings = metadata
            .get_column_bindings(session, &handle)
            .map_err(|error| {
                ConnectorReadError::from(error)
                    .context(format!("connector read of {name} cannot read its columns"))
            })?;
        assignments_for(need.columns(), &column_bindings, name)?
    };
    let columns_by_ordinal = assignments
        .iter()
        .enumerate()
        .map(|(ordinal, assignment)| (assignment.column().clone(), ordinal_of(ordinal)))
        .collect::<BTreeMap<_, _>>();

    // 3. Offer projection, filter and limit as one ordered list. Order is part
    //    of the question, and asking as a list is what lets the connector answer
    //    about the read it will actually perform rather than about three
    //    unrelated fragments of it.
    let offer = offered_ops(need, &assignments, &column_ordinals(&assignments))?;
    let (offer, negotiated) = if selected.is_some() {
        let negotiated = ReadNegotiated::unchanged(handle, offer.ops.len());
        (offer, negotiated)
    } else {
        select_read_offer(
            need,
            offer,
            &handle,
            apply_operations_bytes,
            &ReadDomainControl(context),
            |operation| metadata.negotiate(session, operation),
        )
        .map_err(|error| {
            error.context(format!("connector read of {name} could not be negotiated"))
        })?
    };

    if opening.require_partition_filter {
        let constrained = need
            .constraint_columns()
            .iter()
            .map(|ordinal| assignments[*ordinal as usize].column())
            .collect::<Vec<_>>();
        metadata.validate_partition_filter(&negotiated.handle, &constrained)?;
    }

    // 4. Commit it. Everything after this point describes a read that is no
    //    longer negotiable.
    let relation_kind = relation.relation_kind();
    let freeze_request = ReadFreezeRequest {
        handle: negotiated.handle.clone(),
        relation_kind,
        expected_input_version: None,
    };
    let frozen = metadata
        .freeze(session, &freeze_request)
        .map_err(|error| {
            ConnectorReadError::from(error)
                .context(format!("connector read of {name} could not be frozen"))
        })?
        .into_verified(&freeze_request)
        .map_err(|error| {
            ConnectorReadError::from(error)
                .context(format!("connector read of {name} froze the wrong read"))
        })?;
    // The connector publishes the public fields of exactly the columns this
    // read assigns, repeats included, from the handle it froze. Asking later
    // would need a live connector; asking with SQL names would guess.
    let assigned_columns = assignments
        .iter()
        .map(|assignment| assignment.column().clone())
        .collect::<Vec<_>>();
    let public_schema = crate::schema_creation::with_schema_creation(context, |creation| {
        metadata.read_public_schema(session, &negotiated.handle, &assigned_columns, creation)
    })
    .map_err(crate::schema_creation::connector_schema_error);
    if let Err(error) = &public_schema
        && error.kind() != novarocks_connector_types::ConnectorErrorKind::Unsupported
    {
        return Err(ConnectorReadError::from(error.clone()).context(format!(
            "connector read of {name} could not publish its schema"
        )));
    }

    // 5. Assemble everything the freeze leaves behind, so that taking the
    //    capability and accounting for it are adjacent: nothing may happen
    //    between sealing one and depositing it.
    let encoder = read.encoder();
    let connector_relation = metadata
        .relation(session, relation_kind, negotiated.handle.clone())
        .map_err(|error| {
            ConnectorReadError::from(error)
                .context(format!("connector read of {name} has no frozen relation"))
        })?;
    let (enforced_predicate, unenforced_predicate, remaining_expression) = filter_responsibility(
        &offer,
        &negotiated.outcomes,
        entire_filter_exact(need, &offer, &negotiated.outcomes),
    );
    let (schema, named_columns) = column_facts(
        need.columns(),
        &assignments,
        encoder.as_ref(),
        name,
        public_schema
            .as_ref()
            .ok()
            .and_then(ConnectorReadPublicSchema::execution_schema),
    )?;
    let catalog_properties = planning_pin
        .binding()
        .catalog_properties()
        .map_err(|error| {
            ConnectorReadError::from(error).context(format!(
                "connector read of {name} has no catalog properties"
            ))
        })?
        .clone();

    // 6. Take the capability and account for it in the same breath.
    let access = if matches!(&opening.admitted, AdmittedRead::RowMutationMatch { .. }) {
        read.seal_row_mutation_attempt_access(request_control, &negotiated.handle)
    } else {
        read.seal_attempt_access(request_control, &negotiated.handle)
    }
    .map_err(|error| {
        ConnectorReadError::from(error).context(format!(
            "connector read of {name} cannot seal its per-attempt access"
        ))
    })?;
    deposits
        .deposit(
            need.occurrence(),
            FrozenReadAccess {
                binding: need.binding(),
                access: FrozenConnectorReadAccess {
                    content_target: matches!(
                        need.relation(),
                        ConnectorReadRelationNeed::MvContentTarget { .. }
                    ),
                    #[cfg(novarocks_dev_controls)]
                    scan_table: opening.table.clone(),
                    access,
                    generation: planning_pin.clone(),
                    catalog: catalog_properties,
                    encoding: FrozenReadEncoding {
                        allow_dynamic_filters: need.allows_dynamic_filters(),
                        detail_relation: Some(detail_relation_name(relation)?.into_boxed_str()),
                        columns: named_columns,
                        assignments: assignments.clone(),
                        offered_constraint: offered_constraint(&offer),
                        split_samples: need.split_samples().into(),
                        session: session.clone(),
                        enforced_predicate,
                        unenforced_predicate,
                        remaining_expression,
                        placement,
                        static_facts: frozen.clone(),
                        public_schema,
                    },
                },
            },
        )
        .map_err(|access| {
            // Original fixed receiver first; no callback or foreign Drop may
            // destroy the returned capability on the finite CPU worker.
            if let Some(target) = rejected_access {
                assert!(target.is_none(), "one original rejected read capability");
                *target = Some(access);
            } else {
                // Legacy synchronous families retain their old contract until
                // their own stable source/async cutover is completed.
                drop(access);
            }
            format!("connector read of {name} completed after its plan owner closed")
        })?;

    // 7. Project the frozen read into the contract the plan is built against.
    let relation_payload = encoder
        .encode_relation_payload(&connector_relation)
        .map_err(|error| {
            ConnectorReadError::from(error).context(format!(
                "connector read of {name} cannot encode its relation"
            ))
        })?;
    let input_version = ExactInputVersion::try_new(frozen.input_version().as_bytes().to_vec())
        .map_err(|error| {
            ConnectorReadError::from(error).context(format!(
                "connector read of {name} has no exact input version"
            ))
        })?;
    let contract = ConnectorReadStaticContract {
        sql_binding: need.binding(),
        request: ConnectorReadRequestBinding::from_need(need),
        read: ConnectorReadReference {
            binding: negotiated.handle.binding().clone(),
            input_version,
            relation: relation_payload,
        },
        metadata_kind: frozen_metadata_kind,
        selection_digest: frozen.selection_digest(),
        schema,
        predicates: predicate_facts(need, &offer, &negotiated.outcomes),
        limit: limit_fact(need, &offer, &negotiated.outcomes),
        provided_properties: read_properties(frozen.properties(), &columns_by_ordinal, name)?,
        coverage_evidence: frozen.coverage_evidence().into(),
    };
    ConnectorReadFact::negotiated_with_filter_disposition(
        need,
        contract,
        filter_disposition(&offer, &negotiated.outcomes),
    )
    .map_err(|error| {
        ConnectorReadError::Contract(format!(
            "connector read of {name} answered its own request wrongly: {error}"
        ))
    })
}

/// Which admission-frozen input this read names.
pub fn frozen_input(
    relation: &ConnectorReadRelationNeed,
) -> Result<QueryFrozenReadInput, ConnectorReadError> {
    let version = match relation {
        ConnectorReadRelationNeed::Data { version, .. }
        | ConnectorReadRelationNeed::FrozenInputSet { version, .. }
        | ConnectorReadRelationNeed::Metadata { version, .. } => *version,
        // A cohort names no version: what it reads is the set itself.
        ConnectorReadRelationNeed::PinnedFileSet { .. } => {
            return Ok(QueryFrozenReadInput::PinnedFileSet);
        }
        // The binding retains the exact admitted generation. The endpoints
        // are stated by the Delta need and select the window at open time.
        ConnectorReadRelationNeed::Delta { .. }
        | ConnectorReadRelationNeed::TableFunction { .. }
        | ConnectorReadRelationNeed::TableChanges { .. } => {
            return Ok(QueryFrozenReadInput::Current);
        }
        ConnectorReadRelationNeed::MvTarget { .. }
        | ConnectorReadRelationNeed::MvContentTarget { .. } => {
            return Err("MV target reads require their target admission"
                .to_string()
                .into());
        }
    };
    Ok(match version {
        ConnectorReadVersionNeed::Current => QueryFrozenReadInput::Current,
        ConnectorReadVersionNeed::Snapshot(snapshot_id)
        | ConnectorReadVersionNeed::SnapshotInSchema { snapshot_id, .. } => {
            QueryFrozenReadInput::Snapshot(snapshot_id)
        }
    })
}

/// A relation family whose admitted carrier arrives with its own product.
///
/// Each of these is frozen from something the read need does not carry - a
/// pinned file cohort, a change window's endpoints, a rewrite group - and each
/// belongs to a statement family (DML, incremental view maintenance, table
/// maintenance) whose own cutover owns that carrier. Refusing is how a read of
/// the wrong relation stays impossible in the meantime: a change window
/// answered with a table handle would silently read the whole relation.
fn unsupported_family(relation: &ConnectorReadRelationNeed) -> String {
    let (family, owner) = match relation {
        ConnectorReadRelationNeed::Delta { .. } => {
            ("change window", "incremental view maintenance")
        }
        ConnectorReadRelationNeed::TableFunction { .. } => ("table function", "catalog"),
        ConnectorReadRelationNeed::TableChanges { .. } => ("file events", "table_changes"),
        ConnectorReadRelationNeed::MvTarget { .. }
        | ConnectorReadRelationNeed::MvContentTarget { .. } => {
            ("MV target", "incremental view maintenance")
        }
        ConnectorReadRelationNeed::PinnedFileSet { .. } => ("pinned file set", "row mutation"),
        ConnectorReadRelationNeed::Data { .. }
        | ConnectorReadRelationNeed::FrozenInputSet { .. }
        | ConnectorReadRelationNeed::Metadata { .. } => ("relation", "query"),
    };
    format!(
        "connector read of a {family} relation is frozen from a carrier this read request does not \
         name; the {owner} product owns it"
    )
}

fn relation_identity(relation: &ConnectorReadRelationNeed) -> &TableIdentity {
    match relation {
        ConnectorReadRelationNeed::Data { relation, .. }
        | ConnectorReadRelationNeed::FrozenInputSet { relation, .. }
        | ConnectorReadRelationNeed::Metadata { relation, .. }
        | ConnectorReadRelationNeed::Delta { relation, .. }
        | ConnectorReadRelationNeed::TableFunction { relation }
        | ConnectorReadRelationNeed::TableChanges { relation, .. }
        | ConnectorReadRelationNeed::MvTarget { relation, .. }
        | ConnectorReadRelationNeed::MvContentTarget { relation, .. }
        | ConnectorReadRelationNeed::PinnedFileSet { relation } => relation,
    }
}

/// Connector work-unit hints affect placement only. Every read uses splits.
pub const fn placement_of(
    relation: &ConnectorReadRelationNeed,
    metadata: Option<RuntimeSplitPlacement>,
) -> RuntimeSplitPlacement {
    match (relation, metadata) {
        (ConnectorReadRelationNeed::Metadata { .. }, Some(placement)) => placement,
        _ => RuntimeSplitPlacement::Spread,
    }
}

/// Open the relation family this read names.
pub fn open_relation(
    metadata: &dyn ConnectorReadMetadata,
    session: &ConnectorSession,
    table: &SchemaTableName,
    relation: &ConnectorReadRelationNeed,
    admitted: &AdmittedRead,
    name: &str,
) -> Result<
    (
        ConnectorReadTableHandle,
        Option<RuntimeSplitPlacement>,
        Option<ConnectorReadMetadataKind>,
    ),
    ConnectorReadError,
> {
    use crate::preparation::bindings::QueryFrozenCohortRead;

    if let AdmittedRead::PreparedSource(source) = admitted {
        return metadata
            .project_prepared_source_read(session, &source.receipt, source.projection)
            .map(|handle| (handle, None, None))
            .map_err(|error| {
                ConnectorReadError::from(error).context(format!(
                    "connector read of {name} cannot project its original prepared source"
                ))
            });
    }

    // A cohort is frozen as a freeze of its own rather than as a table read
    // with the cohort pushed down: a pushdown may be declined, and a declined
    // file set silently widens the read to the whole relation -- which the
    // cohort's own commit then contradicts.
    if let AdmittedRead::Cohort(cohort) = admitted {
        return match (relation, cohort) {
            (
                ConnectorReadRelationNeed::PinnedFileSet { .. },
                QueryFrozenCohortRead::PinnedFileSet(read),
            ) => {
                metadata
                .get_pinned_file_set_handle(session, table, &read.pinned)
                .map_err(|error| ConnectorReadError::from(error).context(format!(
                        "connector read of {name} cannot be opened restricted to the {} data files pinned at version {}",
                        read.pinned.files().len(),
                        read.pinned.version_ordinal()
                    )))?
                .ok_or_else(|| ConnectorReadError::Contract({
                    format!("connector read of {name} exposes no pinned file set read")
                }))
                .map(|handle| (handle, None, None))
            }
            _ => Err(unsupported_family(relation).into()),
        };
    }
    match relation {
        ConnectorReadRelationNeed::Data { version, .. }
        | ConnectorReadRelationNeed::FrozenInputSet { version, .. } => metadata
            .get_table_handle(session, table, relation_version(*version), None)
            .map_err(|error| {
                ConnectorReadError::from(error)
                    .context(format!("connector read of {name} cannot be opened"))
            })?
            .ok_or_else(|| {
                ConnectorReadError::Contract({
                    format!(
                        "connector read of {name} is no longer resolvable after admission pinned it"
                    )
                })
            })
            .map(|handle| (handle, None, None)),
        ConnectorReadRelationNeed::Metadata { kind, version, .. } => {
            let request = ConnectorReadMetadataRequest::try_new(
                metadata_kind(*kind)?,
                metadata_version(*version)?,
            )
            .map_err(|error| {
                ConnectorReadError::from(error).context(format!("connector read of {name}"))
            })?;
            let plan = metadata
                .get_system_table_plan_for_request(session, table, &request)
                .map_err(|error| {
                    ConnectorReadError::from(error).context(format!(
                        "connector read of {name} cannot be opened as metadata"
                    ))
                })?
                .ok_or_else(|| {
                    ConnectorReadError::Contract({
                        format!(
                            "connector read of {name} is not a metadata relation of this connector"
                        )
                    })
                })?;
            let placement = match plan.unit_hint() {
                novarocks_connector_api::connector::read_stack::SystemTableUnitHint::ManyUnits => {
                    RuntimeSplitPlacement::Spread
                }
                novarocks_connector_api::connector::read_stack::SystemTableUnitHint::SingleUnit => {
                    RuntimeSplitPlacement::SingleUnit
                }
            };
            Ok((
                plan.into_handle(),
                Some(placement),
                Some(request.kind().clone()),
            ))
        }
        ConnectorReadRelationNeed::Delta {
            from_snapshot_id,
            to_snapshot_id,
            ..
        } => metadata
            .get_change_window_plan(
                session,
                table,
                novarocks_connector_types::ConnectorReadChangeWindow::new(
                    *from_snapshot_id,
                    *to_snapshot_id,
                ),
            )
            .map_err(|error| {
                ConnectorReadError::from(error).context(format!(
                    "connector read of {name} cannot open change window"
                ))
            })?
            .ok_or_else(|| {
                ConnectorReadError::Contract(format!(
                    "connector read of {name} exposes no change window"
                ))
            })
            .map(|handle| (handle, None, None)),
        ConnectorReadRelationNeed::MvTarget {
            target_snapshot_id, ..
        } => {
            let AdmittedRead::MvTarget {
                materialization,
                object_id,
                ..
            } = admitted
            else {
                return Err(format!(
                    "connector read of {name} lacks its exact MV target admission"
                )
                .into());
            };
            let selection = materialization.mv_partition_selection.as_ref();
            let opened = match selection {
                Some(selection) => {
                    if selection.object_id() != object_id {
                        return Err(format!(
                            "connector read of {name} has a different MV target selection object"
                        )
                        .into());
                    }
                    metadata.get_mv_target_partition_handle(session, table, selection)
                }
                None => {
                    metadata.get_mv_target_handle(session, table, object_id, *target_snapshot_id)
                }
            };
            opened
                .map_err(|error| {
                    ConnectorReadError::from(error).context(format!(
                        "connector read of {name} cannot open frozen MV target"
                    ))
                })?
                .ok_or_else(|| {
                    ConnectorReadError::Contract(format!(
                        "connector read of {name} exposes no frozen MV target"
                    ))
                })
                .map(|handle| (handle, None, None))
        }
        _ => Err(unsupported_family(relation).into()),
    }
}

const fn relation_version(version: ConnectorReadVersionNeed) -> ConnectorReadRelationVersion {
    match version {
        ConnectorReadVersionNeed::Current => ConnectorReadRelationVersion::Current,
        ConnectorReadVersionNeed::Snapshot(snapshot_id) => {
            ConnectorReadRelationVersion::SnapshotId(snapshot_id)
        }
        ConnectorReadVersionNeed::SnapshotInSchema {
            snapshot_id,
            schema_id,
        } => ConnectorReadRelationVersion::SnapshotInSchema {
            snapshot_id,
            schema_id,
        },
    }
}

fn metadata_version(
    version: ConnectorReadVersionNeed,
) -> Result<ConnectorReadMetadataVersion, ConnectorError> {
    relation_version(version).try_into()
}

/// The name the connector knows this relation by.
///
/// A metadata relation is one of the relations a table carries, and the
/// connector names it by the table's name with the kind's suffix -- the same
/// spelling the statement wrote.
fn connector_relation_name(
    relation: &ConnectorReadRelationNeed,
) -> Result<String, ConnectorReadError> {
    let identity = relation_identity(relation);
    match relation {
        ConnectorReadRelationNeed::Metadata { kind, .. } => Ok(format!(
            "{}{}",
            identity.table,
            metadata_kind(*kind)?.as_str()
        )),
        _ => Ok(identity.table.clone()),
    }
}

pub fn detail_relation_name(
    relation: &ConnectorReadRelationNeed,
) -> Result<String, ConnectorReadError> {
    let identity = relation_identity(relation);
    match relation {
        ConnectorReadRelationNeed::TableChanges { .. } => {
            Ok(format!("{}.system.table_changes", identity.catalog))
        }
        _ => Ok(format!(
            "{}.{}.{}",
            identity.catalog,
            identity.namespace,
            connector_relation_name(relation)?
        )),
    }
}

/// The connector's own spelling of one metadata relation.
pub fn metadata_kind(
    kind: MetadataTableKind,
) -> Result<ConnectorReadMetadataKind, ConnectorReadError> {
    let suffix = match kind {
        MetadataTableKind::Snapshots => "$snapshots",
        MetadataTableKind::History => "$history",
        MetadataTableKind::Refs => "$refs",
        MetadataTableKind::Files => "$files",
        MetadataTableKind::Manifests => "$manifests",
        MetadataTableKind::AllEntries => "$all_entries",
        MetadataTableKind::AllManifests => "$all_manifests",
        MetadataTableKind::Properties => "$properties",
        MetadataTableKind::MetadataLogEntries => "$metadata_log_entries",
        MetadataTableKind::Partitions => {
            return Err("invariant: $partitions is a SQL view over $files".into());
        }
        MetadataTableKind::Entries => "$entries",
    };
    ConnectorReadMetadataKind::try_new(suffix).map_err(|error| {
        ConnectorReadError::from(error).context(format!("metadata relation kind {suffix}"))
    })
}

/// Bind each requested ordinal to the connector column it names.
fn assignments_for(
    columns: &[ConnectorReadColumnNeed],
    bindings: &[ConnectorReadColumnBinding],
    name: &str,
) -> Result<Vec<ConnectorReadAssignment>, ConnectorReadError> {
    let mut assignments = Vec::with_capacity(columns.len());
    for column in columns {
        let binding = match column.relation_column_index() {
            Some(index) => bindings
                .get(index as usize)
                .filter(|binding| binding.name() == column.name() && !binding.is_hidden())
                .ok_or_else(|| {
                    ConnectorReadError::Contract(format!(
                        "connector read of {name} lost column '{}' at original position {index}",
                        column.name()
                    ))
                })?,
            None => unique_binding(bindings, column.name(), name)?,
        };
        if column.is_row_count() && !binding.is_hidden() {
            return Err(ConnectorReadError::Contract(format!(
                "Expected a hidden row count column for {name}"
            )));
        }
        let assignment = ConnectorReadAssignment::try_new(
            format!("{READ_VARIABLE_PREFIX}{}", column.ordinal()),
            binding.column().clone(),
            column.connector_type(),
        )
        .map_err(|error| {
            ConnectorReadError::from(error).context(format!(
                "connector read of {name} cannot bind output column '{}'",
                column.name()
            ))
        })?;
        assignments.push(assignment.with_row_paths(column.row_paths()));
    }
    Ok(assignments)
}

/// A read may name one connector column more than once; the reverse - one name
/// matching two connector columns - would make every predicate about it
/// ambiguous, and picking either would push down a predicate about the other.
fn unique_binding<'a>(
    bindings: &'a [ConnectorReadColumnBinding],
    column: &str,
    name: &str,
) -> Result<&'a ConnectorReadColumnBinding, ConnectorReadError> {
    let mut matched = bindings.iter().filter(|binding| binding.name() == column);
    let first = matched.next().ok_or_else(|| {
        ConnectorReadError::Contract({
            format!("connector read of {name} has no connector column named '{column}'")
        })
    })?;
    if matched.next().is_some() {
        return Err(format!(
            "connector read of {name} matches more than one connector column named '{column}'"
        )
        .into());
    }
    Ok(first)
}

pub fn column_ordinals(
    assignments: &[ConnectorReadAssignment],
) -> BTreeMap<u32, ConnectorReadColumnHandle> {
    assignments
        .iter()
        .enumerate()
        .map(|(ordinal, assignment)| (ordinal_of(ordinal), assignment.column().clone()))
        .collect()
}

fn ordinal_of(ordinal: usize) -> u32 {
    u32::try_from(ordinal).unwrap_or(u32::MAX)
}

/// What was offered, and where each answer will be found.
pub struct OfferedOps {
    // Even an exact answer to a wider offer cannot discharge the original SQL.
    pub relaxed: bool,
    pub ops: Vec<ReadPushdownOp>,
    pub filter: Option<usize>,
    pub limit: Option<usize>,
}

/// Offer the projection, then the filter, then the limit.
pub fn offered_ops(
    need: &ConnectorReadNeed,
    assignments: &[ConnectorReadAssignment],
    columns: &BTreeMap<u32, ConnectorReadColumnHandle>,
) -> Result<OfferedOps, ConnectorReadError> {
    let mut ops = vec![ReadPushdownOp::Projection {
        assignments: assignments.to_vec(),
    }];
    let filter = if need.predicates().is_empty() {
        None
    } else {
        ops.push(ReadPushdownOp::Filter {
            constraint: connector_constraint(need.filter(), columns)?,
        });
        Some(ops.len() - 1)
    };
    let limit = need.limit().map(|rows| {
        ops.push(ReadPushdownOp::Limit { rows });
        ops.len() - 1
    });
    Ok(OfferedOps {
        ops,
        filter,
        limit,
        relaxed: false,
    })
}

/// Observe the same request while walking the actual encoder's scalar endpoints.
struct ReadDomainControl<'a>(&'a ConnectorRequestContext);
impl PureCompileControl for ReadDomainControl<'_> {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        self.0
            .check_active()
            .map_err(|error| CompileControlError::Source(SharedFailureCause::new(error)))
    }
}

fn domain_error(error: DomainProjectionError) -> ConnectorReadError {
    match error {
        DomainProjectionError::Original(source) => ConnectorReadError::Original(source),
        DomainProjectionError::SourceModel(reason) => ConnectorReadError::Contract(reason.into()),
    }
}

/// A range from the first low through the last high covers the normalized
/// union, including all its original boundary values and exactly its NULLs.
pub fn covering_domain(domain: &Domain) -> Result<Option<Domain>, ConnectorError> {
    let ranges = domain.values().ranges();
    if ranges.len() < 2 || !domain.value_type().is_orderable() {
        return Ok(None);
    }
    let ty = domain.value_type();
    let cover = Range::try_new(
        ty,
        ranges[0].low().clone(),
        ranges[ranges.len() - 1].high().clone(),
    )?;
    let result = Domain::new(ValueSet::of_ranges(ty, vec![cover])?, domain.null_allowed());
    // An unconstrained cover would discard the column. Defer that to omission.
    Ok((!result.is_all()).then_some(result))
}

/// Price only domains actually handed to the scan, using the same column
/// identity as package_reads. Repeated assignments share one predicate.
fn smaller_filter(
    need: &ConnectorReadNeed,
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
    limit: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<ConnectorReadConstraint>, ConnectorReadError> {
    let Some(index) = offer.filter else {
        return Ok(None);
    };
    let ReadPushdownOp::Filter { constraint } = &offer.ops[index] else {
        return Err("connector filter position does not identify a filter".into());
    };
    let Some(offered) = constraint.summary().domains() else {
        // Never widen a contradiction into an unconstrained read.
        return Ok(None);
    };
    let (enforced, unenforced, _) =
        filter_responsibility(offer, outcomes, entire_filter_exact(need, offer, outcomes));
    let mut priced = Vec::new();
    let mut total = 0usize;
    for (column, domain) in [enforced.domains(), unenforced.domains()]
        .into_iter()
        .flatten()
        .flatten()
    {
        let bytes = domain_scalar_bytes(domain, work).map_err(domain_error)?;
        total = total
            .checked_add(bytes)
            .ok_or_else(|| domain_error(CompileControlError::ResourceExhausted.into()))?;
        if bytes != 0
            && let Some(original) = offered.get(column)
        {
            priced.push((column, original, bytes));
        }
    }
    if total <= limit {
        return Ok(None);
    }
    priced.sort_by_key(|(_, _, bytes)| std::cmp::Reverse(*bytes));
    let mut next = offered.clone();
    let mut changed = false;
    for &(column, original, bytes) in &priced {
        if let Some(cover) = covering_domain(original)? {
            let smaller = domain_scalar_bytes(&cover, work).map_err(domain_error)?;
            if smaller < bytes {
                total -= bytes - smaller;
                next.insert(column.clone(), cover);
                changed = true;
                if total <= limit {
                    break;
                }
            }
        }
    }
    // Always re-negotiate a changed cover before considering omission. The
    // connector can answer differently about its residual or decline the offer.
    if !changed {
        for (column, _, bytes) in priced {
            next.remove(column);
            total -= bytes;
            changed = true;
            if total <= limit {
                break;
            }
        }
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(ConnectorReadConstraint::try_new(
        TupleDomain::with_column_domains(next)?,
        constraint.expression().clone(),
        constraint.assignments().clone(),
    )?))
}

pub fn select_read_offer(
    need: &ConnectorReadNeed,
    mut offer: OfferedOps,
    original: &ConnectorReadTableHandle,
    apply_operations_bytes: usize,
    control: &dyn PureCompileControl,
    mut negotiate: impl FnMut(&ReadNegotiation) -> Result<ReadNegotiated, ConnectorError>,
) -> Result<(OfferedOps, ReadNegotiated), ConnectorReadError> {
    loop {
        // Every changed candidate starts at the same input, never at the
        // previous negotiated handle. Only the returned answer may be frozen.
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)
            .map_err(|error| domain_error(error.into()))?;
        let operation = ReadNegotiation {
            handle: original.clone(),
            ops: offer.ops.clone(),
        };
        let answer = negotiate(&operation)?;
        answer.verify_shape(operation.ops.len())?;
        let smaller = smaller_filter(
            need,
            &offer,
            &answer.outcomes,
            apply_operations_bytes,
            &mut work,
        )?;
        work.finish().map_err(|error| domain_error(error.into()))?;
        let Some(constraint) = smaller else {
            return Ok((offer, answer));
        };
        // Projection is unchanged. SQL retains its original occurrences and
        // LIMIT above that residual. Each pass collapses or removes a column.
        let index = offer.filter.expect("only an offered filter can be relaxed");
        offer.ops.truncate(index);
        offer.relaxed = true;
        offer.limit = None;
        if constraint.summary().is_all() && constraint.expression().is_constant_true() {
            offer.filter = None;
        } else {
            offer.ops.push(ReadPushdownOp::Filter { constraint });
        }
    }
}

/// Restate the request's constraint in the connector's own column vocabulary.
///
/// A requested ordinal with no connector column is refused rather than dropped:
/// dropping it would widen what the connector is told to prune by, which reads
/// as a weaker hint but is really a different question than the one asked.
fn connector_constraint(
    filter: &Constraint<u32>,
    columns: &BTreeMap<u32, ConnectorReadColumnHandle>,
) -> Result<ConnectorReadConstraint, ConnectorReadError> {
    let mut missing = None;
    let summary = filter.summary().transform_keys(|ordinal| {
        let column = columns.get(ordinal).cloned();
        if column.is_none() {
            missing = Some(*ordinal);
        }
        column
    });
    let mut assignments = BTreeMap::new();
    for (variable, ordinal) in filter.assignments() {
        let column = columns
            .get(ordinal)
            .cloned()
            .ok_or_else(|| ConnectorReadError::Contract(format!("read constraint names projection ordinal {ordinal}, which the read does not project")))?;
        assignments.insert(Arc::clone(variable), column);
    }
    if let Some(ordinal) = missing {
        return Err(format!(
            "read constraint names projection ordinal {ordinal}, which the read does not project"
        )
        .into());
    }
    ConnectorReadConstraint::try_new(summary, filter.expression().clone(), assignments).map_err(
        |error| {
            ConnectorReadError::from(error).context("read constraint cannot be offered".to_string())
        },
    )
}

// Design: ADR-0382 (docs/adr/ADR-0382-bind-function-preimages-and-decide-scan-residuals-in-fe.md)
/// Whether the connector consumed the entire offer and SQL can prove each
/// offered occurrence in its original expression. Callers that require the
/// original WHERE must separately prove that every original atom was offered.
pub fn entire_filter_exact(
    need: &ConnectorReadNeed,
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
) -> bool {
    !offer.relaxed
        && !need.predicates().is_empty()
        && need
            .predicates()
            .iter()
            .all(|predicate| predicate.exact_eligible())
        && offer
            .filter
            .and_then(|index| outcomes.get(index))
            .is_some_and(|outcome| {
                outcome.disposition == ReadPushdownDisposition::Exact
                    && outcome.residual.as_ref().is_some_and(|residual| {
                        residual.summary().is_all() && residual.expression().is_constant_true()
                    })
            })
}

/// Retain the answer to the actual Filter for FE diagnostics only. Negotiation
/// has verified the shape, including the projection and any following limit.
pub fn filter_disposition(
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
) -> Option<ReadPushdownDisposition> {
    offer.filter.map(|index| outcomes[index].disposition)
}

/// The whole Filter ownership decision applies to each offered occurrence.
pub fn predicate_facts(
    need: &ConnectorReadNeed,
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
) -> Box<[ConnectorReadPredicateFact]> {
    let guarantee = if entire_filter_exact(need, offer, outcomes) {
        ScanFilterDecision::Exact
    } else {
        ScanFilterDecision::PruningOnly
    };
    need.predicates()
        .iter()
        .map(|predicate| ConnectorReadPredicateFact::new(predicate.occurrence(), guarantee))
        .collect()
}

/// Whether the connector took the limit on, or only used it.
pub fn limit_fact(
    need: &ConnectorReadNeed,
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
) -> ConnectorReadLimitFact {
    let Some(rows) = need.limit() else {
        return ConnectorReadLimitFact::NotRequested;
    };
    let exact = offer
        .limit
        .and_then(|index| outcomes.get(index))
        .is_some_and(|outcome| outcome.disposition == ReadPushdownDisposition::Exact);
    if exact {
        ConnectorReadLimitFact::Exact(rows)
    } else {
        ConnectorReadLimitFact::Residual(rows)
    }
}

/// What the connector was offered as a filter, if anything.
pub fn offered_constraint(offer: &OfferedOps) -> ConnectorReadConstraint {
    offer
        .filter
        .and_then(|index| match &offer.ops[index] {
            ReadPushdownOp::Filter { constraint } => Some(constraint.clone()),
            _ => None,
        })
        .unwrap_or_else(|| ConnectorReadConstraint::of_summary(TupleDomain::all()))
}

/// Who evaluates what, after the connector answered the filter.
///
/// Only `Exact` relieves the engine, and that is decided elsewhere - here it
/// decides what the *reader* is told to do, which is a different question with
/// the same answer at only one of the three dispositions.
///
/// - `Exact`: the connector guarantees the filter, so the engine stops
///   evaluating it and the reader applies only what came back as residual.
/// - `PruningOnly`: the connector will use the filter but guarantees nothing, so
///   the engine keeps evaluating it. The reader is still handed the domain,
///   because applying it removes only rows the engine would remove anyway -
///   evaluating a predicate twice costs time, and skipping the pruning costs
///   the entire point of a pruning answer.
/// - `Unsupported`, or no filter offered: the reader is told nothing. An
///   unenforced domain is the reader's own work by contract. A connector that
///   declines the filter may not apply it, so it must remain in the engine.
pub fn filter_responsibility(
    offer: &OfferedOps,
    outcomes: &[ReadPushdownOutcome],
    sql_filter_exact: bool,
) -> (
    TupleDomain<ConnectorReadColumnHandle>,
    TupleDomain<ConnectorReadColumnHandle>,
    Option<ConnectorExpression>,
) {
    let nothing_for_the_reader = (TupleDomain::all(), TupleDomain::all(), None);
    let Some(index) = offer.filter else {
        return nothing_for_the_reader;
    };
    let ReadPushdownOp::Filter {
        constraint: offered,
    } = &offer.ops[index]
    else {
        return nothing_for_the_reader;
    };
    let Some(answer) = outcomes.get(index) else {
        return nothing_for_the_reader;
    };
    match answer.disposition {
        ReadPushdownDisposition::Unsupported => nothing_for_the_reader,
        ReadPushdownDisposition::PruningOnly => (
            // No guarantee is claimed for any column: the engine evaluates the
            // whole predicate regardless of what the connector skipped.
            TupleDomain::all(),
            offered.summary().clone(),
            None,
        ),
        ReadPushdownDisposition::Exact => {
            let Some(residual) = answer.residual.as_ref() else {
                // A connector that guarantees a filter says what remains, even
                // when nothing does. Without that we cannot tell what it kept,
                // and guessing "nothing remains" would drop rows.
                return nothing_for_the_reader;
            };
            // A connector can accept an exactly projected wider temporal
            // domain even when SQL retains the original coercion and filter.
            // For that query the original offer remains pruning information.
            if !sql_filter_exact
                && residual.summary().is_all()
                && residual.expression().is_constant_true()
                && offered.summary().domains().is_some_and(|domains| {
                    domains.values().any(|domain| {
                        matches!(domain.value_type(), ConnectorValueType::Temporal(_))
                    })
                })
            {
                return (TupleDomain::all(), offered.summary().clone(), None);
            }
            let unenforced = residual.summary().clone();
            // Enforcement is claimed only for a column the connector kept
            // whole. A column handed back partially is covered by its own
            // guarantee for the complement, and by the reader for the rest.
            let enforced = offered
                .summary()
                .filter_columns(|column| unenforced.domain_for(column).is_none());
            let remaining = Some(residual.expression().clone()).filter(|e| !e.is_constant_true());
            (enforced, unenforced, remaining)
        }
    }
}

/// The connector's column identity for each requested ordinal, and the name the
/// request used for it.
type ConnectorColumnFacts = (
    Box<[ConnectorReadColumnFact]>,
    Box<[(ConnectorColumnReference, ConnectorReadColumnNeed)]>,
);

fn column_facts(
    columns: &[ConnectorReadColumnNeed],
    assignments: &[ConnectorReadAssignment],
    encoder: &dyn ConnectorReadWireEncoder,
    name: &str,
    execution_schema: Option<&novarocks_connector_types::ConnectorReadExecutionSchema>,
) -> Result<ConnectorColumnFacts, ConnectorReadError> {
    let mut facts = Vec::with_capacity(columns.len());
    let mut named = Vec::with_capacity(columns.len());
    for (ordinal, (column, assignment)) in columns.iter().zip(assignments).enumerate() {
        let payload = encoder
            .encode_column_payload(assignment.column())
            .map_err(|error| {
                ConnectorReadError::from(error).context(format!(
                    "connector read of {name} cannot encode column '{}'",
                    column.name()
                ))
            })?;
        let reference = ConnectorColumnReference {
            column_payload: payload,
        };
        let mut fact = ConnectorReadColumnFact::new(
            column.ordinal(),
            reference.clone(),
            column.engine_type().clone(),
        );
        if let Some(execution_type) = execution_schema.and_then(|schema| schema.binding(ordinal)) {
            fact = fact.with_execution_type(execution_type);
        }
        facts.push(fact);
        named.push((reference, column.clone()));
    }
    Ok((facts.into_boxed_slice(), named.into_boxed_slice()))
}

/// The physical facts the connector guarantees, in the request's own ordinals.
pub fn read_properties(
    properties: &ConnectorReadProperties<ConnectorReadColumnHandle>,
    ordinals: &BTreeMap<ConnectorReadColumnHandle, u32>,
    name: &str,
) -> Result<ProjectedReadProperties, ConnectorReadError> {
    let distribution = match properties.distribution() {
        ConnectorReadDistribution::Unconstrained => ProjectedReadDistribution::Unconstrained,
        ConnectorReadDistribution::Singleton => ProjectedReadDistribution::Singleton,
        ConnectorReadDistribution::RoundRobin => ProjectedReadDistribution::RoundRobin,
        // A partitioned read is only usable as a plan property with a
        // proof the connector contract does not carry: a hash read needs
        // its exact partition-count token, a bucket read its
        // ordinal-domain evidence. Claiming the property without them
        // would let the plan skip an exchange on a guarantee nobody made.
        ConnectorReadDistribution::Hash { .. }
        | ConnectorReadDistribution::BucketShuffle { .. } => {
            return Err(format!(
                "connector read of {name} declares a partitioned distribution without the \
                     partition proof a plan property requires"
            )
            .into());
        }
    };
    let ordering = properties
        .ordering()
        .iter()
        .map(|key| {
            let request_ordinal = ordinals.get(key.column()).copied().ok_or_else(|| {
                ConnectorReadError::Contract({
                    format!("connector read of {name} orders by a column it does not project")
                })
            })?;
            Ok(ProjectedReadOrderingKey {
                request_ordinal,
                direction: match key.direction() {
                    ConnectorReadSortDirection::Ascending => SortDirection::Ascending,
                    ConnectorReadSortDirection::Descending => SortDirection::Descending,
                },
                null_ordering: match key.null_ordering() {
                    ConnectorReadNullOrdering::First => NullOrdering::First,
                    ConnectorReadNullOrdering::Last => NullOrdering::Last,
                },
            })
        })
        .collect::<Result<Vec<_>, ConnectorReadError>>()?;
    Ok(ProjectedReadProperties {
        distribution,
        ordering: ordering.into_boxed_slice(),
    })
}

/// The request-scoped control one read's attempt access is sealed against.
pub fn request_control_for(
    read: &ConnectorControlReadBinding,
    context: &ConnectorRequestContext,
) -> Result<ConnectorReadRequestControl, ConnectorReadError> {
    let Some(factory) = read.request_factory() else {
        return Ok(ConnectorReadRequestControl::unsupported_attempt_access(
            read.metadata(),
            read.splits(),
        ));
    };
    let planning =
        ConnectorPlanningContext::try_from_request(context.clone().without_attempt_capabilities())
            .map_err(|error| {
                ConnectorReadError::from(error).context("read planning context".to_string())
            })?;
    factory.for_planning(&planning).map_err(|error| {
        ConnectorReadError::from(error).context("read request control".to_string())
    })
}

#[async_trait]
impl ConnectorReadFactPort for CoordinatorConnectorReadFacts {
    type Access = FrozenConnectorReadAccess;
    async fn resolve_connector_relations(
        &self,
        needs: &[novarocks_sql::compiler::ConnectorRelationNeed],
    ) -> Result<
        Vec<novarocks_sql::compiler::ConnectorRelationFact>,
        novarocks_sql::compiler::SqlCompileError,
    > {
        self.plan_relations(needs)
            .await
            .map_err(ConnectorReadError::into_compile)
    }
    async fn resolve_connector_reads(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<Self::Access>,
    ) -> Result<Vec<ConnectorReadFact>, novarocks_sql::compiler::SqlCompileError> {
        self.resolve_connector_reads_typed(needs, taken)
            .await
            .map_err(|error| error.into_compile())
    }
}
