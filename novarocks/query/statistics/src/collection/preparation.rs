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

//! Statistics preparation borrows the original statement's fact and CPU slots.

use super::{
    StatisticsCollectionProgram, StatisticsRelationIdentity, admit_statistics_scan_binding,
    contract_violation,
};
use crate::decoded::{DecodedConsumerRuntime, StatisticsComputationOutput};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorRequestContext};
use novarocks_query::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::connector_read_facts::CoordinatorConnectorReadFacts;
use novarocks_query::logical_execution::{
    InitialComputationReservation, PreparedLogicalComputation,
};
use novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate;
use novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess;
use novarocks_query::preparation::contract::{DistributedQueryError, DistributedQueryErrorKind};
use novarocks_query::preparation::package_freeze::CompiledPackageCarrier;
use novarocks_query::preparation::{
    CompilationAccess, ConnectorCreatorMode, ConnectorReadFactPort,
};
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::{QueryExecutionContext, QueryResultCapacityBinding},
    api::{QueryExecutionError, ReservedExecutionIdentity},
    preparation::{
        CompletedPhysicalPlanCandidate, FinalPlanRuntimeAccess, FrozenExecutionDescription,
        ReadAccessSink,
    },
};
use std::sync::Arc;

/// Process handles only. The original action owns both stable receiving slots
/// and its CompletionCustody; this value creates no second statement owner.
pub struct StatisticsComputationPlanningServices<'a> {
    pub apply_operations_bytes: usize,
    pub connector_control: Arc<novarocks_catalog::ConnectorControlHost>,
    pub blocking: &'a ConnectorBlockingIoSupervisor,
    pub functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub static_plan_carrier: CompiledPackageCarrier,
    pub wake: Arc<dyn novarocks_query::wake::StatusIntakeWake>,
}

/// Inline in the original Action PlanSlot, before any borrowed resolution.
/// No capability belongs to the disposable planning Future. After actual
/// Connector close the same unpaired capabilities remain here for its owner.
#[derive(Default)]
pub struct StatisticsPreparationCustody {
    reader: Option<CoordinatorConnectorReadFacts>,
    sink: Option<ReadAccessSink<FrozenConnectorReadAccess>>,
    access: Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    returned:
        Option<Vec<novarocks_query::preparation::FrozenReadAccess<FrozenConnectorReadAccess>>>,
    started: bool,
    closed: bool,
}
impl StatisticsPreparationCustody {
    pub fn receive_access_in(
        &mut self,
        source: &mut Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    ) {
        if source.is_some() {
            assert!(self.sink.is_none() && self.access.is_none() && self.returned.is_none());
            self.access = source.take();
        }
    }
    pub async fn close(
        &mut self,
    ) -> Result<(), novarocks_query::api::StatementBackendHealthFailure> {
        if let Some(reader) = &self.reader {
            reader.join_local_closed().await.map_err(|cause| {
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "completion Connector creator actual exit is unproven",
                    cause,
                )
            })?;
        }
        drop(self.reader.take());
        // The Connector has truly joined: a late freeze can no longer deposit.
        // Take into the SAME original receiving slot, never clear/drop entries
        // in a temporary Future or a ReadAccessSink destructor under its lock.
        if let Some(sink) = self.sink.take() {
            assert!(self.returned.is_none() && self.access.is_none());
            self.returned = Some(sink.into_taken());
        }
        if let Some(access) = self.access.take() {
            assert!(self.returned.is_none());
            self.returned = Some(access.into_taken());
        }
        self.closed = true;
        Ok(())
    }
}

pub type StatisticsPreparationJob =
    novarocks_query::internal_result_cpu::PlanCpuJob<StatisticsPlanCpuInput>;
pub type StatisticsPreparationOutcome =
    Result<PreparedStatisticsComputationAssembly, StatisticsPreparationFailure>;

/// Domain refusal and the original CPU admission/control fact stay distinct.
/// Raw worker/forwarder/Drop failures remain in the same job's health packet.
pub enum StatisticsPreparationFailure {
    Domain(DistributedQueryError),
    Cpu(Box<novarocks_query::execution_error::ExecutionFailureInput>),
}

/// A signed plan and its exact Connector program. This is not a computation
/// result: the original decoded consumer must still prove both receipts.
pub struct PreparedStatisticsComputationAssembly {
    description: FrozenExecutionDescription,
    template: PreparedDistributedAttemptTemplate,
    options: novarocks_execution_types::query_options::QueryOptions,
    program: StatisticsCollectionProgram,
}
impl PreparedStatisticsComputationAssembly {
    pub fn prepare_computation(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            StatisticsComputationOutput,
        ),
        QueryExecutionError,
    > {
        let (prepared, output) = crate::decoded::prepare_statistics_computation(
            self.description,
            self.template,
            Arc::new(
                novarocks_query::preparation::contract::ResolvedQueryOptions::from_upstream(Some(
                    self.options,
                )),
            ),
            &self.program,
            runtime,
        )?;
        let (prepared, reserved) = prepared
            .with_initial_reservation(initial)
            .map_err(|error| {
                QueryExecutionError::from_execution(error.into_execution_failure_input())
            })?;
        Ok((prepared, reserved, output))
    }
}

/// Mutable borrows of the original Action PlanSlot's stable receiving cells.
pub struct StatisticsPreparationCells<'a> {
    pub custody: &'a mut StatisticsPreparationCustody,
    pub job: &'a mut Option<StatisticsPreparationJob>,
    pub outcome: &'a mut Option<StatisticsPreparationOutcome>,
}

/// The borrowed future owns neither the Connector join nor the CPU job. Its
/// caller keeps `connector`, `job` and `outcome` in the same stable action and
/// joins their actual exits even when this preparation future is cancelled.
/// The outer error is pre-CPU preparation; the original typed CPU failure stays
/// in `outcome`, and is never reclassified from diagnostic text.
pub async fn prepare_statistics_computation_in(
    services: StatisticsComputationPlanningServices<'_>,
    execution: &QueryExecutionContext,
    context: ConnectorRequestContext,
    identity: &StatisticsRelationIdentity,
    program: StatisticsCollectionProgram,
    planning_pin: ConnectorControlPlanningPin,
    stage: &StatementContext,

    cells: StatisticsPreparationCells<'_>,
) -> Result<(), DistributedQueryError> {
    let StatisticsPreparationCells {
        custody,
        job,
        outcome,
    } = cells;
    if job.is_some() || outcome.is_some() || custody.started || custody.closed {
        return Err(contract_violation(
            "statistics preparation already owns its original CPU slot",
        ));
    }
    let capacity = computation_capacity(execution, stage).map_err(work_failure)?;
    let (bindings, scan) = prepare_statistics_scan(identity, &program, planning_pin)?;
    let need = novarocks_sql::planning::dml::statistics_connector_read_need(&scan)
        .map_err(contract_violation)?;
    let scope = CompilationAccess::new(
        ConnectorCreatorMode::GovernedReadIo,
        execution.view_owners(),
        bindings,
        context.clone(),
        Some(&identity.catalog),
        stage,
        capacity.try_clone().map_err(work_failure)?,
    )
    .map_err(work_failure)?;
    let reader = custody.reader.insert(
        CoordinatorConnectorReadFacts::binding_only(
            services.apply_operations_bytes,
            services.connector_control,
            Arc::clone(scope.bindings()),
            novarocks_query::preparation::request::connector_session(&context)
                .map_err(contract_violation)?,
            Arc::clone(execution.session_property_inputs()),
            scope.connector_context().clone(),
            services.blocking.clone(),
            scope.capacity().clone(),
        )
        .for_analyze()
        .with_creator_mode(scope.creator_mode()),
    );
    custody.sink = Some(ReadAccessSink::new());
    custody.started = true;
    let mut facts = reader
        .resolve_connector_reads(
            &[need],
            custody.sink.as_ref().expect("stable original Stats sink"),
        )
        .await
        .map_err(DistributedQueryError::from_compile)?;
    if facts.len() != 1 {
        return Err(contract_violation(
            "statistics preparation requires its one exact scan fact",
        ));
    }
    let fact = facts.pop().expect("one original scan fact");
    match custody
        .sink
        .take()
        .expect("same original Stats sink")
        .try_into_access()
    {
        Ok(access) => custody.access = Some(access),
        Err((error, returned)) => {
            custody.returned = Some(returned);
            return Err(contract_violation(error.to_string()));
        }
    }
    // The installed Connector remains in its original stable custody; all
    // potentially expensive pure work is in the existing finite CPU owner.
    let cpu = services
        .blocking
        .connector_creator_cpu()
        .map_err(work_failure)?;
    let source = cpu.connector_creator_source(stage).map_err(work_failure)?;
    let window = capacity.try_window_alias().map_err(work_failure)?;
    *job = Some(cpu.submit_plan(
        StatisticsPlanCpuInput {
            execution: execution.clone(),
            scan,
            fact,
            access: custody.access.take(),
            program: Some(program),
            functions: services.functions,
            sealed_functions: services.sealed_functions,
            constant_policy: services.constant_policy,
            static_plan_carrier: services.static_plan_carrier,
            staged: None,
            started: false,
        },
        window,
        source,
        execution.cancellation().clone(),
        services.blocking.runtime(),
        services.wake,
    ));
    // Borrowed cancellation never owns either the worker receipt or this job.
    // Actual physical exit and the same forwarder join precede result transfer.
    std::future::poll_fn(|cx| {
        job.as_mut()
            .expect("same statistics CPU job")
            .poll_finish_in(cx, outcome, custody)
    })
    .await
    .map_err(|_original| {
        DistributedQueryError::new(
            DistributedQueryErrorKind::Failed,
            "original Statistics CPU health remains in its source",
        )
    })?;
    Ok(())
}

fn computation_capacity(
    execution: &QueryExecutionContext,
    stage: &StatementContext,
) -> Result<QueryResultCapacityBinding, StatementError> {
    let capacity = execution
        .result_capacity()
        .ok_or(StatementError::NotReady)?;
    if !capacity.is_root_backed_internal()
        || capacity.window_alias().is_preparation()
        || !capacity.window_alias().belongs_to(stage.results())
    {
        return Err(StatementError::Conflict);
    }
    stage.check()?;
    Ok(capacity.clone())
}
fn work_failure(error: StatementError) -> DistributedQueryError {
    DistributedQueryError::from_source(
        DistributedQueryErrorKind::Rejected,
        novarocks_failure_types::SharedFailureCause::new(error),
    )
}

pub struct StatisticsPlanCpuInput {
    execution: QueryExecutionContext,
    scan: novarocks_sql::planning::dml::StatisticsConnectorScan,
    fact: novarocks_sql::compiler::ConnectorReadFact,
    access: Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    program: Option<StatisticsCollectionProgram>,
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    static_plan_carrier: CompiledPackageCarrier,
    staged: Option<Result<StatisticsPlanParts, DistributedQueryError>>,
    started: bool,
}
impl StatisticsPlanCpuInput {
    #[cfg(feature = "test-support")]
    pub fn fixture_with_access(
        sealed: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        constant_policy: novarocks_functions::ConstantValidation,
        binding: novarocks_sql::binding::SqlTableBindingId,
        fact: novarocks_sql::compiler::ConnectorReadFact,
        access: FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    ) -> Self {
        use novarocks_connector_api::connector::{
            StatisticsArtifactIdentity, StatisticsReadVersion, StatisticsRequiredAggregation,
        };
        use novarocks_connector_types::StatisticsScanColumn;
        use novarocks_connector_types::{CatalogName, ConnectorTableHandle};
        let program = StatisticsCollectionProgram::try_new(
            ConnectorTableHandle::try_new(
                CatalogName::parse("catalog.analytics").unwrap(),
                bytes::Bytes::from_static(b"orders"),
            )
            .unwrap(),
            // Pin the fixture's exact version so its intended failure is the
            // unavailable aggregate, after the original read was captured.
            Some(StatisticsReadVersion {
                version_ordinal: 1,
                schema_id: 0,
            }),
            vec![
                StatisticsRequiredAggregation::try_new(
                    StatisticsScanColumn::try_new(
                        0,
                        "k",
                        novarocks_scalar_types::FunctionValueType::new(
                            arrow::datatypes::DataType::Int64,
                            false,
                        ),
                    )
                    .unwrap(),
                    "$uninstalled_statistics_aggregate",
                    StatisticsArtifactIdentity::try_new(vec![1], "test/blob").unwrap(),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let cancellation = novarocks_query::cancellation::QueryCancellationSource::new();

        Self {
            execution: QueryExecutionContext::new(
                novarocks_cluster_types::ClusterRole::Coordinator,
                novarocks_query::statement_workers::testkit::statement_workers(0),
                None,
                cancellation.view(),
                novarocks_sql::compiler::SessionOptimizerSettings::default(),
                novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            ),
            scan: novarocks_sql::planning::dml::StatisticsConnectorScan {
                binding,
                catalog: "catalog.analytics".into(),
                namespace: "db".into(),
                table: "orders".into(),
                version_ordinal: program.read_version().version_ordinal,
                schema_id: program.read_version().schema_id,
                columns: program.scan_columns(),
            },
            fact,
            access: Some(access),
            program: Some(program),
            functions: Arc::new(sealed.metadata().clone()),
            sealed_functions: sealed,
            constant_policy,
            static_plan_carrier: CompiledPackageCarrier::for_test(),
            staged: None,
            started: false,
        }
    }
    /// Every original capability/context remains in this stable Source. The
    /// closed worker only borrows it; panic cannot destroy its unique access.
    pub fn run_once(&mut self) {
        assert!(!self.started, "one original statistics planner invocation");
        let _cpu = self.execution.cancellation().charge_planning_cpu();
        self.started = true;
        self.staged = Some(build_statistics_plan_parts(
            &self.execution,
            self.scan.clone(),
            self.fact.clone(),
            self.access.as_ref().expect("original read access"),
            self.program.as_ref().expect("original statistics program"),
            self.functions.as_ref(),
            Arc::clone(&self.sealed_functions),
            self.constant_policy,
            &self.static_plan_carrier,
        ));
    }
    /// Return unused linear capabilities before any original input retirement.
    pub fn return_access_in(&mut self, custody: &mut StatisticsPreparationCustody) {
        custody.receive_access_in(&mut self.access);
    }
    /// Called only after the same actual physical receipt and forwarder join.
    pub fn take_result_in(
        &mut self,
        destination: &mut Option<StatisticsPreparationOutcome>,
    ) -> Result<(), &'static str> {
        if destination.is_some() {
            return Err("statistics destination is occupied");
        }
        let parts = self
            .staged
            .take()
            .ok_or("statistics worker has no result")?;
        *destination = Some(
            parts
                .map(|parts| {
                    finish_statistics_assembly(
                        parts,
                        self.access.take().expect("same original access"),
                        self.program.take().expect("same original program"),
                    )
                })
                .map_err(StatisticsPreparationFailure::Domain),
        );
        Ok(())
    }
}

pub(super) fn prepare_statistics_scan(
    identity: &StatisticsRelationIdentity,
    program: &StatisticsCollectionProgram,
    planning_pin: ConnectorControlPlanningPin,
) -> Result<
    (
        Arc<crate::StatisticsBindings>,
        novarocks_sql::planning::dml::StatisticsConnectorScan,
    ),
    DistributedQueryError,
> {
    if novarocks_sql::system_table::is_system_table_name(&identity.catalog, &identity.namespace) {
        return Err(DistributedQueryError::from_source(
            DistributedQueryErrorKind::Rejected,
            novarocks_failure_types::SharedFailureCause::new(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "statistics collection on system tables is unsupported",
                ),
            ),
        ));
    }
    if planning_pin.binding().descriptor().catalog_name != *program.table().owner() {
        return Err(contract_violation(
            "statistics collection planning pin does not own its resolved table handle",
        ));
    }
    if planning_pin.binding().descriptor().catalog_name.as_str() != identity.catalog {
        return Err(contract_violation(format!(
            "statistics collection of `{}` was planned through catalog `{}`",
            identity.fqn(),
            planning_pin.binding().descriptor().catalog_name.as_str()
        )));
    }
    let bindings = Arc::new(crate::StatisticsBindings::try_new().map_err(contract_violation)?);
    let binding =
        admit_statistics_scan_binding(bindings.as_ref(), identity, program, planning_pin)?;
    let scan = novarocks_sql::planning::dml::StatisticsConnectorScan {
        binding,
        catalog: identity.catalog.clone(),
        namespace: identity.namespace.clone(),
        table: identity.table.clone(),
        version_ordinal: program.read_version().version_ordinal,
        schema_id: program.read_version().schema_id,
        columns: program.scan_columns(),
    };

    Ok((bindings, scan))
}

struct StatisticsPlanParts {
    encoded: novarocks_query::preparation::physical_encoding::PreparedStaticPlan,
    description: FrozenExecutionDescription,
    options: novarocks_execution_types::query_options::QueryOptions,
    version: novarocks_physical_plan::PlanVersionId,
}
fn build_statistics_plan_parts(
    execution: &QueryExecutionContext,
    scan: novarocks_sql::planning::dml::StatisticsConnectorScan,
    fact: novarocks_sql::compiler::ConnectorReadFact,
    access: &FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    program: &StatisticsCollectionProgram,
    functions: &novarocks_functions::EngineFunctionCatalog,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    static_plan_carrier: &CompiledPackageCarrier,
) -> Result<StatisticsPlanParts, DistributedQueryError> {
    let completion_control =
        novarocks_query::preparation::planning::sql_compile_control_from_execution(execution);
    let plan = novarocks_sql::planning::dml::build_final_statistics_connector_plan(
        scan,
        program.required_aggregations(),
        functions,
        sealed_functions,
        execution.optimizer_settings(),
        novarocks_sql::planning::dml::DmlFinalPlanContext::new(
            novarocks_query::preparation::physical_encoding::mint_plan_version(),
            novarocks_query::preparation::contract::completed_plan_dop_domain(None)
                .map_err(contract_violation)?,
            novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new([fact])
                .map_err(contract_violation)?,
        ),
        execution
            .sql_semantics()
            .sql_mode()
            .decimal_overflow_policy(),
        constant_policy,
        &completion_control,
    )
    .map_err(DistributedQueryError::from_compile)?;
    let version = plan.plan().version();
    let candidate = CompletedPhysicalPlanCandidate::for_sql_program(plan, &completion_control)
        .and_then(|candidate| {
            candidate.freeze_root_output(novarocks_result_types::FrozenRootOutput::InternalFacts(
                novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
            ))
        })
        .map_err(|error| contract_violation(error.to_string()))?;
    let output = novarocks_query::preparation::OutputContract::from_completed_candidate(
        novarocks_query::api::QueryExecutionKind::Statistics,
        &candidate,
    )
    .map_err(contract_violation)?;
    let encoded = novarocks_query::preparation::physical_encoding::encode_completed_plan_borrowed(
        candidate,
        access,
        static_plan_carrier,
        &completion_control,
        &novarocks_query::preparation::physical_encoding::StatementEncoding::of(execution)
            .map_err(DistributedQueryError::from_encode)?,
    )
    .map_err(DistributedQueryError::from_encode)?;
    // All fallible signed-description/control work precedes the linear access
    // move. The CPU input remains its sole owner on any ordinary error/panic.
    let encoded = encoded
        .prepare_access(access)
        .map_err(DistributedQueryError::from_encode)?;
    let candidate = encoded.candidate().clone();
    let scheduling = encoded
        .scheduling_facts(version)
        .map_err(contract_violation)?;
    let description = FrozenExecutionDescription::for_completed_plan(
        novarocks_query::api::QueryExecutionKind::Statistics,
        candidate,
        scheduling
            .fragments
            .iter()
            .flat_map(|fragment| fragment.scans.iter().map(|scan| scan.scan))
            .collect(),
        output,
        novarocks_coordination_types::ExecutionEffect::None,
        Vec::new(),
        novarocks_query::preparation::FrozenCostEstimate::unknown(
            novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
        ),
        novarocks_query::preparation::ExecutionResourceRequirements::unknown(
            novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
        ),
    )
    .map_err(contract_violation)?;
    let options = novarocks_query::preparation::contract::synthetic_query_options();
    Ok(StatisticsPlanParts {
        encoded,
        description,
        options,
        version,
    })
}
fn finish_statistics_assembly(
    parts: StatisticsPlanParts,
    access: FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    program: StatisticsCollectionProgram,
) -> PreparedStatisticsComputationAssembly {
    let StatisticsPlanParts {
        encoded,
        description,
        options,
        version,
    } = parts;
    // The exact pairing was validated while borrowing this same access. No
    // fallible validation or Connector callback follows its one ownership move.
    let template =
        novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate::from_encoding(
            encoded.bind_access(access),
            version,
        );
    PreparedStatisticsComputationAssembly {
        description,
        template,
        program,
        options,
    }
}

impl novarocks_query::internal_result_cpu::MetadataTurn for StatisticsPlanCpuInput {
    fn run_once(&mut self) {
        self.run_once();
    }
}
impl novarocks_query::internal_result_cpu::PlanInput for StatisticsPlanCpuInput {
    type Outcome = StatisticsPreparationOutcome;
    type Custody = StatisticsPreparationCustody;
    fn cpu_failure(
        error: novarocks_query::execution_error::ExecutionFailureInput,
    ) -> Self::Outcome {
        Err(StatisticsPreparationFailure::Cpu(Box::new(error)))
    }
    fn take_result_in(
        &mut self,
        destination: &mut Option<Self::Outcome>,
    ) -> Result<(), &'static str> {
        self.take_result_in(destination)
    }
    fn return_access_in(&mut self, custody: &mut Self::Custody) {
        self.return_access_in(custody);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixed_scan_input(
        catalog: &str,
        namespace: &str,
        table: &str,
    ) -> (
        StatisticsRelationIdentity,
        StatisticsCollectionProgram,
        ConnectorControlPlanningPin,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use arrow::datatypes::DataType;
        use novarocks_connector_api::connector::{
            StatisticsArtifactIdentity, StatisticsReadVersion, StatisticsRequiredAggregation,
        };
        use novarocks_connector_types::StatisticsScanColumn;
        use novarocks_connector_types::{CatalogName, ConnectorTableHandle};
        let selected_catalog_name = CatalogName::parse(catalog).unwrap();
        let program = StatisticsCollectionProgram::try_new(
            ConnectorTableHandle::try_new(
                selected_catalog_name.clone(),
                bytes::Bytes::copy_from_slice(table.as_bytes()),
            )
            .unwrap(),
            Some(StatisticsReadVersion {
                version_ordinal: 7,
                schema_id: 3,
            }),
            vec![
                StatisticsRequiredAggregation::try_new(
                    StatisticsScanColumn::try_new(
                        0,
                        "k",
                        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                    )
                    .unwrap(),
                    "$test_stat",
                    StatisticsArtifactIdentity::try_new(vec![1], "test/blob").unwrap(),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let releases = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let released = releases.clone();
        let pin = ConnectorControlPlanningPin::new(
            Arc::new(novarocks_catalog::test_support::test_control_binding_for(
                selected_catalog_name,
                7,
            )),
            move || {
                released.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        );
        (
            StatisticsRelationIdentity::try_new(catalog, namespace, table).unwrap(),
            program,
            pin,
            releases,
        )
    }
    #[test]
    fn fixed_statistics_scan_refuses_system_targets_before_binding() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
        use std::error::Error;
        for (catalog, namespace, table) in [
            ("system", "metadata", "materialized_views"),
            ("catalog.analytics", "information_schema", "tables"),
        ] {
            let (identity, program, pin, releases) = fixed_scan_input(catalog, namespace, table);
            let Err(error) = prepare_statistics_scan(&identity, &program, pin) else {
                panic!("system statistics scan must be refused")
            };
            let cause = error
                .source()
                .unwrap()
                .downcast_ref::<SharedFailureCause>()
                .unwrap();
            assert_eq!(
                cause.downcast_ref::<ConnectorError>().unwrap().kind(),
                ConnectorErrorKind::Unsupported
            );
            assert_eq!(cause.failure_fact().class(), FailureClass::Unsupported);
            assert_eq!(releases.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }
    #[test]
    fn ordinary_fixed_statistics_scan_preserves_identity_version_and_pin() {
        let (identity, program, pin, releases) =
            fixed_scan_input("catalog.analytics", "db", "orders");
        let (bindings, scan) = prepare_statistics_scan(&identity, &program, pin).unwrap();
        assert_eq!(scan.catalog, "catalog.analytics");
        assert_eq!(scan.namespace, "db");
        assert_eq!(scan.table, "orders");
        assert_eq!(scan.version_ordinal, 7);
        assert_eq!(scan.schema_id, 3);
        assert_eq!(scan.columns.len(), 1);
        assert_eq!(releases.load(std::sync::atomic::Ordering::SeqCst), 0);
        drop(bindings);
        assert_eq!(releases.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn statistics_computation_requires_an_internal_window_beyond_preparation() {
        use novarocks_query::blocking_io::tests::admitted;
        use novarocks_query::cancellation::QueryCancellationSource;
        let (control, root, window) = admitted();
        let stage = root.statement.clone();
        let cancellation = QueryCancellationSource::new();
        let execution = QueryExecutionContext::new(
            novarocks_cluster_types::ClusterRole::Coordinator,
            novarocks_query::statement_workers::testkit::statement_workers(0),
            None,
            cancellation.view(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        );
        assert!(matches!(
            computation_capacity(&execution, &stage),
            Err(StatementError::NotReady)
        ));
        let binding =
            QueryResultCapacityBinding::try_new(&stage, stage.results().preparation()).unwrap();
        let execution = execution.with_result_capacity(binding).unwrap();
        assert!(matches!(
            computation_capacity(&execution, &stage),
            Err(StatementError::Conflict)
        ));
        // Reusing the same budget cannot turn a preparation alias into a grant.
        assert_eq!(control.results.snapshot().held_positions[2], 1);
        drop(execution);
        drop(window);
        root.statement.settle();

        control.admission.close();
        control.assert_idle();
    }
}
