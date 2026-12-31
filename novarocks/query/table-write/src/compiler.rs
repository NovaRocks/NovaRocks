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

use crate::kernel as domain;
use crate::planning::WriteBindings;
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query::preparation::request::connector_session;
use novarocks_sql_parser::ast::Query;
use std::sync::Arc;
/// Compile the original INSERT source after asynchronously observing its
/// catalog, statistics and connector facts. The statement action must retain
/// `connector_source` until its close proves the original creator actually exited.
#[expect(
    clippy::too_many_arguments,
    reason = "The async write boundary retains the original statement, binding store and sealed session explicitly."
)]
pub async fn prepare_query_as_iceberg_write_with_write_session_async(
    state: &domain::DmlExecutionKernel,
    current_catalog: Option<&str>,
    current_database: &str,
    query: Arc<Query>,
    sink: novarocks_sql::planning::dml::DmlWritePlanInput,
    insert_source: bool,
    insert_policy: Option<Arc<novarocks_sql::compiler::SqlInsertPolicy>>,
    table_bindings: Arc<WriteBindings>,
    query_opts: Option<QueryOptions>,
    root_distribution: novarocks_sql::compiler::RootDistributionRequirement,
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    write_session: Arc<crate::write_session::ConnectorWriteSession>,
    overlays: &[novarocks_catalog::query_materializer::QueryLocalTableOverlay],
    connector_source: &crate::planning::WriteSource,
    system_table_sources: crate::planning::SystemTableSourcePolicy,
) -> Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
    let query_opts = Some(
        query_opts.unwrap_or_else(novarocks_query::preparation::contract::synthetic_query_options),
    );
    let capacity = execution
        .result_capacity()
        .cloned()
        .ok_or_else(|| "async DML compilation requires the admitted result capacity".to_owned())?;
    let scope = crate::planning::WriteScope::binding_only(
        execution.view_owners(),
        Arc::clone(&table_bindings),
        connector_context.clone(),
        current_catalog,
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| error.to_string())?
    .with_query_local_overlays(overlays.to_vec())
    .with_system_table_source_policy(system_table_sources);
    connector_source.install(
        scope.with_snapshot_planning_owned(
            novarocks_query::preparation::planning::sql_compile_control_from_execution(execution),
            execution.cancellation().clone(),
        ),
        connector_session(connector_context)?,
        Arc::clone(execution.session_property_inputs()),
    )?;
    let cpu = crate::execution::planning_cpu::WritePlanningCpu::new(state, execution)?;
    let parameters = execution.prepared_parameters().cloned();
    let root_use = if insert_source {
        novarocks_sql::compiler::SqlQueryRootUse::WriteSource
    } else {
        novarocks_sql::compiler::SqlQueryRootUse::Result
    };
    let (bound, sink) = cpu
        .bind(
            state,
            execution,
            &table_bindings,
            connector_source,
            crate::execution::planning_cpu::WriteSourceCompilation {
                session: novarocks_sql::compiler::SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: current_catalog.map(str::to_string),
                    current_database: current_database.to_string(),
                    optimizer_settings: execution.optimizer_settings().clone(),
                },
                intent: novarocks_sql::compiler::SqlCompileIntent::IcebergWrite {
                    root_distribution,
                },
                root_use,
            },
            false,
            move |_| {
                let query = (*query).clone();
                let prepared = match parameters {
                    Some(parameters) => parameters.complete_query(query)?,
                    None => query,
                };
                Ok((prepared, sink))
            },
            move |sink, control| {
                let mut assignments = sink.root_write_assignments(control)?;
                if insert_source && let Some(sites) = assignments.as_mut() {
                    Arc::make_mut(sites).mark_insert_source();
                }
                if let Some(policy) = insert_policy {
                    let sites = assignments.as_mut().ok_or_else(|| {
                        novarocks_sql::compiler::SqlCompileError::InvalidRequest(
                            "INSERT policies require assigned write fields".into(),
                        )
                    })?;
                    Arc::make_mut(sites).set_insert_policy(policy);
                }
                Ok(assignments)
            },
        )
        .await?;
    cpu.publish_references(&bound);
    let workers = novarocks_query::preparation::planning::wait_for_workers(execution).await?;
    let planning = async {
        use novarocks_query::preparation::statistics::QueryStatisticsContext;
        use novarocks_sql::compiler::SqlOptimizeRequest;
        use novarocks_sql::planning::dml::DmlFinalizedWriteTarget;
        let analyzed = cpu.run("logical", move |_| bound.plan()).await?;
        let statistics = QueryStatisticsContext::from_statistics_resolver_with_bindings_async(
            state.unified_statistics(),
            Arc::clone(&table_bindings),
            connector_context,
        )
        .await?;
        let ordinal = write_session.sole_target()?.ordinal();
        let requirements = write_session
            .statistics_requirements(ordinal)
            .map_err(|error| error.to_string())?
            .to_vec();
        let write_handle = write_session
            .writer_payload(ordinal)
            .map_err(|error| error.to_string())?;
        let settings = execution.optimizer_settings().clone();
        let pipeline_dop =
            novarocks_query::preparation::contract::completed_plan_dop_domain(query_opts.as_ref())?;
        let (completion, needs) = cpu
            .run("optimize", move |control| {
                let request = SqlOptimizeRequest::new(analyzed, &statistics, workers, control);
                let policy = request.decimal_overflow_policy();
                novarocks_sql::planning::dml::begin_final_connector_write_plan(
                    request,
                    sink,
                    ordinal,
                    &requirements,
                    &settings,
                    policy,
                    pipeline_dop,
                )
            })
            .await?;
        let assembly = complete_write(
            state,
            &cpu,
            connector_source,
            completion,
            needs,
            move |_| {
                Ok(DmlFinalizedWriteTarget {
                    ordinal,
                    handle: write_handle,
                })
            },
            query_opts,
            write_session,
            novarocks_query::preparation::physical_encoding::StatementEncoding::of(execution)?,
        )
        .await?;
        assembly.show_plan(state, connector_context).await;
        Ok(assembly)
    };
    execution
        .cancellation()
        .within_planning_limit(planning, crate::dml::error::DmlExecutionError::from_compile)
        .await
}

/// One admitted write, planned and encoded, waiting to be submitted.
///
/// The plan and the session that commits it are held together because they
/// are one decision: the writer handle the plan states is the handle this
/// session sealed.
pub struct PreparedDmlWriteAssembly {
    description: novarocks_query::preparation::FrozenExecutionDescription,
    template: novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate,
    query_options: Option<QueryOptions>,
    write_session: std::sync::Arc<crate::write_session::ConnectorWriteSession>,
}

impl PreparedDmlWriteAssembly {
    pub fn new(
        encoded: novarocks_query::preparation::physical_encoding::EncodedCompletedPlan,
        version: novarocks_physical_plan::PlanVersionId,
        query_options: Option<QueryOptions>,
        write_session: std::sync::Arc<crate::write_session::ConnectorWriteSession>,
    ) -> Result<Self, String> {
        let (template, candidate) = novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate::from_encoding_with_candidate(encoded,version);
        let description =
            novarocks_query::preparation::FrozenExecutionDescription::for_completed_plan(
                novarocks_query::api::QueryExecutionKind::Write,
                candidate,
                template
                    .attempt_scheduling_facts()?
                    .fragments
                    .iter()
                    .flat_map(|fragment| fragment.scans.iter().map(|scan| scan.scan))
                    .collect(),
                novarocks_query::preparation::OutputContract::CompletionOnly,
                novarocks_coordination_types::ExecutionEffect::External,
                Vec::new(),
                novarocks_query::preparation::FrozenCostEstimate::unknown(
                    novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
                ),
                novarocks_query::preparation::ExecutionResourceRequirements::unknown(
                    novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
                ),
            )?;
        Ok(Self {
            description,
            template,
            query_options,
            write_session,
        })
    }

    /// Let the statement detail describe this plan if its submitter can see
    /// every name in it.
    pub(crate) fn show_plan(
        &self,
        state: &domain::DmlExecutionKernel,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> impl Future<Output = ()> + Send + use<> {
        let policy = state.connector_control_host().access_control();
        let display = self.template.plan_display().cloned();
        let context = context.clone();
        async move {
            novarocks_query::preparation::access_checks::show_plan(
                &context,
                policy,
                display.as_ref(),
            )
            .await;
        }
    }

    /// Consume the same completed write through the closed internal consumer.
    /// The original reservation and stable session cross once into the common
    /// logical execution path; this does not start an attempt.
    pub fn prepare_computation(
        self,
        initial: novarocks_query::logical_execution::InitialComputationReservation,
        runtime: novarocks_query::statement_computation::DecodedConsumerRuntime,
    ) -> Result<
        (
            novarocks_query::logical_execution::PreparedLogicalComputation,
            novarocks_query::api::ReservedExecutionIdentity,
            crate::consumer::WriteComputationOutput,
        ),
        novarocks_query::api::QueryExecutionError,
    > {
        crate::consumer::prepare_write_computation(
            self.description,
            self.template,
            Arc::new(
                novarocks_query::preparation::contract::ResolvedQueryOptions::from_upstream(
                    self.query_options,
                ),
            ),
            self.write_session,
            initial,
            runtime,
        )
    }
}

pub async fn complete_write(
    state: &domain::DmlExecutionKernel,
    cpu: &crate::execution::planning_cpu::WritePlanningCpu,
    connector_source: &crate::planning::WriteSource,
    mut completion: novarocks_sql::planning::dml::DmlWriteCompletion,
    needs: Box<[novarocks_sql::compiler::ConnectorReadNeed]>,
    target: impl FnOnce(
        &crate::write_session::ConnectorWriteSession,
    ) -> Result<novarocks_sql::planning::dml::DmlFinalizedWriteTarget, String>
    + Send,
    query_opts: Option<QueryOptions>,
    write_session: Arc<crate::write_session::ConnectorWriteSession>,
    statement: novarocks_query::preparation::physical_encoding::StatementEncoding,
) -> Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
    let access_sink = novarocks_query::preparation::ReadAccessSink::new();
    let facts = connector_source
        .resolve_connector_reads(&needs, &access_sink)
        .await?;
    let system_facts = connector_source
        .resolve_write_snapshots(completion.system_table_needs())
        .await?;
    let completion = cpu
        .run("snapshots", move |control| {
            completion.install_system_tables(system_facts.into_boxed_slice(), &control)?;
            Ok::<_, novarocks_sql::compiler::SqlCompileError>(completion)
        })
        .await?;
    connector_source
        .close()
        .await
        .map_err(|error| format!("{}: {}", error.detail(), error.cause()))?;
    let access = access_sink
        .try_into_access()
        .map_err(|(error, _)| error.to_string())?;
    let target = target(&write_session)?;
    let state = state.clone();
    cpu.encode(connector_source, move |control| {
        finish_prepared_iceberg_write_assembly(
            &state,
            completion,
            facts,
            access,
            target,
            query_opts,
            write_session,
            &control,
            &statement,
        )
    })
    .await
}

fn finish_prepared_iceberg_write_assembly(
    state: &domain::DmlExecutionKernel,
    completion: novarocks_sql::planning::dml::DmlWriteCompletion,
    facts: Vec<novarocks_sql::compiler::ConnectorReadFact>,
    access: novarocks_query::preparation::FinalPlanRuntimeAccess<
        novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess,
    >,
    target: novarocks_sql::planning::dml::DmlFinalizedWriteTarget,
    query_opts: Option<QueryOptions>,
    write_session: Arc<crate::write_session::ConnectorWriteSession>,
    completion_control: &novarocks_sql::compiler::SqlCompileControl,
    statement: &novarocks_query::preparation::physical_encoding::StatementEncoding,
) -> Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
    let write_target_facts = novarocks_query::preparation::physical_encoding::WriteTargetFacts {
        session: write_session.as_ref(),
    };
    let plan = completion.finish(
        novarocks_query::preparation::physical_encoding::mint_plan_version(),
        novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new(facts)?,
        novarocks_sql::planning::dml::DmlFinalizedWriteTargetSet::try_new([target])?,
        completion_control,
    )?;
    let version = plan.plan().version();
    let candidate = novarocks_query::preparation::CompletedPhysicalPlanCandidate::for_sql_program(
        plan,
        completion_control,
    )
    .and_then(|candidate| {
        candidate.freeze_root_output(novarocks_result_types::FrozenRootOutput::InternalFacts(
            novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
        ))
    })
    .map_err(crate::dml::error::DmlExecutionError::from_completion)?;
    let paired = novarocks_query::preparation::CompletedPlanWithAccess::try_pair(candidate, access)
        .map_err(|(error, _returned)| error.to_string())?;
    let encoded = novarocks_query::preparation::physical_encoding::encode_completed_plan(
        paired,
        state.static_plan_carrier(),
        Some(&write_target_facts),
        completion_control,
        statement,
    )?;
    Ok(PreparedDmlWriteAssembly::new(
        encoded,
        version,
        query_opts,
        write_session,
    )?)
}

use crate::consumer::WriteComputationOutput;
/// How much one write's scan may return in a batch.
use novarocks_query::{
    api::{QueryExecutionError, ReservedExecutionIdentity},
    logical_execution::{InitialComputationReservation, PreparedLogicalComputation},
    statement_computation::{DecodedConsumerRuntime, StatementComputationAssembly},
};
impl StatementComputationAssembly for PreparedDmlWriteAssembly {
    type Output = WriteComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        self.prepare_computation(initial, runtime)
    }
}
