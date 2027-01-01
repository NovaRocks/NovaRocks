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

//! One physical rewrite writer spans every file group of the original operation.
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::io_admission;
use std::sync::Arc;
mod distributed_rewrite;
mod pinned_connector_read;
mod rewrite_computation;
mod rewrite_preparation;
mod writer;
pub use writer::*;

struct RewritePlanning<'a> {
    execution: &'a novarocks_query::admitted_query_context::QueryExecutionContext,
    connector_context: &'a ConnectorRequestContext,
    kernel: &'a RewriteServices,
}
use novarocks_connector_api::connector::{ConnectorRewriteCohortRead, ConnectorWriteCohortId};
use novarocks_connector_types::ConnectorWriteInputShape;
/// One exact rewrite cohort, planned and encoded, waiting to be submitted.
///
/// The plan and the session that commits it are held together because they
/// are one decision: the writer handle the plan states is the handle this
/// session sealed, and a plan paired with a different session would stage
/// rows a commit never takes over.
pub struct PreparedDistributedRewriteCohort {
    description: novarocks_query::preparation::FrozenExecutionDescription,
    template: novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate,
    write_session: std::sync::Arc<crate::write_session::ConnectorWriteSession>,
}

impl PreparedDistributedRewriteCohort {
    /// Consume this exact frozen cohort through the common governed Write
    /// consumer. Its receiving port appends once to this SAME session; the
    /// returned Ready is not an input to legacy accumulate(prepared).
    pub(crate) fn prepare_computation(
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
        let options = novarocks_query::preparation::contract::synthetic_query_options();
        crate::consumer::prepare_write_computation(
            self.description,
            self.template,
            Arc::new(
                novarocks_query::preparation::contract::ResolvedQueryOptions::from_upstream(Some(
                    options,
                )),
            ),
            self.write_session,
            initial,
            runtime,
        )
    }
}

pub(super) struct RewriteCohortRecipe {
    bindings: Arc<crate::planning::WriteBindings>,
    physical_plan: novarocks_sql::planning::query_execution::FrozenConnectorScanPlan,
    sink: novarocks_sql::planning::dml::DmlWritePlanInput,
    need: novarocks_sql::compiler::ConnectorReadNeed,
    session: crate::rewrite::distributed_rewrite::ConnectorDistributedRewriteSession,
    cohort_id: ConnectorWriteCohortId,
    execution: novarocks_query::admitted_query_context::QueryExecutionContext,
}
struct RewriteCohortPlanParts {
    encoded: novarocks_query::preparation::physical_encoding::PreparedStaticPlan,
    description: novarocks_query::preparation::FrozenExecutionDescription,
    version: novarocks_physical_plan::PlanVersionId,
}
fn prepare_rewrite_cohort_recipe(
    session: &crate::rewrite::distributed_rewrite::ConnectorDistributedRewriteSession,
    cohort_id: ConnectorWriteCohortId,
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RewriteCohortRecipe, novarocks_sql::compiler::SqlCompileError> {
    let cohort = session
        .plan()
        .cohorts()
        .iter()
        .find(|candidate| candidate.cohort_id() == cohort_id)
        .ok_or_else(|| "distributed rewrite execution names an unknown cohort".to_string())?;
    let table_bindings = Arc::new(crate::planning::WriteBindings::try_new()?);
    // A cohort that rewrites table rows names exactly the data files its
    // commit replaces, so its read is frozen from that set. A cohort that
    // rewrites delete artifacts reads no table rows at all, so it has no data
    // file set to be frozen from and names its frozen group instead -- the
    // same group its commit resolves the replaced artifacts from.
    let (cohort_read, source_binding, physical_plan) = match cohort.read() {
        ConnectorRewriteCohortRead::PinnedFileSet(pinned) => {
            let read = novarocks_query::preparation::bindings::QueryPinnedFileSetRead {
                pinned: pinned.clone(),
                planning_pin: session.rewrite().planning_pin(),
            };
            let source_binding =
                crate::rewrite::distributed_rewrite::admit_pinned_rewrite_scan_binding(
                    table_bindings.as_ref(),
                    cohort.scan_execution_schema(),
                    read.clone(),
                )?;
            let physical_plan =
                crate::rewrite::distributed_rewrite::pinned_rewrite_scan_physical_plan(
                    cohort.scan_execution_schema(),
                    source_binding,
                )?;
            (
                novarocks_query::preparation::bindings::QueryFrozenCohortRead::PinnedFileSet(read),
                source_binding,
                physical_plan,
            )
        }
    };
    // The session sealed one logical target per frozen group, so this group's
    // writer recipe and its ordinal both come from there. Deriving the ordinal
    // from anything else would let a group's artifacts be attributed to another
    // group's writer, which the prepared set cannot catch.
    let write_target = session
        .write_target(cohort_id)
        .map_err(|error| format!("resolve frozen rewrite group write target: {error}"))?;
    let target_binding =
        novarocks_query::preparation::write_sink::admit_session_connector_write_target(
            table_bindings.as_ref(),
            rewrite_target_identity(session, cohort_id),
            write_target,
            session.rewrite().planning_pin(),
        )?;
    let sink = novarocks_query::preparation::write_sink::dml_write_plan_input_for_admitted_target(
        table_bindings.as_ref(),
        target_binding,
        rewrite_sink_mode(write_target.input())?,
        novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
    )?;
    novarocks_query::preparation::request::validate_request_context(context)?;

    // Freeze the read. The capability it leaves is deposited as it is taken,
    // so the plan and what performs its read are accounted for together.
    let need = crate::rewrite::distributed_rewrite::rewrite_cohort_connector_read_need(
        source_binding,
        cohort.scan_execution_schema(),
        &cohort_read,
    )?;
    Ok(RewriteCohortRecipe {
        bindings: table_bindings,
        physical_plan,
        sink,
        need,
        session: session.clone(),
        cohort_id,
        execution: execution.clone(),
    })
}

fn freeze_rewrite_cohort_recipe(
    recipe: &RewriteCohortRecipe,
    read_fact: novarocks_sql::compiler::ConnectorReadFact,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<
        novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess,
    >,
    function_catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    static_plan_carrier: &novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &novarocks_sql::compiler::SqlCompileControl,
    statement: &novarocks_query::preparation::physical_encoding::StatementEncoding,
) -> Result<RewriteCohortPlanParts, novarocks_sql::compiler::SqlCompileError> {
    let session = &recipe.session;
    let execution = &recipe.execution;
    let write_session = session
        .write_session()
        .ok_or("rewrite no-op has no write session")?;
    let write_target = session
        .write_target(recipe.cohort_id)
        .map_err(|e| e.to_string())?;
    let optimizer_settings = execution.optimizer_settings().clone();
    let write_handle = write_session
        .writer_payload(write_target.ordinal())
        .map_err(|error| format!("encode distributed rewrite writer handle: {error}"))?;
    // The plan names each written field by the token the connector issued, and
    // the connector matches its own schema by name, so the names travel beside
    // the sealed handle -- from the very bindings the tokens came from.
    let write_target_facts = novarocks_query::preparation::physical_encoding::WriteTargetFacts {
        session: write_session.as_ref(),
    };

    let plan = novarocks_sql::planning::dml::build_final_frozen_connector_write_plan(
        recipe.physical_plan.clone(),
        recipe.sink.clone(),
        write_target.ordinal(),
        write_target.statistics().requirements(),
        function_catalog.clone(),
        sealed_functions,
        &optimizer_settings,
        novarocks_sql::planning::dml::DmlFinalWritePlanContext::new(
            novarocks_sql::planning::dml::DmlFinalPlanContext::new(
                novarocks_query::preparation::physical_encoding::mint_plan_version(),
                novarocks_query::preparation::contract::completed_plan_dop_domain(None)?,
                novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new([read_fact])?,
            ),
            novarocks_sql::planning::dml::DmlFinalizedWriteTargetSet::try_new([
                novarocks_sql::planning::dml::DmlFinalizedWriteTarget {
                    ordinal: write_target.ordinal(),
                    handle: write_handle,
                },
            ])?,
        ),
        execution
            .sql_semantics()
            .sql_mode()
            .decimal_overflow_policy(),
        constant_policy,
        control,
    )?;
    let version = plan.plan().version();
    let candidate = novarocks_query::preparation::CompletedPhysicalPlanCandidate::for_sql_program(
        plan, control,
    )
    .and_then(|candidate| {
        candidate.freeze_root_output(novarocks_result_types::FrozenRootOutput::InternalFacts(
            novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
        ))
    })
    .map_err(|error| error.to_string())?;
    let encoded =
        novarocks_query::preparation::physical_encoding::encode_completed_write_plan_borrowed(
            candidate,
            access,
            static_plan_carrier,
            &write_target_facts,
            control,
            statement,
        )
        .map_err(encode_compile_error)?;
    // Every fallible pairing/description check still borrows the unique access
    // held in the original CPU Source. The final receiving step only moves it.
    let encoded = encoded
        .prepare_access(access)
        .map_err(encode_compile_error)?;
    let scheduling = encoded.scheduling_facts(version)?;
    let description = novarocks_query::preparation::FrozenExecutionDescription::for_completed_plan(
        novarocks_query::api::QueryExecutionKind::Write,
        encoded.candidate().clone(),
        scheduling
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
    Ok(RewriteCohortPlanParts {
        encoded,
        description,
        version,
    })
}

fn finish_rewrite_cohort_recipe(
    recipe: &RewriteCohortRecipe,
    parts: RewriteCohortPlanParts,
    access: novarocks_query::preparation::FinalPlanRuntimeAccess<
        novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess,
    >,
) -> Result<PreparedDistributedRewriteCohort, novarocks_sql::compiler::SqlCompileError> {
    // Same access was already checked by prepare_access; bind is infallible.
    let template =
        novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate::from_encoding(
            parts.encoded.bind_access(access),
            parts.version,
        );
    Ok(PreparedDistributedRewriteCohort {
        description: parts.description,
        template,
        write_session: recipe
            .session
            .write_session()
            .expect("same non-noop Rewrite recipe")
            .clone(),
    })
}

/// How much one rewrite cohort's scan may return in a batch.
///
/// A cohort has no session to lower this, so it states the contract's own
/// maximum, which means "unconstrained" rather than a number someone chose.
fn rewrite_target_identity(
    session: &crate::rewrite::distributed_rewrite::ConnectorDistributedRewriteSession,
    cohort_id: ConnectorWriteCohortId,
) -> novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity {
    novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity::new(
        session
            .rewrite()
            .descriptor()
            .catalog_name
            .as_str()
            .to_string(),
        "__connector_rewrite",
        format!("cohort_{}", hex::encode(cohort_id.to_bytes())),
    )
}

fn rewrite_sink_mode(
    input: &ConnectorWriteInputShape,
) -> Result<novarocks_sql::planning::dml::DmlWriteSinkMode, String> {
    match input {
        ConnectorWriteInputShape::Data { .. } => {
            Ok(novarocks_sql::planning::dml::DmlWriteSinkMode::Data)
        }
        ConnectorWriteInputShape::RowLineage { .. } => {
            Ok(novarocks_sql::planning::dml::DmlWriteSinkMode::RowLineageData)
        }
        _ => Err("OPTIMIZE requires a data-file writer input".to_string()),
    }
}

pub fn encode_compile_error(
    error: novarocks_plan_codec::PhysicalEncodeError,
) -> novarocks_sql::compiler::SqlCompileError {
    match error {
        novarocks_plan_codec::PhysicalEncodeError::Control(error) => error.into(),
        other => novarocks_sql::compiler::SqlCompileError::CompilationSource(
            novarocks_failure_types::SharedFailureCause::new(other),
        ),
    }
}
