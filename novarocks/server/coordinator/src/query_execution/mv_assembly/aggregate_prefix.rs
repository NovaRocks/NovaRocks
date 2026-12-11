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

//! Captured read-only prefix planning for an original aggregate MV refresh.

use std::sync::Arc;

use novarocks_mv::{
    aggregate_refresh::{AggregateResultPublication, AggregateStateWindow, AggregateStateWrite},
    persistence::identity::DocumentRevision,
    publication::MvRefreshPublicationIntent,
};
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::QueryExecutionKind,
    preparation::{
        CompletedPhysicalPlanCandidate, ExecutionResourceRequirements, FinalPlanRuntimeAccess,
        FrozenCostEstimate, FrozenEstimateUnknownReason, FrozenExecutionDescription,
        OutputContract,
    },
};
use novarocks_connector_types::ConnectorTableObjectId;
use novarocks_connector_api::connector::DocumentIdentity;

use crate::query_execution::{
    artifact::PreparedDistributedAttemptTemplate,
    contract::ResolvedQueryOptions,
    package_freeze::CompiledPackageCarrier,
    physical_encoding::{PreparedStaticPlan, encode_completed_plan_borrowed},
    provider_read_facts::FrozenProviderRead,
};

use super::{
    MvWritePreparationFailure,
    activation_cpu::{
        MvWriteActivationOriginal, MvWriteActivationOutput, MvWriteActivationRequest,
    },
    aggregate_state_write::{
        PreparedPrivateAggregateRefresh, capture_private_aggregate_state_input,
    },
    query_local_bindings::{
        bind_private_aggregate_content_target, freeze_captured_source_overlays,
    },
    refresh_cost::prepared_delta_volumes,
    refresh_preparation::{
        async_original::{
            MvCatalogCaptureInput, MvCatalogCaptureQuery, MvRefreshPreparationOriginal,
            MvRefreshPreparationOutput, capture_catalog,
        },
        io_gate::{MvRefreshPreparationIo, contract_error, document_error, provider_error},
        turn_custody::{MvRefreshTurnCustody, MvTurnFailure},
    },
};
use crate::{
    catalog_application::query_bindings::QueryTableBindingStore,
    mv::domain::{
        application::{MvApplicationError, MvApplicationErrorKind},
        iceberg_refresh::{
            IcebergMvCorePorts,
            async_preparation::private_aggregate_refresh::private_aggregate_definition_basis,
        },
    },
    query_execution::{
        completion_facts::{
            CompletionFactOwners, CoordinatorCompletionCustody, StatementFactScope,
            install_coordinator_fact_source,
        },
        kernels::QueryPreparationKernel,
        planning::{sql_compile_control_from_execution, statistics::QueryStatisticsContext},
    },
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::StatementBackendHealthFailure,
    preparation::{FrozenReadAccess, ReadAccessSink},
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_sql::{
    compiler::{
        ProviderReadFact, SqlCapturedCatalog, SqlCompilation, SqlCompileControl,
        SqlCompileProgress, SqlCompileProgressError, SqlCompiler, SqlFactBatch,
        SqlMvContentApplyTarget, SqlNeedBatch, SqlPlanningEnvironment, SqlSessionContext,
    },
    planning::{
        dml::DmlStatisticsSnapshot,
        mv::first_refresh::{
            SqlMvFirstRefreshArtifact, SqlMvPrivateAggregateWindowAnalyzeContext,
            analyze_private_aggregate_result_window, prepare_private_aggregate_result_window,
        },
    },
};
use novarocks_state_store::StateStoreExecutionRequests;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AggregatePrefixBasis {
    pub result_storage: ConnectorTableObjectId,
    pub result_snapshot: i64,
    pub publication_revision: DocumentRevision,
    pub publication_binding: DocumentIdentity,
    pub state_storage: ConnectorTableObjectId,
    pub window: AggregateStateWindow,
}

impl AggregatePrefixBasis {
    pub(crate) fn from_prepared(
        private: &PreparedPrivateAggregateRefresh,
        window: AggregateStateWindow,
    ) -> Result<Self, MvApplicationError> {
        if private.plan.effects.verify_before_state_write != Some(window) {
            return Err(contract_error(
                "Aggregate prefix is not the planned pre-write check",
            ));
        }
        Self::for_exact_window(private, window)
    }

    /// The final S apply is also the prefix check when this refresh plans no T write.
    pub(crate) fn for_state_continuation(
        private: &PreparedPrivateAggregateRefresh,
        window: AggregateStateWindow,
        intent: &MvRefreshPublicationIntent,
    ) -> Result<Option<Self>, MvApplicationError> {
        if private.plan.write != AggregateStateWrite::None {
            return Ok(None);
        }
        if private.plan.effects.publication
            != (AggregateResultPublication::ApplyChanges {
                from_state_snapshot: window.from,
            })
        {
            return Err(contract_error(
                "Aggregate continuation has a foreign state window",
            ));
        }
        let basis = Self::for_exact_window(private, window)?;
        if intent.target_object_id() != &basis.result_storage
            || intent.expected_target_snapshot_id() != Some(basis.result_snapshot)
        {
            return Err(contract_error(
                "Aggregate continuation has a foreign S publication intent",
            ));
        }
        Ok(Some(basis))
    }

    fn for_exact_window(
        private: &PreparedPrivateAggregateRefresh,
        window: AggregateStateWindow,
    ) -> Result<Self, MvApplicationError> {
        let plan = &private.plan;
        let facts = &plan.result.facts;
        let result_snapshot = plan
            .result_target
            .current_snapshot_id()
            .filter(|snapshot| facts.publication_snapshot() == Some(*snapshot))
            .ok_or_else(|| contract_error("Aggregate prefix requires its published S snapshot"))?;
        let source = facts.source_revision();
        let publication_revision = source.publication_revision.ok_or_else(|| {
            contract_error("Aggregate prefix requires the applicable result publication")
        })?;
        if facts.publication().and_then(|p| p.state_snapshot) != Some(window.from)
            || plan.baseline.head != Some(window.to)
        {
            return Err(contract_error(
                "Aggregate prefix differs from the planned publication and state snapshots",
            ));
        }
        Ok(Self {
            result_storage: source.target_object_id.clone(),
            result_snapshot,
            publication_revision,
            publication_binding: facts.versions().binding.identity(),
            state_storage: plan
                .state_observation()
                .map_err(provider_error)?
                .current
                .object_id
                .clone(),
            window,
        })
    }

    /// Repeat the named S observation before authorizing the state writer.
    /// The Provider separately fences T.main at its original head on commit.
    pub(crate) async fn recheck(
        &self,
        private: &PreparedPrivateAggregateRefresh,
        io: &MvRefreshPreparationIo,
        context: &ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        if Self::from_prepared(private, self.window)? != *self {
            return Err(contract_error(
                "Aggregate prefix has a foreign refresh plan",
            ));
        }
        let plan = &private.plan;
        let target = &plan.result_target;
        let planning = target.planning_pin();
        let identity = target.identity();
        let current = io
            .source_table_metadata(
                planning,
                context.clone(),
                &identity.namespace,
                &identity.table,
            )
            .await
            .map_err(provider_error)?;
        let observed = crate::mv::domain::lake_rebuild::current_for_observed_storage(
            planning,
            &current,
            target.require_public_view().map_err(provider_error)?,
            context.clone(),
        )
        .map_err(document_error)?;
        let (applicable, definition_markers) = private_aggregate_definition_basis(&observed);
        if observed.view.object_id != self.result_storage
            || observed.view.current_snapshot != Some(self.result_snapshot)
            || observed.publication_revision != Some(self.publication_revision)
            || observed.versions.binding.identity() != self.publication_binding
            || applicable.and_then(|publication| publication.state_snapshot)
                != Some(self.window.from)
            || definition_markers != plan.definition_markers_remove
            || observed
                .root_aggregate_state_binding()
                .map_err(document_error)?
                .as_ref()
                != Some(&plan.binding)
        {
            return Err(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "Aggregate prefix result snapshot, publication, or state table changed before dispatch",
            ));
        }
        Ok(())
    }
}

pub(crate) struct PreparedAggregatePrefixAssembly {
    pub(crate) description: FrozenExecutionDescription,
    pub(crate) template: PreparedDistributedAttemptTemplate,
    pub(crate) options: Arc<ResolvedQueryOptions>,
    pub(crate) basis: AggregatePrefixBasis,
}

/// Static plan preparation borrows the original access. Its owner moves the
/// exact access into the frozen template only after the preparation job exits.
pub(crate) struct AggregatePrefixPlanParts {
    encoded: PreparedStaticPlan,
    description: FrozenExecutionDescription,
    version: novarocks_physical_plan::PlanVersionId,
}

impl AggregatePrefixPlanParts {
    pub(crate) fn prepare(
        plan: novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
        access: &FinalPlanRuntimeAccess<FrozenProviderRead>,
        carrier: &CompiledPackageCarrier,
        control: &novarocks_sql::compiler::SqlCompileControl,
        capacity: &QueryResultCapacityBinding,
    ) -> Result<Self, MvApplicationError> {
        use novarocks_coordination_types::{ExecutionEffect, RecoveryMode};
        use novarocks_query::preparation::FinalPlanCompletionError as Completion;
        use novarocks_result_types::{FrozenRootOutput, InternalResultDomain};
        use novarocks_sql::compiler::SqlCompileError;
        let version = plan.plan().version();
        let candidate = CompletedPhysicalPlanCandidate::for_sql_program(plan, control)
            .and_then(|candidate| {
                candidate.freeze_root_output(FrozenRootOutput::InternalFacts(
                    InternalResultDomain::DeleteVerificationV1,
                ))
            })
            .map_err(|error| {
                let compile = match error {
                    Completion::Cancelled { .. } => SqlCompileError::Cancelled,
                    Completion::DeadlineExceeded => SqlCompileError::DeadlineExceeded,
                    Completion::ResourceExhausted => SqlCompileError::ResourceExhausted,
                    Completion::Source { source } => SqlCompileError::CompilationSource(source),
                    Completion::Analyze { error } => SqlCompileError::Analyze(error),
                    error => return contract_error(error.to_string()),
                };
                MvApplicationError::from_compile(compile)
            })?;
        let kind = QueryExecutionKind::Read;
        let output =
            OutputContract::from_completed_candidate(kind, &candidate).map_err(contract_error)?;
        let encoded = encode_completed_plan_borrowed(candidate, access, carrier, control, capacity)
            .and_then(|encoded| encoded.prepare_access(access))
            .map_err(crate::query_execution::mv_write::encode_compile_error)
            .map_err(MvApplicationError::from_compile)?;
        let scheduling = encoded.scheduling_facts(version).map_err(contract_error)?;
        let description = FrozenExecutionDescription::for_completed_plan(
            kind,
            encoded.candidate().clone(),
            scheduling
                .fragments
                .iter()
                .flat_map(|fragment| fragment.scans.iter().map(|scan| scan.scan))
                .collect(),
            output,
            ExecutionEffect::None,
            RecoveryMode::NoRecovery,
            Vec::new(),
            FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
            ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
        )
        .map_err(contract_error)?;
        Ok(Self {
            encoded,
            description,
            version,
        })
    }

    pub(crate) fn bind_access(
        self,
        access: FinalPlanRuntimeAccess<FrozenProviderRead>,
        basis: AggregatePrefixBasis,
    ) -> PreparedAggregatePrefixAssembly {
        PreparedAggregatePrefixAssembly {
            description: self.description,
            template: self
                .encoded
                .bind_access(access)
                .into_attempt_template(self.version),
            options: Arc::new(ResolvedQueryOptions::from_upstream(None)),
            basis,
        }
    }
}

pub(crate) struct AggregatePrefixPreparationInput {
    pub(crate) private: Arc<PreparedPrivateAggregateRefresh>,
    pub(crate) basis: AggregatePrefixBasis,
    pub(crate) ports: IcebergMvCorePorts,
    pub(crate) kernel: QueryPreparationKernel,
    pub(crate) execution: QueryExecutionContext,
    pub(crate) context: ConnectorRequestContext,
}

pub(crate) struct CapturedAggregatePrefix {
    bindings: Arc<QueryTableBindingStore>,
    artifact: SqlMvFirstRefreshArtifact,
    target: SqlMvContentApplyTarget,
    catalog: SqlCapturedCatalog,
    current_catalog: Option<String>,
    current_database: String,
}

pub(super) async fn capture(
    input: AggregatePrefixPreparationInput,
    io: &MvRefreshPreparationIo,
) -> Result<CapturedAggregatePrefix, MvApplicationError> {
    let plan = &input.private.plan;
    if AggregatePrefixBasis::from_prepared(&input.private, input.basis.window)? != input.basis {
        return Err(contract_error(
            "Aggregate prefix basis differs from its original refresh plan",
        ));
    }
    let layout = plan
        .candidate
        .aggregate_sql_layout
        .as_ref()
        .ok_or_else(|| contract_error("Aggregate prefix has no compiled state layout"))?;
    let state = plan
        .state_target
        .as_ref()
        .ok_or_else(|| contract_error("Aggregate prefix has no exact state table"))?
        .identity();
    let state = novarocks_catalog_types::naming::TableIdentity::new(
        state.instance_id.as_str(),
        &state.namespace,
        &state.table,
    );
    let artifact = prepare_private_aggregate_result_window(
        plan.candidate.canonical_query(),
        &state,
        input.basis.window.from,
        input.basis.window.to,
        layout,
    )
    .map_err(contract_error)?;
    let sources = capture_private_aggregate_state_input(
        io,
        &input.ports,
        plan,
        Some(input.basis.window.from),
        input.basis.window.to,
        &input.context,
    )
    .await
    .map_err(|error| error.0)?;
    let bindings = Arc::new(QueryTableBindingStore::try_new().map_err(contract_error)?);
    let target = bind_private_aggregate_content_target(
        &bindings,
        &plan.result_target,
        &plan.result,
        &plan.result_schema,
    )
    .map_err(contract_error)?;
    let resolution = &plan.result.facts.definition().query.resolution;
    let current_catalog = Some(resolution.default_catalog.clone());
    let current_database = resolution.default_namespace.clone();
    let captured = capture_catalog(
        MvCatalogCaptureInput {
            query: MvCatalogCaptureQuery::FirstSql(Box::new(artifact)),
            ports: input.ports,
            current_catalog: current_catalog.clone(),
            current_database: current_database.clone(),
            context: input.context,
            control: sql_compile_control_from_execution(&input.execution),
            bindings,
            overlays: freeze_captured_source_overlays(&sources).map_err(|error| error.0)?,
        },
        io,
    )
    .await?;
    let MvCatalogCaptureQuery::FirstSql(artifact) = captured.query else {
        return Err(contract_error(
            "Aggregate prefix capture returned a foreign query",
        ));
    };
    Ok(CapturedAggregatePrefix {
        bindings: captured.bindings,
        artifact: *artifact,
        target,
        catalog: captured.catalog,
        current_catalog,
        current_database,
    })
}

pub(crate) struct AggregatePrefixPlanInput {
    captured: CapturedAggregatePrefix,
    kernel: QueryPreparationKernel,
    execution: QueryExecutionContext,
    statistics: DmlStatisticsSnapshot,
    control: SqlCompileControl,
}

impl AggregatePrefixPlanInput {
    pub(crate) fn plan(self) -> Result<SqlCompilation, MvApplicationError> {
        let session = SqlSessionContext {
            current_catalog: self.captured.current_catalog,
            current_database: self.captured.current_database,
            optimizer_settings: self.execution.optimizer_settings().clone(),
            sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        };
        let analyzed = analyze_private_aggregate_result_window(
            self.captured.artifact,
            SqlMvPrivateAggregateWindowAnalyzeContext {
                current_catalog: session.current_catalog.clone(),
                current_database: session.current_database.clone(),
                optimizer_settings: session.optimizer_settings.clone(),
                environment: SqlPlanningEnvironment::Distributed,
                catalog: &self.captured.catalog,
                functions: self.kernel.function_catalog().as_ref(),
                sealed_functions: self.kernel.sealed_functions().clone(),
                constant_policy: self.kernel.constant_policy(),
                control: self.control.clone(),
            },
        )
        .and_then(|analyzed| {
            analyzed.for_mv_content_verification(&self.captured.target, &self.control)
        })
        .map_err(MvApplicationError::from_compile)?;
        let request = SqlCompiler::prepare_mv_content_verification(
            analyzed,
            session,
            self.statistics,
            crate::query_execution::physical_encoding::mint_plan_version(),
            crate::query_execution::contract::completed_plan_dop_domain(None)
                .map_err(contract_error)?,
            &self.control,
        )
        .map_err(MvApplicationError::from_compile)?;
        match SqlCompiler::start(request, &self.control).map_err(compile_error)? {
            SqlCompileProgress::Incomplete(compilation) if matches!(compilation.needs(), SqlNeedBatch::ProviderReads(needs) if !needs.is_empty()) => {
                Ok(compilation)
            }
            _ => Err(contract_error(
                "Aggregate prefix did not request its exact T and S provider reads",
            )),
        }
    }
}

pub(crate) struct AggregatePrefixFinishInput {
    compilation: Option<SqlCompilation>,
    facts: Option<Box<[ProviderReadFact]>>,
    pub(crate) access: Option<FinalPlanRuntimeAccess<FrozenProviderRead>>,
    pub(crate) basis: AggregatePrefixBasis,
    capacity: QueryResultCapacityBinding,
    carrier: CompiledPackageCarrier,
    control: SqlCompileControl,
}

impl AggregatePrefixFinishInput {
    pub(crate) fn finish(&mut self) -> Result<AggregatePrefixPlanParts, MvApplicationError> {
        let plan = SqlCompiler::finish(
            self.compilation
                .take()
                .expect("original prefix compilation"),
            SqlFactBatch::ProviderReads(self.facts.take().expect("original prefix read facts")),
            &self.control,
        )
        .and_then(SqlCompileProgress::into_complete)
        .map_err(compile_error)?
        .into_plan();
        AggregatePrefixPlanParts::prepare(
            plan,
            self.access.as_ref().expect("original prefix read access"),
            &self.carrier,
            &self.control,
            &self.capacity,
        )
    }
}

fn compile_error(error: SqlCompileProgressError) -> MvApplicationError {
    match error {
        SqlCompileProgressError::Compile(error) => MvApplicationError::from_compile(error),
        SqlCompileProgressError::Protocol(error) => contract_error(error.to_string()),
    }
}

/// Preparation and all borrowed completion capabilities stay in the same
/// original MV Step. The shared I/O owner can run the state write afterward.
pub struct AggregatePrefixPreparation {
    turn: MvRefreshTurnCustody,
    provider: Arc<CoordinatorCompletionCustody>,
    owners: CompletionFactOwners,
    execution: QueryExecutionContext,
    context: ConnectorRequestContext,
    kernel: QueryPreparationKernel,
    capacity: QueryResultCapacityBinding,
    requests: Arc<dyn StateStoreExecutionRequests>,
    basis: AggregatePrefixBasis,
    sink: Option<ReadAccessSink<FrozenProviderRead>>,
    returned: Vec<FrozenReadAccess<FrozenProviderRead>>,
    assembly: Option<PreparedAggregatePrefixAssembly>,
}

impl AggregatePrefixPreparation {
    pub(crate) fn new(
        input: AggregatePrefixPreparationInput,
        io: Arc<MvRefreshPreparationIo>,
        mut turn: MvRefreshTurnCustody,
        owners: CompletionFactOwners,
        capacity: QueryResultCapacityBinding,
        requests: Arc<dyn StateStoreExecutionRequests>,
    ) -> Self {
        let basis = input.basis.clone();
        let execution = input.execution.clone();
        let context = input.context.clone();
        let kernel = input.kernel.clone();
        assert!(
            turn.install_preparation(MvRefreshPreparationOriginal::for_aggregate_prefix(
                input, io
            ))
            .is_ok(),
            "original MV prefix receives one empty preparation turn"
        );
        Self {
            turn,
            provider: CoordinatorCompletionCustody::new(),
            owners,
            execution,
            context,
            kernel,
            capacity,
            requests,
            basis,
            sink: None,
            returned: Vec::new(),
            assembly: None,
        }
    }

    pub(crate) async fn prepare(&mut self) -> Result<(), MvWritePreparationFailure> {
        use MvWritePreparationFailure as F;
        self.drive().await?;
        let mut captured = None;
        assert!(
            self.turn
                .preparation_original()
                .take_result_in(&mut captured)
        );
        let MvRefreshPreparationOutput::AggregatePrefix(captured) = captured
            .expect("original prefix reader result")
            .map_err(F::Domain)?
        else {
            return Err(F::Domain(contract_error(
                "Aggregate prefix capture did not complete",
            )));
        };
        self.retire_turn()?;
        let bindings = captured.bindings.clone();
        let statistics =
            QueryStatisticsContext::from_statistics_resolver_with_bindings_async_typed(
                &self.kernel,
                bindings.clone(),
                &self.context,
            )
            .await
            .map_err(F::Statistics)?
            .snapshot()
            .clone()
            .with_mv_scan_volumes(
                prepared_delta_volumes(&bindings)
                    .map_err(|error| F::Domain(contract_error(error)))?,
            )
            .map_err(|error| F::Domain(contract_error(error)))?;
        let control = sql_compile_control_from_execution(&self.execution);
        self.install_phase(MvWriteActivationRequest::PrefixPlan(Some(Box::new(
            AggregatePrefixPlanInput {
                captured: *captured,
                kernel: self.kernel.clone(),
                execution: self.execution.clone(),
                statistics,
                control: control.clone(),
            },
        ))));
        self.drive().await?;
        let mut optimized = None;
        self.turn
            .activation_original()
            .take_output_in(&mut optimized)
            .map_err(|error| F::Domain(contract_error(error)))?;
        let MvWriteActivationOutput::PrefixReads(compilation) = optimized
            .expect("original prefix optimizer result")
            .map_err(F::Domain)?
        else {
            return Err(F::Domain(contract_error(
                "Aggregate prefix optimizer returned a foreign continuation",
            )));
        };
        self.retire_turn()?;
        let scope = StatementFactScope::governed_read_io_in(
            bindings,
            self.context.clone(),
            None,
            self.capacity.scope(),
            self.capacity.clone(),
            Some(self.requests.clone()),
        )
        .map_err(|error| F::Turn(MvTurnFailure::Admission(error)))?;
        install_coordinator_fact_source(
            &self.provider,
            self.owners.clone(),
            scope,
            crate::query_execution::compiler::typed_connector_session()
                .map_err(|error| F::Domain(contract_error(error)))?,
            self.execution.session_property_inputs().clone(),
        )
        .map_err(|error| F::Domain(contract_error(error)))?;
        self.sink = Some(ReadAccessSink::new());
        let SqlNeedBatch::ProviderReads(needs) = compilation.needs() else {
            return Err(F::Domain(contract_error(
                "Aggregate prefix lost its read needs",
            )));
        };
        let facts = self
            .provider
            .resolve_provider_reads_typed(needs, self.sink.as_ref().unwrap())
            .await
            .map_err(F::Provider)?;
        self.provider.close().await.map_err(F::Health)?;
        let access = match self.sink.take().unwrap().try_into_access() {
            Ok(access) => access,
            Err((error, returned)) => {
                self.returned = returned;
                return Err(F::Domain(contract_error(error.to_string())));
            }
        };
        self.install_phase(MvWriteActivationRequest::PrefixFinish(Box::new(
            AggregatePrefixFinishInput {
                compilation: Some(*compilation),
                facts: Some(facts.into_boxed_slice()),
                access: Some(access),
                basis: self.basis.clone(),
                capacity: self.capacity.clone(),
                carrier: self.kernel.static_plan_carrier().clone(),
                control,
            },
        )));
        self.drive().await?;
        let mut failure = None;
        if self
            .turn
            .activation_original()
            .take_failure_in(&mut failure)
            .map_err(|error| F::Domain(contract_error(error)))?
        {
            return Err(F::Domain(failure.expect("original prefix encode failure")));
        }
        self.turn
            .activation_original()
            .take_prefix_assembly_in(&mut self.assembly)
            .map_err(|error| F::Domain(contract_error(error)))?;
        self.retire_turn()
    }

    pub(crate) fn take_assembly_in(
        &mut self,
        destination: &mut Option<PreparedAggregatePrefixAssembly>,
    ) -> Result<(), &'static str> {
        if destination.is_some() || self.assembly.is_none() {
            return Err("MV aggregate prefix has no closed transferable assembly");
        }
        *destination = self.assembly.take();
        Ok(())
    }

    pub(crate) async fn close(&mut self) -> Result<(), StatementBackendHealthFailure> {
        std::future::poll_fn(|cx| self.turn.poll_closed(cx)).await?;
        self.provider.close().await?;
        if let Some(sink) = self.sink.take() {
            self.returned.extend(sink.into_taken());
        }
        Ok(())
    }

    async fn drive(&mut self) -> Result<(), MvWritePreparationFailure> {
        std::future::poll_fn(|cx| self.turn.poll_ready(cx))
            .await
            .map_err(MvWritePreparationFailure::Turn)
    }

    fn retire_turn(&mut self) -> Result<(), MvWritePreparationFailure> {
        self.turn
            .retire_transferred()
            .map_err(|error| MvWritePreparationFailure::Domain(contract_error(error)))
    }

    fn install_phase(&mut self, request: MvWriteActivationRequest) {
        assert!(
            self.turn
                .install_activation(MvWriteActivationOriginal::new(request))
                .is_ok(),
            "preceding original prefix phase transferred before its successor"
        );
    }
}
