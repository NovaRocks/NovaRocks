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

//! The original refresh algorithm, suspended only at named I/O leaves.

use super::async_facts::{PreparationError, require_source_snapshot, validate_source_snapshot};
use super::async_original::{MvCatalogCaptureInput, MvCatalogCaptureQuery};
use super::io_gate::MvRefreshPreparationIo;
use super::*;
use crate::bindings::QueryTableBindingStore;
use crate::domain::application::{MvApplicationError, MvRepartitionFields};
use crate::domain::iceberg_refresh::async_preparation::PlannedNonaggregateCandidate;
use crate::domain::refresh::planning::RefreshBaseRelationOccurrence;
use crate::domain::refresh::strategy::{
    RefreshStrategy, RefreshStrategyDecision, RefreshStrategyFacts,
};
use crate::domain::refresh::target_binding::MvTargetBinding;
use crate::domain::rewrite::context::IcebergMvRewriteContext;
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    ConnectorChangeWindowPartitionImpact, ConnectorRequestContext,
};
use novarocks_sql::column_value_type::ColumnValueType;

pub(crate) struct MvRefreshPreparationInput {
    pub(crate) query_memory_budget_bytes: u64,
    pub(crate) optimizer_settings: novarocks_sql::compiler::SessionOptimizerSettings,
    pub(crate) source: IcebergMvCorePorts,
    pub(crate) session_properties:
        Option<Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>>,
    pub(crate) current_catalog: Option<String>,
    pub(crate) current_database: String,
    pub(crate) statement: MvRefreshRequest,
    pub(crate) connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) repartition_fields: Option<MvRepartitionFields>,

    pub(crate) request: MvRefreshPreparationRequest,
}

/// These are the exact final preparation observations, not a new Current proof.
/// The activation and publication owners retain their own fresh validation.
pub(crate) struct MvRefreshPrepared {
    pub(crate) prepared: PreparedMvRefresh,
    pub(crate) target_binding: Option<MvTargetBinding>,
    pub(crate) state_binding: Option<(MvTargetBinding, ConnectorTableObjectId)>,
    pub(crate) rewrite: Option<Arc<IcebergMvRewriteContext>>,
    pub(crate) strategy: Option<RefreshStrategyDecision>,
}
#[derive(Default)]
struct CapturedPreparation {
    target: Option<MvTargetBinding>,
    state: Option<(MvTargetBinding, ConnectorTableObjectId)>,
    rewrite: Option<Arc<IcebergMvRewriteContext>>,
    strategy: Option<RefreshStrategyDecision>,
}

pub(crate) async fn prepare_refresh(
    input: Arc<MvRefreshPreparationInput>,
    io: &MvRefreshPreparationIo,
) -> Result<MvRefreshPrepared, MvApplicationError> {
    prepare_refresh_inner(&input, io)
        .await
        .map_err(|error| error.0)
}
async fn prepare_refresh_inner(
    input: &MvRefreshPreparationInput,
    io: &MvRefreshPreparationIo,
) -> Result<MvRefreshPrepared, PreparationError> {
    let source = &input.source;
    let current_catalog = input.current_catalog.as_deref();
    let current_database = input.current_database.as_str();
    let statement = &input.statement;
    let connector_context = &input.connector_context;
    let repartition_fields = input.repartition_fields.as_ref();
    let request = input.request.clone();
    let mut captured = CapturedPreparation::default();

    request.validate().map_err(PreparationError::user)?;
    if request.statement != statement.sql_refresh_statement() {
        return Err(PreparationError::user(
            "MV refresh preparation statement does not match the admitted SQL request",
        ));
    }
    let mut refresh = crate::domain::iceberg_refresh::async_preparation::plan_iceberg_mv_refresh_with_connector_context(
            io,
            source,
            current_catalog,
            current_database,
            statement,
            request.target.clone(),
            repartition_fields.is_some(),
            input.session_properties.as_deref(),
            connector_context,
        ).await?;
    let mut plan = refresh.plan;
    captured.target = Some(refresh.storage_target.clone());
    let retained_repartition_target = if repartition_fields.is_some() {
        Some(retain_exact_repartition_target(
            source,
            refresh.storage_target.clone(),
            connector_context,
        )?)
    } else {
        None
    };
    let repartition_transition = match repartition_fields {
        Some(fields) => {
            plan.contract.decision = ExecutableRefreshDecision::FirstRefresh;
            let (projection, current) = if let Some(private) = &refresh.aggregate_state {
                (&private.result, &private.candidate.observed.document)
            } else {
                let (installed, candidate) = refresh
                    .nonaggregate_definition
                    .as_ref()
                    .zip(refresh.nonaggregate_candidate.as_ref())
                    .ok_or_else(|| {
                        super::io_gate::contract_error("MV repartition lost its refresh binding")
                    })?;
                (installed, &candidate.current.observed.document)
            };
            Some(prepare_managed_repartition_transition(
                io,
                source,
                fields,
                &plan.contract,
                projection,
                current,
                request.attempt.write_operation_id(),
                retained_repartition_target.as_ref().ok_or_else(|| {
                    "MV repartition preparation lost its retained target binding".to_string()
                })?,
                connector_context,
            )?)
        }
        None => None,
    };
    let catalog = plan
        .contract
        .target
        .catalog
        .as_deref()
        .ok_or_else(|| "Iceberg MV refresh target has no connector catalog".to_string())?;
    let catalog_name =
        CatalogName::parse(catalog).map_err(|error| PreparationError::user(error.to_string()))?;
    let observed_binding = match retained_repartition_target.as_ref() {
        Some(retained) => execution_binding_key_for_target(retained.binding.planning_pin()),
        None => source
            .connector_control()
            .observe_current_binding(&catalog_name)
            .map_err(PreparationError::from)?,
    };
    if input.session_properties.is_some() && observed_binding != refresh.target_binding {
        return Err(PreparationError(MvApplicationError::new(
            crate::domain::application::MvApplicationErrorKind::BindingInvalidated,
            "MV refresh target binding changed after session settings were resolved",
        )));
    }
    let private_aggregate = refresh.aggregate_state.is_some();
    let mut base_table_object_ids = BTreeMap::new();
    for base in &plan.contract.base_refs {
        // Unchanged results, progress-only publications and private
        // continuations can finish without a source scan. All of them already
        // captured the original source identity.
        let object = if private_aggregate
            || matches!(
                plan.contract.decision,
                ExecutableRefreshDecision::NoChange | ExecutableRefreshDecision::MetadataOnly
            ) {
            io.captured_sources()
                .occurrence(base.occurrence_id.get())?
                .object
                .clone()
        } else {
            let observed = io
                .schema(source, base.occurrence_id.get(), connector_context)
                .await?;
            observed.table_object_id().clone()
        };
        base_table_object_ids.insert(base.occurrence_id, object);
    }
    let expected_target_snapshot_id = match &plan.contract.state_baseline {
        RefreshStateBaseline::SnapshotBacked {
            target_snapshot_id, ..
        } => *target_snapshot_id,
    };
    let target_table_uuid = match &plan.contract.state_baseline {
        RefreshStateBaseline::SnapshotBacked {
            target_table_uuid, ..
        } => target_table_uuid.clone(),
    };
    let full_overwrite = refresh.full_overwrite;
    let mut work = if let Some(mut private) = refresh.aggregate_state.take() {
        use crate::aggregate_refresh::{AggregateResultPublication, AggregateStateWrite};

        if let Some(retained) = retained_repartition_target.as_ref() {
            if retained.schema_validation.exact_schema() != &private.result_schema
                || retained.binding.observation() != private.result_target.observation()
                || execution_binding_key_for_target(private.result_target.planning_pin())
                    != observed_binding
            {
                return Err(PreparationError(MvApplicationError::new(
                    crate::domain::application::MvApplicationErrorKind::BindingInvalidated,
                    "Aggregate MV result changed during repartition preparation",
                )));
            }
            if private.write != AggregateStateWrite::Complete
                || private.publication != AggregateResultPublication::Replace
            {
                return Err(PreparationError(super::io_gate::contract_error(
                    "Aggregate MV repartition requires a complete result replacement",
                )));
            }
            private.result_target = retained.binding.clone();
        }

        let (delta_bytes, complete_bytes) = private.scan_costs.unwrap_or_default();
        tracing::info!(catalog = %catalog, namespace = %plan.contract.target.database,
            table = %plan.contract.target.name, publication_id = %request.attempt.publication_id,
            strategy = %private.strategy_label(), result_snapshot = ?expected_target_snapshot_id,
            state_snapshot = ?private.baseline.head, ?delta_bytes, ?complete_bytes,
            partition_bytes = ?private.partition_scan_bytes,
            "{}", novarocks_observation_markers::MV_AGGREGATE_REFRESH_PLANNED,
        );

        captured.state = private.state_target.as_ref().map(|target| {
            (
                target.clone(),
                private.observation.current.object_id.clone(),
            )
        });
        match private.publication {
            AggregateResultPublication::NoChange => PreparedMvRefreshWork::NoChange,
            AggregateResultPublication::AdvanceProgress { state_snapshot } => {
                let (write, admitted) = prepare_aggregate_metadata_publication(
                    io,
                    &private,
                    &plan.contract,
                    &request.attempt,
                    &observed_binding,
                    &base_table_object_ids,
                    state_snapshot,
                    connector_context,
                )
                .await?;
                captured.target = Some(private.result_target.clone());
                PreparedMvRefreshWork::MetadataOnly { write, admitted }
            }
            AggregateResultPublication::ApplyChanges { .. }
            | AggregateResultPublication::Replace => {
                captured.target = Some(private.result_target.clone());
                PreparedMvRefreshWork::PrivateAggregate(Box::new(
                    crate::execution::aggregate_state_write::PreparedPrivateAggregateRefresh {
                        plan: private,
                        result_contract: plan.contract.clone(),
                        source_objects: base_table_object_ids.clone(),
                        result_binding: observed_binding.clone(),
                        repartition: repartition_transition,
                    },
                ))
            }
        }
    } else {
        let projection = refresh.nonaggregate_definition.as_ref().ok_or_else(|| {
            super::io_gate::contract_error("MV refresh lost its installed definition")
        })?;
        let candidate = || {
            refresh.nonaggregate_candidate.as_ref().ok_or_else(|| {
                super::io_gate::contract_error("MV refresh lost its current binding")
            })
        };
        match plan.contract.decision {
            ExecutableRefreshDecision::NoChange => PreparedMvRefreshWork::NoChange,
            ExecutableRefreshDecision::MetadataOnly => {
                let (write, admitted) = prepare_metadata_only_publication(
                    io,
                    &mut captured,
                    source,
                    &plan.contract,
                    projection,
                    candidate()?,
                    &request.attempt,
                    &observed_binding,
                    connector_context,
                    &base_table_object_ids,
                )
                .await?;
                PreparedMvRefreshWork::MetadataOnly { write, admitted }
            }
            ExecutableRefreshDecision::FirstRefresh => {
                let (write, admitted) = prepare_coordinator_first_refresh_write(
                    io,
                    &mut captured,
                    source,
                    current_catalog,
                    current_database,
                    FirstRefreshTargetFacts {
                        contract: &plan.contract,
                        projection,
                        canonical_query: &refresh.canonical_query,
                        base_table_object_ids: &base_table_object_ids,
                        repartition_transition: repartition_transition.as_ref(),
                        retained_repartition_target: retained_repartition_target.as_ref(),
                        candidate: candidate()?,
                    },
                    &request.attempt,
                    observed_binding.clone(),
                    connector_context.clone(),
                )
                .await?;
                PreparedMvRefreshWork::DataProducing {
                    write: PreparedMvRefreshWrite::first_refresh(
                        if full_overwrite {
                            write.into_full_overwrite()
                        } else {
                            write
                        },
                        io.captured_sources(),
                    ),
                    admitted,
                }
            }
            ExecutableRefreshDecision::Incremental => match prepare_coordinator_incremental_write(
                io,
                &mut captured,
                input,
                &plan.contract,
                projection,
                candidate()?,
                &refresh.canonical_query,
                &request.attempt,
                refresh.can_incrementally_refresh,
                observed_binding.clone(),
            )
            .await?
            {
                PreparedIncrementalRefreshWork::ChangeStream(incremental, admitted) => {
                    PreparedMvRefreshWork::DataProducing {
                        write: PreparedMvRefreshWrite::incremental(
                            incremental,
                            io.captured_sources(),
                        ),
                        admitted,
                    }
                }
                PreparedIncrementalRefreshWork::FullRebuild(rebuild, admitted) => {
                    PreparedMvRefreshWork::DataProducing {
                        write: PreparedMvRefreshWrite::first_refresh(
                            rebuild,
                            io.captured_sources(),
                        ),
                        admitted,
                    }
                }
                PreparedIncrementalRefreshWork::PartitionReplace {
                    write,
                    admitted,
                    overlays,
                } => PreparedMvRefreshWork::DataProducing {
                    write: PreparedMvRefreshWrite::first_refresh(write, io.captured_sources())
                        .with_partition_replacement_overlays(overlays),
                    admitted,
                },
                PreparedIncrementalRefreshWork::MetadataOnly => {
                    let (write, admitted) = prepare_metadata_only_publication(
                        io,
                        &mut captured,
                        source,
                        &plan.contract,
                        projection,
                        candidate()?,
                        &request.attempt,
                        &observed_binding,
                        connector_context,
                        &base_table_object_ids,
                    )
                    .await?;
                    PreparedMvRefreshWork::MetadataOnly { write, admitted }
                }
            },
        }
    };
    if !private_aggregate
        && let PreparedMvRefreshWork::DataProducing { write, admitted } = &mut work
        && let Some(policies) = io.captured_sources().policies()
    {
        let append =
            write.publication_intent().technique() == MvRefreshPublicationTechnique::Incremental;
        let mut dependencies = policies.sources.clone();
        let mut freshness = policies.freshness;
        if append
            && let Some(previous) = refresh
                .nonaggregate_definition
                .as_ref()
                .and_then(|projection| projection.publication())
        {
            freshness |= previous.policy_freshness;
            dependencies.extend(previous.policy_sources.iter().cloned());
            dependencies.sort_unstable();
            dependencies.dedup();
        }
        admitted.bind_policy_inputs(policies.applied || append, dependencies, freshness)?;
    }
    if !private_aggregate
        && let PreparedMvRefreshWork::DataProducing { admitted, .. }
        | PreparedMvRefreshWork::MetadataOnly { admitted, .. } = &mut work
    {
        admitted.bind_refresh_record_inputs(refresh.refresh_start_ms)?;
    }
    Ok(MvRefreshPrepared {
        prepared: PreparedMvRefresh {
            attempt: request.attempt,
            observed_binding,
            finalize: MvRefreshFinalizeFacts {
                identity: plan.contract.identity,
                target: plan.contract.target,
                base_snapshots: plan.contract.snapshot_pins,
                base_table_object_ids,
                expected_target_snapshot_id,
                target_table_uuid,
            },
            work,
        },
        target_binding: captured.target,
        state_binding: captured.state,
        rewrite: captured.rewrite,
        strategy: captured.strategy,
    })
}

pub(crate) async fn frozen_refresh_aggregate_analysis(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    projection: &MvKeyedDocumentProjection,
    query: &novarocks_sql_parser::ast::Query,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<
    Option<(
        novarocks_sql::planning::mv::SqlMvAggregateCalls,
        novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregatePhysicalLayout,
    )>,
    PreparationError,
> {
    if projection.interpretation().aggregates.is_empty() {
        return Ok(None);
    }
    let resolution = &projection.definition().query.resolution;
    let representative = if projection.interpretation().branches.is_empty() {
        query.clone()
    } else {
        crate::domain::rewrite::context::first_union_branch_query(query)?
    };
    let calls = extract_aggregate_sql_calls(source.function_catalog().as_ref(), &representative)?;
    let layout = build_aggregate_layout_for_refresh_query(
        io,
        source,
        Some(resolution.default_catalog.as_str()),
        &resolution.default_namespace,
        &representative,
        connector_context,
    )
    .await?;
    Ok(Some((calls, layout)))
}

async fn build_aggregate_layout_for_refresh_query(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    current_catalog: Option<&str>,
    current_database: &str,
    visible_query: &novarocks_sql_parser::ast::Query,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<
    novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregatePhysicalLayout,
    PreparationError,
> {
    let visible_analysis = analyze_visible_refresh_query(
        io,
        ports,
        current_catalog,
        current_database,
        visible_query,
        connector_context,
    )
    .await?;
    let facts = visible_analysis.refresh_input.aggregate_layout_facts(
        ports.function_catalog().as_ref(),
        visible_query,
        SqlMvAggregateLayoutScope::WholeQuery,
    )?;
    novarocks_sql::planning::mv_aggregate_layout::build_sql_mv_aggregate_physical_layout(&facts)
        .map_err(PreparationError::from)
}

pub(crate) async fn analyze_visible_refresh_query(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    current_catalog: Option<&str>,
    current_database: &str,
    visible_query: &novarocks_sql_parser::ast::Query,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<crate::domain::analysis::MvAnalysis, PreparationError> {
    let (analysis, _) = capture_visible_refresh_analysis(
        io,
        ports,
        current_catalog,
        current_database,
        visible_query,
        None,
        None,
        connector_context,
    )
    .await?;
    Ok(analysis)
}

// Design: ADR-0369 (docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)
// Design: ADR-0407 (docs/adr/ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md)
/// Start each analysis as the caller. Layout reanalysis follows the initial
/// target check and does not need to load the public view again.
pub(crate) async fn capture_visible_refresh_analysis(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    current_catalog: Option<&str>,
    current_database: &str,
    visible_query: &novarocks_sql_parser::ast::Query,
    saved_binding: Option<&crate::persistence::codec::BindingDocument>,
    public: Option<&novarocks_connector_types::ConnectorCurrentView>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<
    (
        crate::domain::analysis::MvAnalysis,
        Arc<QueryTableBindingStore>,
    ),
    PreparationError,
> {
    if let Some(public) = public {
        super::definition_access::require_target_owner(public)?;
    }
    let caller = novarocks_query::preparation::access_checks::caller_access(
        connector_context,
        ports.connector_control_host().access_control(),
    )?
    .subject;
    use super::async_original::CapturePurpose;
    let purpose = if public.is_some() {
        CapturePurpose::Refresh
    } else {
        CapturePurpose::Generated
    };
    let mut captured_catalog = super::async_original::capture_catalog_with_source_history(
        MvCatalogCaptureInput {
            query: MvCatalogCaptureQuery::Query(Box::new(visible_query.clone())),
            ports: ports.clone(),
            current_catalog: current_catalog.map(str::to_owned),
            current_database: current_database.to_owned(),
            context: connector_context.clone(),
            control:
                novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
                    connector_context,
                ),
            bindings: Arc::new(QueryTableBindingStore::try_new()?),
            overlays: super::super::query_local_bindings::freeze_captured_source_overlays(
                &io.captured_sources(),
            )?,
        },
        io,
        purpose,
    )
    .await?;
    let mut analysis = crate::domain::analysis_adapter::analyze_mv_select_with_connector(
        current_catalog,
        captured_catalog
            .declaration
            .as_ref()
            .unwrap_or(&captured_catalog.catalog)
            .provider(),
        current_database,
        visible_query,
        novarocks_sql::compiler::CheckSubject::Explicit(caller.clone()),
        ports.function_catalog().as_ref(),
        ports.sealed_functions().clone(),
        ports.constant_policy(),
        novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
            connector_context,
        ),
    )
    .map_err(PreparationError::from)?;
    // Layout reanalysis reads the captured definition, including its
    // original policy identities. Only a new definition round selects rules.
    if public.is_none() {
        io.captured_sources()
            .inherit_policies(&mut captured_catalog.catalog)?;
    }
    let applied = captured_catalog.catalog.policy_applied();
    let previous = saved_binding
        .and_then(|binding| binding.view.as_ref())
        .is_some_and(|view| view.policy_applied);
    let mut policies = None;
    let mut execution = captured_catalog.catalog.clone();
    let mut eligible = 0;
    let nested = analysis
        .refresh_input
        .view_dependencies()
        .iter()
        .any(|view| view.materialized);
    if applied || previous || nested {
        let policy = super::definition_access::policy_analysis(
            ports,
            &captured_catalog.catalog,
            current_database,
            visible_query,
            caller,
            connector_context,
        )?;
        let authorization = super::definition_access::definition_data_checks(
            io,
            ports,
            &captured_catalog,
            &analysis
                .refresh_input
                .create_persistence_facts()
                .map_err(novarocks_sql::compiler::SqlCompileError::from)?,
            &policy,
            connector_context,
        )
        .await?;
        analysis.access = authorization.checks;
        analysis.references = policy.references.clone();
        eligible = authorization.storage.len();
        for read in &authorization.storage {
            execution.use_mv_storage(read.public_identity(), &read.subject, &read.public_table);
        }
        if let Some(public) = public
            && (applied || previous)
        {
            let (sources, freshness) = crate::domain::persistence::source_bindings::policy_sources(
                public.identity.catalog_name.as_str(),
                &policy,
                &authorization.policy_storage,
                &captured_catalog.bindings,
            )?;
            policies = Some(super::captured_sources::RefreshPolicies {
                catalog: execution.clone(),
                bindings: (!policy.bindings.is_empty() || !authorization.policy_storage.is_empty())
                    .then(|| captured_catalog.bindings.clone()),
                sources,
                freshness,
                simple_scan: policy.simple_scan,
                physical_columns: !policy.physical_columns.is_empty(),
                applied,
            });
        }
    }
    if public.is_some() {
        io.captured_sources().retain_definition(
            execution,
            captured_catalog.bindings.clone(),
            eligible,
        );
        io.captured_sources().replace_policies(policies);
    }
    // Stored SQL positions do not refer to the submitted refresh statement.
    for record in &mut analysis.access {
        record.span = novarocks_sql_parser::SYNTHETIC;
    }
    io.check_definition_access(ports, &analysis.access, connector_context)
        .await?;
    io.publish_references(std::mem::take(&mut analysis.references));
    analysis.refresh_input.validate_persistent_views()?;
    Ok((analysis, captured_catalog.bindings))
}

fn retain_exact_repartition_target(
    source: &IcebergMvCorePorts,
    binding: MvTargetBinding,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RetainedRepartitionTarget, PreparationError> {
    let schema_validation = crate::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        binding.planning_pin(),
        binding.metadata(),
        connector_context.clone(),
    )
    .map_err(PreparationError::from)?;
    Ok(RetainedRepartitionTarget {
        binding,
        schema_validation,
    })
}

fn is_top_level_union_all(body: &novarocks_sql_parser::ast::SetExpr) -> bool {
    use novarocks_sql_parser::ast::{SetExpr, SetOperator};
    match body {
        SetExpr::SetOperation(operation) => {
            operation.operator == SetOperator::Union && !operation.distinct
        }
        SetExpr::Query(query) => is_top_level_union_all(query.query.body.as_ref()),
        _ => false,
    }
}

/// Reuse the authorized definition analysis; repartition must not resolve a
/// second set of source tables, identities or groups for the same statement.
pub(crate) fn validate_repartition_analysis(
    analysis: &crate::domain::analysis::MvAnalysis,
    context: &ConnectorRequestContext,
) -> Result<(), PreparationError> {
    let control =
        novarocks_query::preparation::planning::sql_compile_control_from_connector_request(context);
    if derive_fragment_property(analysis, &control)?
        .is_composed_aggregate_schema_contract_fallback()
    {
        return Err("partitioned composed aggregate Iceberg MV is not supported".into());
    }
    Ok(())
}

fn prepare_managed_repartition_transition(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    fields: &MvRepartitionFields,
    contract: &RefreshPlanContract,
    projection: &MvKeyedDocumentProjection,
    current_binding: &crate::persistence::codec::BindingDocument,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
    retained_target: &RetainedRepartitionTarget,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<PreparedManagedRepartitionTransition, PreparationError> {
    let target = IcebergMvTarget {
        catalog: contract
            .target
            .catalog
            .clone()
            .ok_or_else(|| "MV repartition target has no connector catalog".to_string())?,
        namespace: contract.target.database.clone(),
        table: contract.target.name.clone(),
    };
    validate_retained_target_identity(&target, &retained_target.binding)?;
    if fields.owner != execution_binding_key_for_target(retained_target.binding.planning_pin()) {
        return Err(MvApplicationError::new(
            crate::domain::application::MvApplicationErrorKind::BindingInvalidated,
            "MV partition property scope belongs to a different connector generation",
        )
        .into());
    }
    let interpretation = projection.interpretation();
    let query = canonical_mv_select_query(projection)?;
    let legacy_branch_aggregate =
        !interpretation.branches.is_empty() && !interpretation.aggregates.is_empty();
    let private_branch_aggregate =
        current_binding.aggregate_state.is_some() && is_top_level_union_all(query.body.as_ref());
    if legacy_branch_aggregate || private_branch_aggregate {
        return Err(
            "UnsupportedRepartitionShape: ALTER MATERIALIZED VIEW ... REPARTITION does not support branch UNION ALL aggregates"
                .to_string().into(),
        );
    }
    let bindings = validate_projection_target(projection, &retained_target.schema_validation)?;
    select_repartition_shape(&RefreshCapabilities::from_canonical_facts(
        interpretation,
        &bindings,
        current_binding.occurrences.len(),
        definition_has_join(&query),
    )?)?;
    io.validate_definition_occurrences(
        source,
        current_binding,
        &contract_base_tables(contract),
        connector_context,
    )?;

    // Both the prior specification and the physical field IDs come from the
    // one retained target observation. Canonical L keeps connector-opaque
    // partition identities and typed transforms; none are decoded here.
    let prior_partition = retained_target.binding.partition();
    let prior_fields = prior_partition
        .fields
        .iter()
        .enumerate()
        .map(|(position, field)| {
            novarocks_connector_api::connector::ConnectorManagedPartitionField::try_new(
                field.source_target_field_id,
                u32::try_from(position)
                    .map_err(|_| "MV repartition prior field count exceeds u32".to_string())?,
                managed_partition_transform(&field.transform),
            )
            .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let expected_prior =
        novarocks_connector_api::connector::ConnectorManagedPartitionSpecObservation::try_from_fields(
            prior_partition.target_spec_id,
            &prior_fields,
        )
        .map_err(|error| error.to_string())?;
    let target_field_id_by_name = retained_target_field_id_by_name(retained_target)?;
    let MvRepartitionFields {
        properties,
        partitioning_index,
        ..
    } = fields;
    use novarocks_connector_types::{DdlPropertyChange, DdlPropertyValue};
    let (_, change) = properties.get(*partitioning_index).ok_or_else(|| {
        PreparationError::user("MV repartition lost its evaluated partition property")
    })?;
    let value = match change {
        DdlPropertyChange::Set(value) | DdlPropertyChange::Reset(value) => value,
    };
    let DdlPropertyValue::ArrayVarchar(fields) = value else {
        return Err(PreparationError::user(
            "MV repartition requires array(varchar)",
        ));
    };
    let mut visible_sources = std::collections::HashSet::new();
    for column in &current_binding.outputs {
        novarocks_connector_api::connector::ConnectorOperationControl::check_active(
            connector_context,
        )?;
        visible_sources.insert(novarocks_catalog_types::naming::normalize_identifier(
            &column.name,
        )?);
    }
    let write_lease = retained_target
        .binding
        .planning_pin()
        .derive_write_lease()
        .map_err(PreparationError::from)?;
    let replacement_fields = bind_property_repartition_fields(
        fields,
        &visible_sources,
        &target_field_id_by_name,
        connector_context,
        |field, index| {
            write_lease.parse_managed_partitioning_element(
                retained_target.binding.handle(),
                field,
                index,
                connector_context,
            )
        },
    )?;
    let replacement =
        novarocks_connector_api::connector::ConnectorManagedPartitionSpecReplacement::try_new(
            operation_id,
            expected_prior,
            replacement_fields,
        )
        .map_err(|error| error.to_string())?;
    let replacement = if properties.len() > 1 {
        replacement.with_storage_properties(Arc::clone(properties), *partitioning_index)?
    } else {
        replacement
    };
    let preview = write_lease
        .preview_managed_partition_spec(ConnectorManagedPartitionSpecPreviewRequest::new(
            operation_id,
            retained_target.binding.handle().clone(),
            replacement.clone(),
            connector_context.clone(),
        ))
        .map_err(PreparationError::from)?;
    Ok(PreparedManagedRepartitionTransition {
        replacement,
        preview,
    })
}

/// Bind each typed partition field to the retained physical target before
/// interpreting the next entry. The resulting IDs go to the original preview.
fn bind_property_repartition_fields(
    fields: &[Option<String>],
    visible_sources: &std::collections::HashSet<String>,
    physical_fields: &[(String, i32)],
    control: &dyn novarocks_connector_api::connector::ConnectorOperationControl,
    mut parse: impl FnMut(
        Option<&str>,
        usize,
    ) -> Result<
        novarocks_connector_types::ConnectorPartitionTransform,
        novarocks_connector_types::ConnectorError,
    >,
) -> Result<Vec<novarocks_connector_api::connector::ConnectorManagedPartitionField>, PreparationError>
{
    use novarocks_connector_api::connector::{
        ConnectorManagedPartitionField, ConnectorManagedPartitionTransform as Managed,
    };
    use novarocks_connector_types::ConnectorPartitionTransform as Input;
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, InvalidTableProperty};

    let property_error = |message: String| {
        InvalidTableProperty::from_property_error(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            message,
        ))
    };
    let mut result = Vec::with_capacity(fields.len());
    for (position, field) in fields.iter().enumerate() {
        control.check_active()?;
        let field = parse(field.as_deref(), position)?;
        let (column, transform) = match field {
            Input::Identity { column } => (column, Managed::Identity),
            Input::Year { column } => (column, Managed::Year),
            Input::Month { column } => (column, Managed::Month),
            Input::Day { column } => (column, Managed::Day),
            Input::Hour { column } => (column, Managed::Hour),
            Input::Bucket {
                column,
                num_buckets,
            } => (
                column,
                Managed::Bucket {
                    buckets: num_buckets,
                },
            ),
            Input::Truncate { column, width } => (column, Managed::Truncate { width }),
            Input::Void { column } => (column, Managed::Void),
        };
        let Some((_, source_field_id)) = physical_fields
            .iter()
            .find(|(name, _)| name.as_str() == column.as_ref())
        else {
            return Err(property_error(format!(
                "MV repartition source column `{column}` is missing from the exact target observation"
            )).into());
        };
        if !visible_sources.contains(column.as_ref()) {
            return Err(property_error(format!(
                "materialized view partition source column `{column}` must be an output column"
            ))
            .into());
        }
        result.push(ConnectorManagedPartitionField::try_new(
            *source_field_id,
            u32::try_from(position)
                .map_err(|_| "MV repartition field count exceeds u32".to_string())?,
            transform,
        )?);
    }
    control.check_active()?;
    Ok(result)
}

/// The original target is still the conditional publication base. Install the
/// actual (unnormalized) binding before any partition specification changes.
async fn admit_nonaggregate_publication(
    io: &MvRefreshPreparationIo,
    target: &MvTargetBinding,
    projection: &MvKeyedDocumentProjection,
    candidate: &PlannedNonaggregateCandidate,
    attempt: &MvRefreshAttemptIdentity,
    context: &ConnectorRequestContext,
) -> Result<crate::domain::staged_create::AdmittedMvPublication, PreparationError> {
    let mut admission = io
        .admit(
            target.planning_pin(),
            projection,
            attempt.publication_id,
            context,
        )
        .await?;
    let current = &candidate.current;
    if current.observed.document != *projection.binding() {
        admission.replace_refresh_layout(
            &current.public_view,
            current.versions.clone(),
            current.interpretation.clone(),
        )?;
    }
    Ok(admission)
}

struct FirstRefreshTargetFacts<'contract, 'objects, 'transition, 'retained> {
    contract: &'contract RefreshPlanContract,
    projection: &'contract MvKeyedDocumentProjection,
    canonical_query: &'contract novarocks_sql_parser::ast::Query,
    base_table_object_ids: &'objects BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    repartition_transition: Option<&'transition PreparedManagedRepartitionTransition>,
    retained_repartition_target: Option<&'retained RetainedRepartitionTarget>,
    candidate: &'contract PlannedNonaggregateCandidate,
}

async fn prepare_coordinator_first_refresh_write(
    io: &MvRefreshPreparationIo,
    captured: &mut CapturedPreparation,
    source: &IcebergMvCorePorts,
    current_catalog: Option<&str>,
    current_database: &str,
    target_facts: FirstRefreshTargetFacts<'_, '_, '_, '_>,
    attempt: &MvRefreshAttemptIdentity,
    observed_binding: LocalConnectorBindingKey,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(PreparedMvFirstRefreshWrite, AdmittedMvDataPublication), PreparationError> {
    let FirstRefreshTargetFacts {
        contract,
        projection,
        canonical_query: query,
        base_table_object_ids,
        repartition_transition,
        retained_repartition_target,
        candidate,
    } = target_facts;
    captured.rewrite = None;
    let target = IcebergMvTarget {
        catalog: contract.target.catalog.clone().ok_or_else(|| {
            "Iceberg MV first-refresh target has no connector catalog".to_string()
        })?,
        namespace: contract.target.database.clone(),
        table: contract.target.name.clone(),
    };
    let target_binding = match retained_repartition_target {
        Some(retained) => retained.binding.clone(),
        None => captured
            .target
            .clone()
            .ok_or_else(|| PreparationError::user("MV refresh lost its exact result storage"))?,
    };
    validate_retained_target_identity(&target, &target_binding)?;
    let planning_pin = target_binding.planning_pin().clone();
    let write_lease = planning_pin
        .derive_write_lease()
        .map_err(PreparationError::from)?;
    if !write_lease.matches_local_connector_binding_key(&observed_binding) {
        return Err(
            "MV first-refresh target connector generation changed during admission"
                .to_string()
                .into(),
        );
    }
    let refresh_query_source = projection.definition().query.effective_sql.clone();
    let effective_binding = &candidate.current.observed.document;
    let effective_interpretation = &candidate.current.interpretation;
    let mut admitted_publication = admit_nonaggregate_publication(
        io,
        &target_binding,
        projection,
        candidate,
        attempt,
        &connector_context,
    )
    .await?;
    if let Some(transition) = repartition_transition {
        admitted_publication.set_repartition_partitioning(&transition.preview)?;
    }
    let mut publication_intent = coordinator_refresh_publication_intent(
        io,
        source.connector_control(),
        &connector_context,
        contract,
        attempt,
        projection,
        &admitted_publication,
        &refresh_query_source,
        base_table_object_ids,
    )
    .await?;
    if let Some(transition) = repartition_transition {
        // The retained binding already proved this is the exact installed
        // generation: `validate_projection_target` compared L's own
        // partition-spec version against it. There is no descriptor left to
        // compare, and the replacement carries the connector's expected prior
        // specification itself.
        retained_repartition_target.ok_or_else(|| {
            "MV repartition preparation lost its retained target binding".to_string()
        })?;
        publication_intent = publication_intent.with_partition_spec_replacement(
            transition.replacement.clone(),
            transition.preview.committed_partitioning().clone(),
            transition.preview.storage_projection_digest(),
            admitted_publication.configuration_slot_update().cloned(),
        );
    }
    let target_binding = &target_binding;
    let loaded_target_schema_validation;
    let target_schema_validation = match retained_repartition_target {
        Some(retained) => &retained.schema_validation,
        None => {
            loaded_target_schema_validation =
                crate::domain::storage_observation::observe_schema_validation(
                    source.storage_observation(),
                    target_binding.planning_pin(),
                    target_binding.metadata(),
                    connector_context.clone(),
                )
                .map_err(PreparationError::from)?;
            &loaded_target_schema_validation
        }
    };
    captured.target = Some(target_binding.clone());
    let runtime_bindings = if candidate.rebuild {
        let exact = target_schema_validation.exact_schema();
        crate::persistence::runtime_bindings::reconstruct_runtime_bindings(
            effective_binding,
            effective_interpretation,
            &projection.source_revision().target_object_id,
            &exact.metadata_version,
            exact,
        )?
    } else {
        validate_projection_target(projection, target_schema_validation)?
    };
    let capabilities = RefreshCapabilities::from_canonical_facts(
        effective_interpretation,
        &runtime_bindings,
        effective_binding.occurrences.len(),
        definition_has_join(query),
    )?;
    let physical = target_binding.identity();
    // A complete public result consumes the ordinary query and its original
    // relation bindings. No synthetic snapshot or scan is needed for a
    // constant relation, an empty Iceberg table, or a system table.
    if !capabilities.has_agg_state && effective_interpretation.apply_key.is_none() {
        let resolution = &projection.definition().query.resolution;
        let request = MvFirstRefreshWriteRequest::try_new(
            physical.catalog_name.as_str().to_owned(),
            physical.namespace.to_string(),
            physical.table.to_string(),
            Some(resolution.default_catalog.clone()),
            resolution.default_namespace.clone(),
            expected_target_snapshot(contract),
            target_binding.handle().clone(),
            target_binding.write_input_fields()?,
            observed_binding,
        )?;
        let artifact =
            novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifact::from_definition(
                query.clone(),
            );
        let prepared = MvFirstRefreshWritePreparer::prepare(request, artifact, publication_intent)?;
        let admitted = AdmittedMvDataPublication::try_new(
            admitted_publication,
            &candidate.current.observed.revisions,
        )?;
        return Ok((
            if repartition_transition.is_some() {
                prepared.into_full_overwrite()
            } else {
                prepared
            },
            admitted,
        ));
    }
    let target_arrow_schema = target_binding.physical_write_schema()?.as_ref().clone();
    let target_write_fields = target_binding.write_input_fields()?;
    let target_field_ids = target_binding.observation().field_ids().to_vec();
    // `validate_projection_target` already proved this observation carries L's
    // exact partition-spec version; the numeric spec ID below is the connector's
    // own fact from that same observation, never a decode of the opaque bytes.
    let partition_spec_id = target_binding.partition().target_spec_id;
    let target_contract =
        novarocks_sql::planning::mv::first_refresh::MvFirstRefreshTargetContract::try_new(
            Arc::new(target_arrow_schema),
            target_field_ids,
            partition_spec_id,
            capabilities.apply_key_column.clone().unwrap_or_default(),
        )?;
    let pin = pin_contract_bases(
        io,
        source,
        contract,
        effective_binding,
        base_table_object_ids,
        &connector_context,
        "MV first-refresh",
    )
    .await?;
    // P's input watermark is exactly what this pin says, so it is frozen here,
    // beside the pin, rather than reconstructed at the commit from facts that
    // would by then be a second reading of the same sources.
    // The canonical definition owns name resolution. The execution artifact is
    // transient and may be canonicalized, but it must never fall back to the
    // session which happens to issue REFRESH.
    let resolution = &projection.definition().query.resolution;
    let source_catalog = Some(resolution.default_catalog.clone());
    let source_database = resolution.default_namespace.clone();
    let admitted_publication = AdmittedMvDataPublication::try_new(
        admitted_publication,
        &pin.exact_revisions_by_occurrence(),
    )?;
    let expected_target_snapshot_id = match &contract.state_baseline {
        RefreshStateBaseline::SnapshotBacked {
            target_snapshot_id, ..
        } => *target_snapshot_id,
    };
    if definition_has_join(query) && !capabilities.has_agg_state {
        let rewrite =
            crate::domain::refresh::rewrite_context::freeze_refresh_rewrite_context_original(
                io,
                RefreshRewriteInputs {
                    functions: source.function_catalog(),
                    connector_control: source.connector_control(),
                    storage_observation: source.storage_observation(),
                    connector_context: &connector_context,
                    projection: Arc::new(projection.clone()),
                    current_binding: effective_binding,
                    rebuild_layout: candidate.rebuild.then(|| {
                        Arc::new(crate::domain::rewrite::context::MvRewriteRebuildLayout {
                            binding: effective_binding.clone(),
                            interpretation: effective_interpretation.clone(),
                        })
                    }),
                    pin: &pin,
                    state_baseline: &contract.state_baseline,
                    target_binding,
                    target_observation: target_schema_validation,
                    runtime_bindings: &runtime_bindings,
                    join_analysis: novarocks_sql::planning::mv::extract_refresh_join_analysis(
                        query,
                    )?,
                    aggregate: None,
                },
            )
            .await?;
        captured.rewrite = Some(Arc::clone(&rewrite));
        let frozen_base_overlays = crate::execution::query_local_bindings::freeze_imv_base_query_local_overlays_from_captured_inputs_original(io,
            source.connector_control(),
            &connector_context,
            &rewrite,
        ).await?;
        let table = target_binding.handle().clone();
        let request = MvFirstRefreshWriteRequest::try_new(
            physical.catalog_name.as_str().to_owned(),
            physical.namespace.to_string(),
            physical.table.to_string(),
            current_catalog.map(str::to_string),
            current_database.to_string(),
            expected_target_snapshot_id,
            table,
            Arc::clone(&target_write_fields),
            observed_binding,
        )?;
        let prepared = MvFirstRefreshWritePreparer::prepare_join_logical(
            request,
            crate::execution::first_refresh_staging::frozen_logical_context_from_rewrite(
                &rewrite,
                contract.affected_partitions.clone(),
                Some(frozen_base_overlays),
            )?,
            publication_intent,
        )?;
        return Ok((
            if repartition_transition.is_some() {
                prepared.into_full_overwrite()
            } else {
                prepared
            },
            admitted_publication,
        ));
    }
    let sql_pin =
        novarocks_sql::planning::mv::first_refresh::SqlMvSnapshotPin::try_from_occurrences(
            pin.occurrences()
                .iter()
                .map(|occurrence| {
                    novarocks_sql::planning::mv::first_refresh::SqlMvSnapshotPinOccurrence::try_new(
                        occurrence.occurrence_id(),
                        occurrence.table().clone(),
                        occurrence.snapshot_id(),
                        occurrence.table_object_id().clone(),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
        )?;
    // Saved SQL names the public view. The original capture carries the physical scan.
    let sql_pin = if !effective_binding.dependencies.is_empty()
        || effective_binding
            .occurrences
            .iter()
            .any(|o| o.selection != crate::persistence::codec::ReadSelection::Current)
    {
        sql_pin.with_captured_sources()
    } else {
        sql_pin
    };
    // L owns the branch and relation shape; the count of UNION branches is the
    // number of branch interpretations, not a separately persisted number.
    let branch_count = effective_interpretation.branches.len();
    let multi_relation = effective_binding.occurrences.len() > 1;
    let shape = if capabilities.has_agg_state {
        // A branch UNION ALL has no top-level GROUP BY. Its aggregate-state
        // layout is defined by the first branch and CREATE-time validation
        // guarantees the remaining branches share that layout.
        let aggregate_query = if branch_count > 0 {
            crate::domain::rewrite::context::first_union_branch_query(query)?
        } else {
            query.clone()
        };
        let calls =
            extract_aggregate_sql_calls(source.function_catalog().as_ref(), &aggregate_query)?;
        // The analyzer attaches aggregate input types to a SELECT body.  A
        // top-level branch UNION has no such body, while the first branch has
        // the validated representative aggregate layout.
        let aggregate_layout = build_aggregate_layout_for_refresh_query(
            io,
            source,
            source_catalog.as_deref(),
            &source_database,
            &aggregate_query,
            &connector_context,
        )
        .await?;
        if branch_count > 0 {
            novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactShape::BranchUnionAggregate {
                branch_count,
                calls,
            }
        } else if multi_relation {
            novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactShape::FanInAggregate {
                calls,
                aggregate_input_types: aggregate_layout
                    .runtime_layout()
                    .aggregate_input_types()
                    .to_vec(),
            }
        } else {
            novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactShape::Aggregate {
                calls,
                aggregate_input_types: aggregate_layout
                    .runtime_layout()
                    .aggregate_input_types()
                    .to_vec(),
            }
        }
    } else if branch_count > 0 {
        novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactShape::UnionProjection {
            branch_count,
        }
    } else {
        novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactShape::Projection
    };
    let physical_sql =
        novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifactBuilder::try_new(
            query.clone(),
            sql_pin,
            source_catalog,
            source_database,
            target_contract,
            shape,
        )?
        .build()?;
    let table = target_binding.handle().clone();
    let request = MvFirstRefreshWriteRequest::try_new(
        physical.catalog_name.as_str().to_owned(),
        physical.namespace.to_string(),
        physical.table.to_string(),
        current_catalog.map(str::to_string),
        current_database.to_string(),
        expected_target_snapshot_id,
        table,
        target_write_fields,
        observed_binding,
    )?;
    let prepared = MvFirstRefreshWritePreparer::prepare(request, physical_sql, publication_intent)?;
    Ok((
        if repartition_transition.is_some() {
            prepared.into_full_overwrite()
        } else {
            prepared
        },
        admitted_publication,
    ))
}

async fn coordinator_refresh_publication_intent(
    io: &MvRefreshPreparationIo,
    connector_control: &dyn novarocks_connector_api::connector::ConnectorControlRegistry,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    contract: &RefreshPlanContract,
    attempt: &MvRefreshAttemptIdentity,
    projection: &MvKeyedDocumentProjection,
    admitted: &crate::domain::staged_create::AdmittedMvPublication,
    select_sql: &str,
    base_table_object_ids: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
) -> Result<MvRefreshPublicationIntent, PreparationError> {
    let snapshots = pinned_snapshots_by_occurrence(contract, "MV staging provenance")?;
    let previous_sources = baseline_previous_sources(&contract.state_baseline);
    let storage = projection.source_revision();
    mv_refresh_publication_intent(
        io,
        connector_control,
        connector_context,
        attempt.publication_id,
        projection.source_revision().target_object_id.clone(),
        expected_target_snapshot(contract),
        admitted,
        MvRefreshPublicationTechnique::Full,
        &snapshots,
        base_table_object_ids,
        previous_sources,
        mv_definition_fingerprint(select_sql),
        storage.target.catalog_name.as_str().to_owned(),
        storage.target.namespace.to_string(),
        storage.target.table.to_string(),
    )
    .await
}

async fn pin_contract_bases(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    contract: &RefreshPlanContract,
    binding: &crate::persistence::codec::BindingDocument,
    base_table_object_ids: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    what: &str,
) -> Result<RefreshSnapshotPin, PreparationError> {
    let definition_occurrences = &binding.occurrences;
    if definition_occurrences.len() != contract.base_refs.len() {
        return Err(format!("{what} base facts do not retain every D occurrence").into());
    }
    let mut occurrences = Vec::with_capacity(definition_occurrences.len());
    for (occurrence, base) in definition_occurrences.iter().zip(&contract.base_refs) {
        if occurrence.occurrence_id != base.occurrence_id.get()
            || occurrence.catalog_at_binding != base.table.catalog
            || occurrence.namespace_at_binding != base.table.namespace
            || occurrence.relation_at_binding != base.table.table
        {
            return Err(format!(
                "{what} base does not match D occurrence {}",
                occurrence.occurrence_id,
            )
            .into());
        }
        let named = base.display();
        let snapshot_id = require_source_snapshot(
            contract
                .snapshot_pins
                .get(&base.occurrence_id)
                .copied()
                .flatten(),
            what,
            &named,
        )?;
        let (observed, exact_revision) = io
            .current_revision(source, base.occurrence_id.get(), connector_context)
            .await?;
        let object_id = observed.object_id().clone();
        let (persisted_object, _) = persist_exact_connector_revision(&exact_revision)
            .map_err(|error| format!("persist {what} source identity: {error}"))?;
        let expected_object_id = base_table_object_ids
            .get(&base.occurrence_id)
            .ok_or_else(|| format!("{what} has no object-ID fact for {named}"))?;
        if &object_id != expected_object_id {
            return Err(
                format!("{what} base table identity changed after planning for {named}").into(),
            );
        }
        validate_source_snapshot(
            occurrence,
            &persisted_object,
            snapshot_id,
            observed.current_snapshot_id(),
            what,
            &named,
        )?;
        occurrences.push(RefreshSnapshotPinOccurrence::try_new(
            base.occurrence_id,
            base.table.clone(),
            snapshot_id,
            object_id,
            exact_revision,
        )?);
    }
    RefreshSnapshotPin::try_from_occurrences(occurrences).map_err(PreparationError::from)
}

pub(crate) async fn prepare_aggregate_result(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    prepared: &crate::execution::aggregate_state_write::PreparedPrivateAggregateRefresh,
    attempt: &MvRefreshAttemptIdentity,
    committed_state: Option<i64>,
    context: &ConnectorRequestContext,
) -> Result<PreparedMvRefreshWork, PreparationError> {
    use crate::aggregate_refresh::AggregateResultPublication;
    use crate::execution::aggregate_state_write::capture_private_aggregate_state_input;
    use crate::execution::aggregate_state_write::prepare_aggregate_delta_write;
    use crate::execution::aggregate_state_write::prepare_aggregate_full_write;
    use crate::execution::refresh_handoff::AggregateDeltaKind;
    let private = &prepared.plan;
    if prepared.repartition.is_some() && committed_state.is_none() {
        return Err(PreparationError(super::io_gate::contract_error(
            "Aggregate MV repartition has no committed exact state snapshot",
        )));
    }
    let continuation = aggregate_result_continuation(
        private.write,
        private.publication,
        &private.baseline,
        committed_state,
    )?;
    if let AggregateResultPublication::AdvanceProgress { state_snapshot } = continuation {
        let (write, admitted) = prepare_aggregate_metadata_publication(
            io,
            private,
            &prepared.result_contract,
            attempt,
            &prepared.result_binding,
            &prepared.source_objects,
            state_snapshot,
            context,
        )
        .await?;
        return Ok(PreparedMvRefreshWork::MetadataOnly { write, admitted });
    }
    let (from, state_snapshot) =
        result_read_window(continuation, private.baseline.head, committed_state)?;
    let state = private
        .state_target
        .as_ref()
        .ok_or("Aggregate result replacement has no exact state binding")?;
    let layout = private
        .candidate
        .aggregate_sql_layout
        .as_ref()
        .ok_or("Aggregate result replacement has no SQL state layout")?;
    let (intent, admitted) = prepare_aggregate_result_admission(
        io,
        private,
        &prepared.result_contract,
        attempt,
        &prepared.source_objects,
        state_snapshot,
        if from.is_some() {
            MvRefreshPublicationTechnique::Incremental
        } else {
            MvRefreshPublicationTechnique::Full
        },
        prepared.repartition.as_ref(),
        context,
    )
    .await?;
    let identity = state.identity();
    let table = novarocks_catalog_types::naming::TableIdentity::new(
        identity.catalog_name.as_str(),
        &identity.namespace,
        &identity.table,
    );
    let sources =
        capture_private_aggregate_state_input(io, source, private, from, state_snapshot, context)
            .await?;
    use novarocks_sql::planning::mv::first_refresh::{
        prepare_private_aggregate_result_projection, prepare_private_aggregate_result_window,
    };
    let query = private.candidate.canonical_query();
    let write = if let Some(from) = from {
        let artifact = prepare_private_aggregate_result_window(
            source.function_catalog().as_ref(),
            query,
            &table,
            from,
            state_snapshot,
            layout,
        )?;
        prepare_aggregate_delta_write(
            &private.result_target,
            intent,
            artifact,
            sources,
            AggregateDeltaKind::Result {
                stored: Box::new(private.result.clone()),
                schema: private.result_schema.clone(),
            },
            &table.namespace,
        )?
    } else {
        let artifact = prepare_private_aggregate_result_projection(
            source.function_catalog().as_ref(),
            query,
            &table,
            state_snapshot,
            layout,
        )?;
        prepare_aggregate_full_write(
            &private.result_target,
            intent,
            artifact,
            sources,
            &table.catalog,
            &table.namespace,
            None,
        )?
    };
    Ok(PreparedMvRefreshWork::DataProducing { write, admitted })
}

async fn prepare_aggregate_metadata_publication(
    io: &MvRefreshPreparationIo,
    private: &crate::domain::iceberg_refresh::async_preparation::PlannedPrivateAggregateRefresh,
    contract: &RefreshPlanContract,
    attempt: &MvRefreshAttemptIdentity,
    observed_binding: &LocalConnectorBindingKey,
    base_table_object_ids: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    state_snapshot: i64,
    context: &ConnectorRequestContext,
) -> Result<(PreparedMvMetadataOnlyWrite, AdmittedMvDataPublication), PreparationError> {
    let (intent, admitted) = prepare_aggregate_result_admission(
        io,
        private,
        contract,
        attempt,
        base_table_object_ids,
        state_snapshot,
        MvRefreshPublicationTechnique::MetadataOnly,
        None,
        context,
    )
    .await?;
    let write = PreparedMvMetadataOnlyWrite::try_new(
        intent,
        private.result_target.handle().clone(),
        private.result_target.write_input_fields()?,
        observed_binding.clone(),
    )?;
    Ok((write, admitted))
}

async fn prepare_aggregate_result_admission(
    io: &MvRefreshPreparationIo,
    private: &crate::domain::iceberg_refresh::async_preparation::PlannedPrivateAggregateRefresh,
    contract: &RefreshPlanContract,
    attempt: &MvRefreshAttemptIdentity,
    objects: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    state_snapshot: i64,
    technique: MvRefreshPublicationTechnique,
    repartition: Option<&PreparedManagedRepartitionTransition>,
    context: &ConnectorRequestContext,
) -> Result<(MvRefreshPublicationIntent, AdmittedMvDataPublication), PreparationError> {
    use crate::domain::staged_create::AggregatePublicationSnapshot;
    use crate::execution::aggregate_state_write::aggregate_publication_bases;
    let mut admission = io
        .admit(
            private.result_target.planning_pin(),
            &private.result,
            attempt.publication_id,
            context,
        )
        .await?;
    let RefreshStateBaseline::SnapshotBacked {
        definition_fingerprint,
        ..
    } = &contract.state_baseline;
    let bases = aggregate_publication_bases(contract, objects)?;
    let storage = private.result_target.identity();
    let mut intent = MvRefreshPublicationIntent::try_new(
        attempt.publication_id,
        private.result.source_revision().target_object_id.clone(),
        expected_target_snapshot(contract),
        admission.admission().clone(),
        technique,
        bases,
        definition_fingerprint.clone(),
        storage.catalog_name.as_str().to_owned(),
        storage.namespace.to_string(),
        storage.table.to_string(),
    )?
    .with_expected_root(admission.root_binding());
    intent = admission.bind_publication_target(intent)?;
    if private.candidate.observed.document != *private.result.binding() {
        admission.replace_refresh_layout(
            &private.candidate.public_view,
            private.candidate.versions.clone(),
            private.candidate.interpretation.clone(),
        )?;
    }
    if let Some(transition) = repartition {
        admission.set_repartition_partitioning(&transition.preview)?;
        intent = intent.with_partition_spec_replacement(
            transition.replacement.clone(),
            transition.preview.committed_partitioning().clone(),
            transition.preview.storage_projection_digest(),
            admission.configuration_slot_update().cloned(),
        );
    }
    let mut admitted =
        AdmittedMvDataPublication::try_new(admission, &private.candidate.observed.revisions)?;
    admitted.bind_policy_inputs(
        crate::aggregate_refresh::visible_rows_policy_applied(
            technique,
            private.result.binding(),
            &private.candidate.observed.document,
        ),
        private.inputs.policy_sources().to_vec(),
        private.inputs.policy_freshness(),
    )?;
    admitted.bind_aggregate_snapshot(AggregatePublicationSnapshot {
        snapshot_id: state_snapshot,
    })?;
    admitted.bind_refresh_record_inputs(private.candidate.refresh_start_ms)?;
    Ok((intent, admitted))
}

async fn prepare_metadata_only_publication(
    io: &MvRefreshPreparationIo,
    captured: &mut CapturedPreparation,
    source: &IcebergMvCorePorts,
    contract: &RefreshPlanContract,
    projection: &MvKeyedDocumentProjection,
    candidate: &PlannedNonaggregateCandidate,
    attempt: &MvRefreshAttemptIdentity,
    observed_binding: &novarocks_connector_types::LocalConnectorBindingKey,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    base_table_object_ids: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
) -> Result<(PreparedMvMetadataOnlyWrite, AdmittedMvDataPublication), PreparationError> {
    let snapshots = pinned_snapshots_by_occurrence(contract, "MV metadata-only provenance")?;
    let RefreshStateBaseline::SnapshotBacked {
        previous_sources,
        definition_fingerprint,
        ..
    } = &contract.state_baseline;
    let target = IcebergMvTarget {
        catalog: contract
            .target
            .catalog
            .clone()
            .ok_or_else(|| "MV metadata-only target has no connector catalog".to_string())?,
        namespace: contract.target.database.clone(),
        table: contract.target.name.clone(),
    };
    let target_binding = captured.target.clone().ok_or_else(|| {
        PreparationError::user("MV metadata-only refresh lost its exact result storage")
    })?;
    validate_retained_target_identity(&target, &target_binding)?;
    let storage = target_binding.identity();
    let admitted = admit_nonaggregate_publication(
        io,
        &target_binding,
        projection,
        candidate,
        attempt,
        connector_context,
    )
    .await?;
    let intent = mv_refresh_publication_intent(
        io,
        source.connector_control(),
        connector_context,
        attempt.publication_id,
        projection.source_revision().target_object_id.clone(),
        expected_target_snapshot(contract),
        &admitted,
        MvRefreshPublicationTechnique::MetadataOnly,
        &snapshots,
        base_table_object_ids,
        previous_sources,
        definition_fingerprint.clone(),
        storage.catalog_name.as_str().to_owned(),
        storage.namespace.to_string(),
        storage.table.to_string(),
    )
    .await?;
    let mut admitted =
        AdmittedMvDataPublication::try_new(admitted, &candidate.current.observed.revisions)?;
    // Advancing progress does not change which policies produced the stored rows.
    if let Some(previous) = projection.publication() {
        admitted.bind_policy_inputs(
            projection
                .binding()
                .view
                .as_ref()
                .is_some_and(|view| view.policy_applied),
            previous.policy_sources.clone(),
            previous.policy_freshness,
        )?;
    }
    // The session opens against the target itself, so it declares the same
    // handle and input shape a data publication does. Both are read from the
    // exact installed binding, so a metadata-only publication cannot declare a
    // shape the target no longer has.
    captured.rewrite = None;
    let write_input_fields = target_binding.write_input_fields()?;
    let write = PreparedMvMetadataOnlyWrite::try_new(
        intent,
        target_binding.handle().clone(),
        write_input_fields,
        observed_binding.clone(),
    )?;
    Ok((write, admitted))
}

#[expect(
    clippy::too_many_arguments,
    reason = "This boundary retains the original owned publication target facts across asynchronous provenance observation before constructing the complete product intent."
)]
async fn mv_refresh_publication_intent(
    io: &MvRefreshPreparationIo,
    connector_control: &dyn novarocks_connector_api::connector::ConnectorControlRegistry,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    publication_id: novarocks_connector_types::LakePublicationId,
    target_object_id: ConnectorTableObjectId,
    expected_target_snapshot_id: Option<i64>,
    admitted: &crate::domain::staged_create::AdmittedMvPublication,
    technique: MvRefreshPublicationTechnique,
    snapshots: &BTreeMap<
        SqlMvRelationOccurrenceId,
        (novarocks_catalog_types::naming::TableIdentity, Option<i64>),
    >,
    base_table_object_ids: &BTreeMap<SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    previous_sources: &[RefreshStateBaselineSource],
    definition_fingerprint: String,
    target_catalog: String,
    target_namespace: String,
    target_name: String,
) -> Result<MvRefreshPublicationIntent, PreparationError> {
    // The publication records the window it consumed, so each base carries the
    // point the published baseline pinned it at as well as the point this
    // refresh read. A source this MV has not published before has no
    // predecessor, which is a fact about a first publication rather than a
    // missing one.
    let previous = crate::domain::refresh::planning::baseline_predecessors_original(
        io,
        previous_sources,
        connector_control,
        connector_context,
    )
    .await?;
    let bases = snapshots
        .iter()
        .map(|(occurrence_id, (table, to_snapshot))| {
            MvRefreshPublicationBase::try_new(
                occurrence_id.get(),
                table.fqn(),
                base_table_object_ids
                    .get(occurrence_id)
                    .cloned()
                    .ok_or_else(|| {
                        format!(
                            "MV refresh publication has no object-ID fact for {}",
                            table.fqn()
                        )
                    })?,
                previous.snapshots.get(occurrence_id).copied(),
                *to_snapshot,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    MvRefreshPublicationIntent::try_new(
        publication_id,
        target_object_id,
        expected_target_snapshot_id,
        admitted.admission().clone(),
        technique,
        bases,
        definition_fingerprint,
        target_catalog,
        target_namespace,
        target_name,
    )
    .and_then(|intent| admitted.bind_publication_target(intent))
    .map(|intent| intent.with_expected_root(admitted.root_binding()))
    .map_err(PreparationError::from)
}

fn project_occurrence_window_facts(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    rewrite: &IcebergMvRewriteContext,
    base: &RefreshBaseRelationOccurrence,
    from_snapshot_id: i64,
    to_snapshot_id: i64,
    context: &ConnectorRequestContext,
) -> Result<ConnectorChangeWindowFacts, PreparationError> {
    let (facts, _) = project_prepared_change_window_for_table_original(
        io,
        source.storage_observation(),
        base.occurrence_id.get(),
        rewrite.previous_revision(base)?,
        from_snapshot_id,
        to_snapshot_id,
        context,
    )?;
    let (outcome, reason, net_zero_basis, difference) = match &facts {
        ConnectorChangeWindowFacts::NotIncremental(reason) => {
            ("NotIncremental", Some(reason), None, None)
        }
        ConnectorChangeWindowFacts::NetZero(basis) => ("NetZero", None, Some(basis), None),
        ConnectorChangeWindowFacts::Difference {
            negative_weight,
            partition_impact,
            volume,
        } => (
            "Difference",
            None,
            None,
            Some((negative_weight, partition_impact, volume)),
        ),
    };
    let (impact, added_partitions, removed_partitions) =
        match difference.map(|(_, impact, _)| impact) {
            Some(ConnectorChangeWindowPartitionImpact::Exact(partitions)) => (
                Some("Exact"),
                Some(partitions.added().len()),
                Some(partitions.removed().len()),
            ),
            Some(ConnectorChangeWindowPartitionImpact::Unavailable) => {
                (Some("Unavailable"), None, None)
            }
            Some(ConnectorChangeWindowPartitionImpact::Unpartitioned) => {
                (Some("Unpartitioned"), None, None)
            }
            None => (None, None, None),
        };
    tracing::debug!(
        target = %rewrite.target.fqn(),
        occurrence = base.occurrence_id.get(),
        source = %base.table.fqn(),
        from_snapshot_id,
        to_snapshot_id,
        outcome,
        reason = ?reason,
        net_zero_basis = ?net_zero_basis,
        negative_weight = ?difference.map(|(weight, _, _)| weight),
        partition_impact = ?impact,
        added_partitions = ?added_partitions,
        removed_partitions = ?removed_partitions,
        source_event_rows_upper_bound = ?difference.map(|(_, _, volume)| volume.source_event_rows_upper_bound),
        source_data_file_bytes = ?difference.map(|(_, _, volume)| volume.source_data_file_bytes),
        "Projected MV source window facts"
    );
    Ok(facts)
}

/// Which worker count the candidate strategies are compared for.
#[derive(Clone, Copy)]
pub(crate) enum ComparisonWorkers {
    /// A refresh runs its choice, so it waits for the statement's workers.
    Wait,
    /// EXPLAIN only describes the choice and never waits.
    Current,
}

/// Compute the same non-aggregate decision for execution and read-only EXPLAIN.
// Design: ADR-0278 (docs/adr/ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md)
pub(crate) async fn choose_content_strategy(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    rewrite: &IcebergMvRewriteContext,
    target: &MvTargetBinding,
    context: &ConnectorRequestContext,
    can_incrementally_refresh: bool,
    budget: u64,
    optimizer_settings: &novarocks_sql::compiler::SessionOptimizerSettings,
    workers: ComparisonWorkers,
) -> Result<
    (
        RefreshStrategyDecision,
        Option<super::super::partition_replace::PreparedPartitionReplacement>,
    ),
    PreparationError,
> {
    let windows = rewrite
        .base_refs
        .iter()
        .map(|base| {
            project_occurrence_window_facts(
                io,
                source,
                rewrite,
                base,
                rewrite.previous_snapshot_id(base)?,
                rewrite.pinned_snapshot_id(base)?,
                context,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let window_refs = windows.iter().collect::<Vec<_>>();
    let is_join = definition_has_join(&rewrite.canonical_select_query);
    let facts = RefreshStrategyFacts {
        windows: &window_refs,
        force_full: false,
        can_incrementally_refresh,
        append_admitted: !is_join
            || crate::domain::iceberg_join_branch::is_append_only_join_delta_eligible(
                &rewrite.canonical_select_query,
            ),
        partition_admitted: false,
        complete_to_available: true,
    };
    if io.captured_sources().policies().is_some() {
        return Ok((facts.decide_for_policy()?, None));
    }
    let _comparison = io.compare_refresh_costs();
    let admission = if facts.can_locate_content() {
        estimate_content_admission(
            io, source, rewrite, target, context, &windows, is_join, budget,
        )
        .await?
    } else {
        Err("MV content location is ineligible for the observed source windows".to_string())
    };
    let mut decision = facts.decide(|| admission)?;
    if decision.strategy == RefreshStrategy::MetadataOnly || !can_incrementally_refresh {
        return Ok((decision, None));
    }
    let partition = super::super::partition_replace::prepare_partition_replacement(
        io,
        source,
        rewrite,
        target.partition(),
        context,
        &windows,
    )
    .await?;
    let mut candidates = vec![(decision.strategy.clone(), None)];
    if partition.is_some() {
        candidates.push((RefreshStrategy::PartitionReplace, partition.as_ref()));
    }
    if decision.strategy != RefreshStrategy::FullReplace {
        candidates.push((RefreshStrategy::FullReplace, None));
    }
    if candidates.len() == 1 {
        return Ok((decision, None));
    }
    // The wait comes before the comparison, so it never spends planning time.
    let workers = match workers {
        ComparisonWorkers::Wait => io.wait_for_workers().await?,
        ComparisonWorkers::Current => io.current_workers()?,
    };
    let mut pending = Vec::with_capacity(candidates.len());
    for (strategy, scoped) in candidates {
        pending.push((strategy.clone(), async move {
            super::super::refresh_cost::cost_candidate(
                io,
                source,
                rewrite,
                target,
                context,
                optimizer_settings,
                workers,
                &strategy,
                scoped,
            )
            .await
        }));
    }
    decision.costs = cost_candidates(io.cancellation(), pending).await?;
    let mut best = None;
    for (strategy, cost) in &decision.costs {
        if best.is_none_or(|best| *cost < best) {
            decision.strategy = strategy.clone();
            best = Some(*cost);
        }
    }
    let partition = partition.filter(|_| decision.strategy == RefreshStrategy::PartitionReplace);
    Ok((decision, partition))
}

/// Cost the candidates in order. All of them share one planning limit.
async fn cost_candidates(
    cancellation: &novarocks_query::cancellation::QueryCancellationView,
    candidates: impl IntoIterator<
        Item = (
            RefreshStrategy,
            impl Future<Output = Result<f64, PreparationError>>,
        ),
    >,
) -> Result<Vec<(RefreshStrategy, f64)>, PreparationError> {
    cancellation
        .within_planning_limit(
            async {
                let mut costs = Vec::new();
                for (strategy, cost) in candidates {
                    costs.push((strategy, cost.await?));
                }
                Ok(costs)
            },
            |error| {
                PreparationError(
                    crate::domain::application::MvApplicationError::from_compile(error),
                )
            },
        )
        .await
}

/// Fallback widths are known only after checking the target. Collect them
/// per captured observation while retaining the mapping for each alias.
struct SourceWidths {
    source: Arc<super::captured_sources::CapturedRefreshSource>,
    occurrences: Vec<u32>,
    metrics: std::collections::BTreeSet<novarocks_connector_types::StatisticsMetric>,
}

impl SourceWidths {
    fn collect(
        groups: &mut Vec<Self>,
        source: Arc<super::captured_sources::CapturedRefreshSource>,
        occurrence: u32,
        metrics: std::collections::BTreeSet<novarocks_connector_types::StatisticsMetric>,
    ) {
        if let Some(group) = groups.iter_mut().find(|g| Arc::ptr_eq(&g.source, &source)) {
            group.occurrences.push(occurrence);
            group.metrics.extend(metrics);
        } else {
            groups.push(Self {
                source,
                occurrences: vec![occurrence],
                metrics,
            });
        }
    }
}

async fn estimate_content_admission(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    rewrite: &IcebergMvRewriteContext,
    target: &MvTargetBinding,
    context: &ConnectorRequestContext,
    windows: &[ConnectorChangeWindowFacts],
    is_join: bool,
    budget: u64,
) -> Result<Result<crate::domain::refresh::strategy::ContentEstimate, String>, PreparationError> {
    use crate::execution::content_estimate::ContentEstimateColumn;
    use crate::execution::content_estimate::ContentJoinAmplification;
    use crate::execution::content_estimate::ContentSourceStatistics;
    use crate::execution::content_estimate::estimate_content_apply;
    use crate::execution::content_estimate::has_average_size;
    use crate::execution::content_estimate::needs_average_size;
    use crate::persistence::codec::MappingPushdownClass;
    use novarocks_connector_types::{StatisticsMetric, StatisticsMetricRequest};

    let fields = rewrite.content_target_fields(target.metadata())?;
    let declarations = fields
        .iter()
        .map(|field| field.read_column.declared_value_type())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    if let Err(cause) = novarocks_sql::planning::mv::content_route_keys(&declarations) {
        return Ok(Err(cause.to_string()));
    }
    if rewrite.target_snapshot_id.is_none() {
        return Ok(Err(
            "MV content location has no retained target snapshot".to_string()
        ));
    }

    let mut target_metrics = fields
        .iter()
        .zip(&declarations)
        .filter(|(_, declaration)| needs_average_size(declaration))
        .map(|(field, _)| StatisticsMetric::AverageSize {
            column: Arc::from(field.read_column.name.as_str()),
        })
        .collect::<Vec<_>>();
    let target_statistics = if target_metrics.is_empty() {
        None
    } else {
        target_metrics.extend([StatisticsMetric::RowCount, StatisticsMetric::DataFileBytes]);
        io.content_statistics(
            target.planning_pin(),
            target.metadata(),
            StatisticsMetricRequest::try_new(target_metrics)?,
            context,
        )
        .await?
    };

    let captured = io.captured_sources();
    let mut coordinates = vec![None; fields.len()];
    let mut source_metrics = BTreeMap::<u32, std::collections::BTreeSet<StatisticsMetric>>::new();
    let mapping = &rewrite.mv_definition.mapping().columns;
    if let (Some(direct), Some(analyzed)) =
        (captured.direct_output_sources(), captured.analyzed_fields())
    {
        for (index, ((output, _), declaration)) in rewrite
            .runtime_bindings
            .outputs
            .iter()
            .zip(&declarations)
            .enumerate()
        {
            if !needs_average_size(declaration)
                || mapping[index].pushdown != MappingPushdownClass::Identity
            {
                continue;
            }
            if target_statistics
                .as_ref()
                .is_some_and(|evidence| has_average_size(evidence, &fields[index].read_column.name))
            {
                continue;
            }
            let Some(reference) = direct.get(output) else {
                continue;
            };
            let Some(field) = analyzed
                .get(&reference.occurrence_id)
                .and_then(|fields| {
                    fields
                        .iter()
                        .find(|field| field.field_id == reference.field_id)
                })
                .filter(|field| field.source_type == mapping[index].storage_type)
            else {
                continue;
            };
            let name = field.name.as_str();
            source_metrics
                .entry(reference.occurrence_id)
                .or_default()
                .insert(StatisticsMetric::AverageSize {
                    column: Arc::from(name),
                });
            coordinates[index] = Some((reference.occurrence_id, name));
        }
    }
    let mut groups = Vec::new();
    for (occurrence_id, metrics) in source_metrics {
        let base = rewrite
            .base_refs
            .iter()
            .find(|base| base.occurrence_id.get() == occurrence_id)
            .ok_or("MV content statistics lost its exact source occurrence")?;
        SourceWidths::collect(
            &mut groups,
            captured.occurrence(base.occurrence_id.get())?,
            occurrence_id,
            metrics,
        );
    }
    let mut source_statistics = BTreeMap::new();
    for SourceWidths {
        source,
        occurrences,
        mut metrics,
    } in groups
    {
        metrics.extend([StatisticsMetric::RowCount, StatisticsMetric::DataFileBytes]);
        let metadata = source.metadata()?;
        if let Some(evidence) = io
            .content_statistics(
                &source.planning_pin,
                &metadata,
                StatisticsMetricRequest::try_new(metrics.into_iter().collect())?,
                context,
            )
            .await?
        {
            let evidence = Arc::new(evidence);
            for occurrence in occurrences {
                source_statistics.insert(occurrence, Arc::clone(&evidence));
            }
        }
    }
    let columns = fields
        .iter()
        .zip(&declarations)
        .zip(coordinates)
        .map(|((field, declaration), coordinate)| ContentEstimateColumn {
            storage_column: field.read_column.name.as_str(),
            storage_type: declaration,
            source: coordinate.and_then(|(occurrence_id, source_column)| {
                source_statistics
                    .get(&occurrence_id)
                    .map(|statistics| ContentSourceStatistics {
                        occurrence_id,
                        source_column,
                        statistics,
                    })
            }),
        })
        .collect::<Vec<_>>();
    let join = if is_join {
        crate::execution::content_estimate::estimate_join_amplification(
            io, source, rewrite, context, windows,
        )
        .await?
    } else {
        ContentJoinAmplification::NotJoined
    };
    let estimate =
        match estimate_content_apply(windows.iter(), &columns, target_statistics.as_ref(), join) {
            Ok(estimate) => estimate,
            Err(cause) => return Ok(Err(cause.to_string())),
        };
    Ok(crate::domain::refresh::strategy::ContentEstimate::admit(
        estimate.estimate_bytes,
        budget,
    ))
}

async fn prepare_coordinator_incremental_write(
    io: &MvRefreshPreparationIo,
    captured: &mut CapturedPreparation,
    input: &MvRefreshPreparationInput,
    contract: &RefreshPlanContract,
    installed: &MvKeyedDocumentProjection,
    candidate: &PlannedNonaggregateCandidate,
    canonical_query: &novarocks_sql_parser::ast::Query,
    attempt: &MvRefreshAttemptIdentity,
    can_incrementally_refresh: bool,
    observed_binding: LocalConnectorBindingKey,
) -> Result<PreparedIncrementalRefreshWork, PreparationError> {
    let source = &input.source;
    let current_catalog = input.current_catalog.as_deref();
    let current_database = input.current_database.as_str();
    let connector_context = input.connector_context.clone();
    let nonaggregate_admission = (
        can_incrementally_refresh,
        input.query_memory_budget_bytes,
        &input.optimizer_settings,
    );
    let target = IcebergMvTarget {
        catalog: contract.target.catalog.clone().ok_or_else(|| {
            "Iceberg MV incremental refresh target has no connector catalog".to_string()
        })?,
        namespace: contract.target.database.clone(),
        table: contract.target.name.clone(),
    };
    let projection = installed.clone();

    let interpretation = projection.interpretation();
    let is_join = definition_has_join(canonical_query);
    let is_aggregate = !interpretation.aggregates.is_empty();
    let is_branch_union = !interpretation.branches.is_empty();
    let join_bases = if is_join {
        let (left, right) =
            join_base_refs_for_definition(&projection, canonical_query, &contract.base_refs)?;
        Some((left.clone(), right.clone()))
    } else {
        None
    };
    let RefreshStateBaseline::SnapshotBacked {
        target_snapshot_id,
        definition_fingerprint,
        ..
    } = &contract.state_baseline;
    let definition_occurrences = &candidate.current.observed.document.occurrences;
    if definition_occurrences.len() != contract.base_refs.len() {
        return Err(
            "MV incremental refresh base facts do not retain every D occurrence"
                .to_string()
                .into(),
        );
    }
    let mut pin_occurrences = Vec::with_capacity(definition_occurrences.len());
    for (occurrence, base) in definition_occurrences.iter().zip(&contract.base_refs) {
        if occurrence.occurrence_id != base.occurrence_id.get()
            || occurrence.catalog_at_binding != base.table.catalog
            || occurrence.namespace_at_binding != base.table.namespace
            || occurrence.relation_at_binding != base.table.table
        {
            return Err(PreparationError::user(format!(
                "MV incremental refresh base does not match D occurrence {}",
                occurrence.occurrence_id
            )));
        }
        let named = base.display();
        let snapshot_id = require_source_snapshot(
            contract
                .snapshot_pins
                .get(&base.occurrence_id)
                .copied()
                .flatten(),
            "MV incremental refresh",
            &named,
        )?;
        let (observed, exact_revision) = io
            .current_revision(source, base.occurrence_id.get(), &connector_context)
            .await?;
        let (persisted_object, _) = persist_exact_connector_revision(&exact_revision)
            .map_err(|error| format!("persist incremental-refresh source identity: {error}"))?;
        validate_source_snapshot(
            occurrence,
            &persisted_object,
            snapshot_id,
            observed.current_snapshot_id(),
            "MV incremental refresh",
            &named,
        )?;
        pin_occurrences.push(RefreshSnapshotPinOccurrence::try_new(
            base.occurrence_id,
            base.table.clone(),
            snapshot_id,
            observed.object_id().clone(),
            exact_revision,
        )?);
    }
    let pin = RefreshSnapshotPin::try_from_occurrences(pin_occurrences)?;
    io.validate_definition_occurrences(
        source,
        &candidate.current.observed.document,
        &contract_base_tables(contract),
        &connector_context,
    )?;
    let target_binding = captured.target.clone().ok_or_else(|| {
        PreparationError::user("MV incremental refresh lost its exact result storage")
    })?;
    validate_retained_target_identity(&target, &target_binding)?;
    let physical = target_binding.identity();
    let target = IcebergMvTarget {
        catalog: physical.catalog_name.as_str().to_owned(),
        namespace: physical.namespace.to_string(),
        table: physical.table.to_string(),
    };
    let target_schema_validation = crate::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        target_binding.planning_pin(),
        target_binding.metadata(),
        connector_context.clone(),
    )
    .map_err(PreparationError::from)?;
    let runtime_bindings = validate_projection_target(&projection, &target_schema_validation)?;
    if projection.publication().is_some() {
        crate::persistence::aggregate_bindings::validate_published_aggregate_contracts(
            projection.interpretation(),
            source.function_catalog(),
        )?;
    }
    // An incremental refresh of an aggregate view needs the same analyzed
    // aggregate facts a first refresh does: L says the view aggregates, and a
    // rewrite that cannot say which SQL call each aggregate identity belongs
    // to has nothing to maintain the state columns with.
    let aggregate = frozen_refresh_aggregate_analysis(
        io,
        source,
        &projection,
        canonical_query,
        &connector_context,
    )
    .await?;
    let rewrite = crate::domain::refresh::rewrite_context::freeze_refresh_rewrite_context_original(
        io,
        RefreshRewriteInputs {
            functions: source.function_catalog(),
            current_binding: &candidate.current.observed.document,
            rebuild_layout: None,
            connector_control: source.connector_control(),
            storage_observation: source.storage_observation(),
            connector_context: &connector_context,
            projection: Arc::new(projection),
            pin: &pin,
            state_baseline: &contract.state_baseline,
            target_binding: &target_binding,
            target_observation: &target_schema_validation,
            runtime_bindings: &runtime_bindings,
            join_analysis: novarocks_sql::planning::mv::extract_refresh_join_analysis(
                canonical_query,
            )?,
            aggregate,
        },
    )
    .await?;

    if !is_aggregate {
        let (decision, replacement) = choose_content_strategy(
            io,
            source,
            &rewrite,
            &target_binding,
            &connector_context,
            nonaggregate_admission.0,
            nonaggregate_admission.1,
            nonaggregate_admission.2,
            ComparisonWorkers::Wait,
        )
        .await?;
        let strategy = decision.strategy.clone();
        captured.strategy = Some(decision);
        if strategy == RefreshStrategy::MetadataOnly {
            return Ok(PreparedIncrementalRefreshWork::MetadataOnly);
        }
        if matches!(
            strategy,
            RefreshStrategy::FullReplace | RefreshStrategy::PartitionReplace
        ) {
            let removal = if let Some(proof) = replacement.as_ref() {
                let planning = target_binding.planning_pin();
                let context =
                    novarocks_query::preparation::request::context_for_planning_pin_typed(
                        planning,
                        connector_context.clone(),
                    )?;
                match io
                    .prepare_partition_removal(
                        planning.derive_document_storage_lease()?,
                        target_binding.metadata(),
                        &proof.target,
                        context,
                    )
                    .await
                {
                    Ok(removal) => Some((removal, proof.reads.clone())),
                    Err(error)
                        if error.kind()
                            == novarocks_connector_types::ConnectorErrorKind::Unsupported =>
                    {
                        captured
                            .strategy
                            .as_mut()
                            .expect("selected refresh strategy")
                            .strategy = RefreshStrategy::FullReplace;
                        None
                    }
                    Err(error) => return Err(error.into()),
                }
            } else {
                if strategy == RefreshStrategy::PartitionReplace {
                    return Err(
                        "MV partition replacement has no admitted source and target scope".into(),
                    );
                }
                None
            };
            let (rebuild, mut admitted) = prepare_coordinator_first_refresh_write(
                io,
                captured,
                source,
                current_catalog,
                current_database,
                FirstRefreshTargetFacts {
                    contract,
                    projection: installed,
                    canonical_query,
                    base_table_object_ids: &rewrite.pinned_objects_by_occurrence()?,
                    repartition_transition: None,
                    retained_repartition_target: None,
                    candidate,
                },
                attempt,
                observed_binding,
                connector_context,
            )
            .await?;
            if let Some((removal, overlays)) = removal {
                admitted.bind_partition_replace(removal)?;
                return Ok(PreparedIncrementalRefreshWork::PartitionReplace {
                    write: rebuild.into_partition_replace(),
                    admitted,
                    overlays,
                });
            }
            return Ok(PreparedIncrementalRefreshWork::FullRebuild(
                rebuild.into_full_overwrite(),
                admitted,
            ));
        }
        let mode = match strategy {
            RefreshStrategy::AppendOnly => MvIncrementalWriteMode::FastAppend,
            RefreshStrategy::ContentLocate(_) => MvIncrementalWriteMode::RowDelta,
            _ => unreachable!(
                "non-writing refresh strategies returned before change-stream preparation"
            ),
        };
        captured.rewrite = Some(Arc::clone(&rewrite));
        return prepare_canonical_incremental_write(
            io,
            source,
            &rewrite,
            candidate,
            &target_binding,
            target,
            contract,
            attempt,
            current_database,
            *target_snapshot_id,
            observed_binding,
            connector_context,
            mode,
            MvIncrementalRewriteEvidence::None,
        )
        .await;
    }

    captured.rewrite = Some(Arc::clone(&rewrite));
    if let Some((left_ref, right_ref)) = join_bases.as_ref() {
        let left_from = rewrite.previous_snapshot_id(left_ref)?;
        let right_from = rewrite.previous_snapshot_id(right_ref)?;
        let left_to = rewrite.pinned_snapshot_id(left_ref)?;
        let right_to = rewrite.pinned_snapshot_id(right_ref)?;
        let left_facts = project_occurrence_window_facts(
            io,
            source,
            &rewrite,
            left_ref,
            left_from,
            left_to,
            &connector_context,
        )?;
        let right_facts = project_occurrence_window_facts(
            io,
            source,
            &rewrite,
            right_ref,
            right_from,
            right_to,
            &connector_context,
        )?;
        let left_window = occurrence_window(&left_facts);
        let right_window = occurrence_window(&right_facts);
        let mut full_rebuild_reasons = Vec::new();
        for (side, base, window) in [
            ("left", left_ref, left_window),
            ("right", right_ref, right_window),
        ] {
            if let Err(reason) = window {
                full_rebuild_reasons.push(format!(
                    "{side} {}: {}",
                    base.display(),
                    not_incremental_reason_message(reason),
                ));
            }
        }
        if !full_rebuild_reasons.is_empty() {
            tracing::info!(
                target = %rewrite.target.fqn(),
                reasons = %full_rebuild_reasons.join("; "),
                "MV join refresh admission selected a distributed full-rebuild staging overwrite"
            );
            let (rebuild, admitted) = prepare_coordinator_first_refresh_write(
                io,
                captured,
                source,
                current_catalog,
                current_database,
                FirstRefreshTargetFacts {
                    contract,
                    projection: installed,
                    canonical_query,
                    base_table_object_ids: &rewrite.pinned_objects_by_occurrence()?,
                    repartition_transition: None,
                    retained_repartition_target: None,
                    candidate,
                },
                attempt,
                observed_binding,
                connector_context,
            )
            .await?;
            return Ok(PreparedIncrementalRefreshWork::FullRebuild(
                rebuild.into_full_overwrite(),
                admitted,
            ));
        }
        let left_window = left_window.expect("non-incremental left window returned above");
        let right_window = right_window.expect("non-incremental right window returned above");
        let branches = crate::domain::iceberg_join_branch::plan_join_delta_branches(
            &left_ref.table,
            &right_ref.table,
            crate::domain::iceberg_join_branch::SnapshotWindow {
                from: left_from,
                to: left_to,
            },
            crate::domain::iceberg_join_branch::SnapshotWindow {
                from: right_from,
                to: right_to,
            },
            matches!(left_window, OccurrenceWindow::Changed { .. }),
            matches!(right_window, OccurrenceWindow::Changed { .. }),
        );
        if branches.is_empty() {
            return Ok(PreparedIncrementalRefreshWork::MetadataOnly);
        }
        let join_mode = if is_aggregate {
            MvIncrementalJoinMode::Coalesce
        } else {
            select_join_incremental_execution_mode(
                left_window.negative_weight_possible(),
                right_window.negative_weight_possible(),
            )
        };
        let request = MvIncrementalWriteRequest::try_new(
            target.catalog.clone(),
            target.namespace.clone(),
            target.table.clone(),
            current_database.to_string(),
            *target_snapshot_id,
            observed_binding,
            target_binding.handle().clone(),
        )?;
        let admitted_publication = admit_nonaggregate_publication(
            io,
            &target_binding,
            rewrite.mv_definition.as_ref(),
            candidate,
            attempt,
            &connector_context,
        )
        .await?;
        let publication_intent = mv_refresh_publication_intent(
            io,
            source.connector_control(),
            &connector_context,
            attempt.publication_id,
            rewrite
                .mv_definition
                .source_revision()
                .target_object_id
                .clone(),
            *target_snapshot_id,
            &admitted_publication,
            MvRefreshPublicationTechnique::Incremental,
            &rewrite.pinned_snapshots_by_occurrence()?,
            &rewrite.pinned_objects_by_occurrence()?,
            baseline_previous_sources(&contract.state_baseline),
            definition_fingerprint.clone(),
            target.catalog.clone(),
            target.namespace.clone(),
            target.table.clone(),
        )
        .await?;
        let frozen_base_overlays = crate::execution::query_local_bindings::freeze_imv_base_query_local_overlays_from_captured_inputs_original(io,
            source.connector_control(),
            &connector_context,
            &rewrite,
        ).await?;
        let admitted_publication = AdmittedMvDataPublication::try_new(
            admitted_publication,
            &rewrite.exact_revisions_by_occurrence(),
        )?;
        return MvIncrementalWritePreparer::prepare(
            request,
            crate::execution::first_refresh_staging::frozen_logical_context_from_rewrite(
                &rewrite,
                contract.affected_partitions.clone(),
                Some(frozen_base_overlays),
            )?,
            match join_mode {
                MvIncrementalJoinMode::AppendOnly => MvIncrementalWriteMode::FastAppend,
                MvIncrementalJoinMode::Coalesce => MvIncrementalWriteMode::RowDelta,
            },
            if is_aggregate {
                MvIncrementalRewriteEvidence::JoinAggregate
            } else {
                MvIncrementalRewriteEvidence::None
            },
            MvIncrementalExecutionArtifact::JoinLogical {
                mode: match join_mode {
                    MvIncrementalJoinMode::AppendOnly => MvIncrementalJoinMode::AppendOnly,
                    MvIncrementalJoinMode::Coalesce => MvIncrementalJoinMode::Coalesce,
                },
            },
            publication_intent,
        )
        .map(|write| PreparedIncrementalRefreshWork::ChangeStream(write, admitted_publication))
        .map_err(PreparationError::from);
    }

    let mut loaded_bases = Vec::with_capacity(rewrite.base_refs.len());
    for base in rewrite.base_refs.iter() {
        let previous_snapshot_id = rewrite.previous_snapshot_id(base)?;
        let current_snapshot_id = rewrite.pinned_snapshot_id(base)?;
        let current_table_object_id = rewrite.pinned_table_object_id(base)?;
        let observed = io
            .schema(source, base.occurrence_id.get(), &connector_context)
            .await?;
        if observed.table_object_id() != &current_table_object_id {
            return Err(format!(
                "MV incremental refresh base table identity changed after planning for {}",
                base.display()
            )
            .into());
        }
        let window_facts = project_occurrence_window_facts(
            io,
            source,
            &rewrite,
            base,
            previous_snapshot_id,
            current_snapshot_id,
            &connector_context,
        )?;
        loaded_bases.push((
            base,
            current_snapshot_id,
            current_table_object_id,
            window_facts,
        ));
    }
    let changes = loaded_bases
        .iter()
        .map(
            |(base_ref, current_snapshot_id, current_table_object_id, window_facts)| {
                NonJoinBaseChange {
                    occurrence_id: base_ref.occurrence_id,
                    base_ref: &base_ref.table,
                    current_snapshot_id: *current_snapshot_id,
                    current_table_object_id,
                    window_facts: window_facts.clone(),
                }
            },
        )
        .collect::<Vec<_>>();
    let (mode, evidence) = match plan_non_join_incremental_changes(&changes)? {
        NonJoinIncrementalChangePlan::MetadataOnly(_) => {
            return Ok(PreparedIncrementalRefreshWork::MetadataOnly);
        }
        NonJoinIncrementalChangePlan::FullRebuild { reasons, .. } => {
            for reason in reasons {
                tracing::info!(
                    target = %rewrite.target.fqn(),
                    reason = %reason.log_message(),
                    "MV refresh SQL preparation selected a distributed full-rebuild staging overwrite"
                );
            }
            let (rebuild, admitted) = prepare_coordinator_first_refresh_write(
                io,
                captured,
                source,
                current_catalog,
                current_database,
                FirstRefreshTargetFacts {
                    contract,
                    projection: installed,
                    canonical_query,
                    base_table_object_ids: &rewrite.pinned_objects_by_occurrence()?,
                    repartition_transition: None,
                    retained_repartition_target: None,
                    candidate,
                },
                attempt,
                observed_binding,
                connector_context,
            )
            .await?;
            return Ok(PreparedIncrementalRefreshWork::FullRebuild(
                rebuild.into_full_overwrite(),
                admitted,
            ));
        }
        NonJoinIncrementalChangePlan::ChangeStream {
            negative_weight, ..
        } => {
            let mode = non_join_incremental_write_mode(
                is_aggregate,
                negative_weight == ConnectorChangeWindowNegativeWeight::Possible,
            );
            let evidence = if is_aggregate {
                if is_branch_union {
                    MvIncrementalRewriteEvidence::BranchUnionAggregate
                } else {
                    MvIncrementalRewriteEvidence::Aggregate
                }
            } else {
                MvIncrementalRewriteEvidence::None
            };
            (mode, evidence)
        }
    };
    prepare_canonical_incremental_write(
        io,
        source,
        &rewrite,
        candidate,
        &target_binding,
        target,
        contract,
        attempt,
        current_database,
        *target_snapshot_id,
        observed_binding,
        connector_context,
        mode,
        evidence,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each original plan, observation, and destination is explicit at write admission."
)]
async fn prepare_canonical_incremental_write(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    rewrite: &IcebergMvRewriteContext,
    candidate: &PlannedNonaggregateCandidate,
    target_binding: &MvTargetBinding,
    target: IcebergMvTarget,
    contract: &RefreshPlanContract,
    attempt: &MvRefreshAttemptIdentity,
    current_database: &str,
    target_snapshot_id: Option<i64>,
    observed_binding: LocalConnectorBindingKey,
    connector_context: ConnectorRequestContext,
    mode: MvIncrementalWriteMode,
    evidence: MvIncrementalRewriteEvidence,
) -> Result<PreparedIncrementalRefreshWork, PreparationError> {
    let RefreshStateBaseline::SnapshotBacked {
        definition_fingerprint,
        ..
    } = &contract.state_baseline;
    let request = MvIncrementalWriteRequest::try_new(
        target.catalog.clone(),
        target.namespace.clone(),
        target.table.clone(),
        current_database.to_string(),
        target_snapshot_id,
        observed_binding,
        target_binding.handle().clone(),
    )?;
    let admitted_publication = admit_nonaggregate_publication(
        io,
        target_binding,
        rewrite.mv_definition.as_ref(),
        candidate,
        attempt,
        &connector_context,
    )
    .await?;
    let publication_intent = mv_refresh_publication_intent(
        io,
        source.connector_control(),
        &connector_context,
        attempt.publication_id,
        rewrite
            .mv_definition
            .source_revision()
            .target_object_id
            .clone(),
        target_snapshot_id,
        &admitted_publication,
        MvRefreshPublicationTechnique::Incremental,
        &rewrite.pinned_snapshots_by_occurrence()?,
        &rewrite.pinned_objects_by_occurrence()?,
        baseline_previous_sources(&contract.state_baseline),
        definition_fingerprint.clone(),
        target.catalog.clone(),
        target.namespace.clone(),
        target.table.clone(),
    )
    .await?;
    let frozen_base_overlays = crate::execution::query_local_bindings::freeze_imv_base_query_local_overlays_from_captured_inputs_original(io,
        source.connector_control(),
        &connector_context,
        rewrite,
    ).await?;
    let admitted_publication = AdmittedMvDataPublication::try_new(
        admitted_publication,
        &rewrite.exact_revisions_by_occurrence(),
    )?;
    MvIncrementalWritePreparer::prepare(
        request,
        crate::execution::first_refresh_staging::frozen_logical_context_from_rewrite(
            rewrite,
            contract.affected_partitions.clone(),
            Some(frozen_base_overlays),
        )?,
        mode,
        evidence,
        MvIncrementalExecutionArtifact::CanonicalQuery,
        publication_intent,
    )
    .map(|write| PreparedIncrementalRefreshWork::ChangeStream(write, admitted_publication))
    .map_err(PreparationError::from)
}

fn aggregate_result_continuation(
    write: crate::aggregate_refresh::AggregateStateWrite,
    publication: crate::aggregate_refresh::AggregateResultPublication,
    baseline: &crate::aggregate_refresh::AggregateRefreshBaseline,
    committed_state: Option<i64>,
) -> Result<crate::aggregate_refresh::AggregateResultPublication, PreparationError> {
    use crate::aggregate_refresh::AggregateStateWrite;
    Ok(match (write, committed_state) {
        (AggregateStateWrite::Complete, None) => {
            return Err(PreparationError::user(
                "Aggregate state recomputation requires a committed snapshot",
            ));
        }
        (AggregateStateWrite::None, Some(_)) => {
            return Err(PreparationError::user(
                "Read-only aggregate state has no commit",
            ));
        }
        (AggregateStateWrite::Incremental, None) => baseline
            .effects(AggregateStateWrite::None, false, false)
            .map_err(|error| PreparationError::user(error.to_string()))?,
        _ => publication,
    })
}

fn result_read_window(
    publication: crate::aggregate_refresh::AggregateResultPublication,
    head: Option<i64>,
    committed: Option<i64>,
) -> Result<(Option<i64>, i64), PreparationError> {
    use crate::aggregate_refresh::AggregateResultPublication::*;
    match publication {
        ApplyChanges {
            from_state_snapshot,
        } if Some(from_state_snapshot) == head => {
            let to = committed
                .filter(|to| Some(*to) != head)
                .ok_or("Aggregate delta requires the confirmed next state snapshot")?;
            Ok((head, to))
        }
        Replace => Ok((
            None,
            committed
                .or(head)
                .ok_or("Aggregate result replacement has no exact state snapshot")?,
        )),
        _ => Err(PreparationError::user(
            "Aggregate state continuation requires exact result publication",
        )),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(novarocks_dev_controls)]
    #[test]
    fn direct_progress_and_empty_incremental_use_the_same_observed_state_head() {
        use crate::{
            aggregate_refresh::{
                AggregateRefreshBaseline, AggregateRefreshTarget,
                AggregateResultPublication as Publication, AggregateStateWrite as Write,
            },
            persistence::{
                aggregate_state::{
                    AggregateStateGeneration, AggregateStateHash, AggregateStateLayout,
                    AggregateStateLayoutReference, AggregateStateRecord, AggregateStateRelation,
                    AggregateStateUpdate, build_aggregate_state_layout_version,
                    build_aggregate_state_publication,
                },
                keyed_documents::{keyed_view_fixture, resolve_current_view_documents},
            },
        };
        use novarocks_connector_api::connector::{
            ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
            ConnectorAggregateStateObservation, ConnectorAggregateStateSnapshot, DocumentIdentity,
        };
        let (catalog, mut current, public) = keyed_view_fixture(Some(7), true);
        let observed = resolve_current_view_documents(current.clone(), catalog, &public).unwrap();
        let mut previous = observed.servable_publication().unwrap().clone();
        previous.state_snapshot = Some(6);
        let layout = build_aggregate_state_layout_version(&AggregateStateLayout {
            hash: AggregateStateHash::ExchangeV1,
            relation_id_field: 1,
            group_hash_field: 2,
            relations: vec![AggregateStateRelation {
                relation_id: 1,
                group_keys: Vec::new(),
                calls: Vec::new(),
                row_count_field: 3,
            }],
        })
        .unwrap();
        let record = AggregateStateRecord {
            generation: AggregateStateGeneration {
                reset_operation_id: None,
            },
            view_version_id: 1,
            operation: novarocks_connector_types::ConnectorMutationOperationId::from_bytes([2; 16]),
            update: AggregateStateUpdate::Complete,
            binding: DocumentIdentity::from_bytes([7; 32]),
            layout: AggregateStateLayoutReference::from_version(&layout).unwrap(),
            from: None,
            to: previous.inputs.clone(),
        };
        let state = build_aggregate_state_publication(&record, &layout).unwrap();
        current.versions.insert(layout.identity(), layout);
        let baseline = AggregateRefreshBaseline::observe(
            AggregateRefreshTarget::Published(&previous),
            &ConnectorAggregateStateObservation {
                current,
                head: ConnectorAggregateStateHead::Proven(ConnectorAggregateStateSnapshot {
                    snapshot_id: 6,
                    record: state.records[0].clone(),
                }),
                history: ConnectorAggregateStateHistory::Unchanged,
            },
        )
        .unwrap();
        let direct = baseline.effects(Write::None, false, true).unwrap();
        assert_eq!(direct, Publication::AdvanceProgress { state_snapshot: 7 });
        let incremental = baseline.effects(Write::Incremental, false, true).unwrap();
        assert_eq!(
            incremental,
            Publication::ApplyChanges {
                from_state_snapshot: 7
            }
        );
        assert_eq!(
            aggregate_result_continuation(Write::Incremental, incremental, &baseline, None)
                .unwrap(),
            direct
        );
        assert_eq!(
            aggregate_result_continuation(Write::Incremental, incremental, &baseline, Some(8))
                .unwrap(),
            incremental
        );
        assert_eq!(
            baseline.effects(Write::None, true, true).unwrap(),
            Publication::NoChange
        );
    }

    #[test]
    fn fallback_widths_combine_only_the_same_capture_and_keep_aliases() {
        use super::super::captured_sources::tests::{observed, planning_pin};
        use super::SourceWidths;
        use novarocks_connector_types::StatisticsMetric;
        use std::sync::Arc;
        let first = Arc::new(observed(planning_pin(7), 17));
        let separate = Arc::new(observed(planning_pin(7), 17));
        let width = |name: &'static str| StatisticsMetric::AverageSize {
            column: Arc::from(name),
        };
        let mut groups = Vec::new();
        SourceWidths::collect(&mut groups, first.clone(), 1, [width("a")].into());
        SourceWidths::collect(&mut groups, separate, 2, [width("c")].into());
        SourceWidths::collect(&mut groups, first, 3, [width("a"), width("b")].into());
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].occurrences, [1, 3]);
        assert_eq!(groups[0].metrics, [width("a"), width("b")].into());
        assert_eq!(groups[1].occurrences, [2]);
        assert_eq!(groups[1].metrics, [width("c")].into());
    }

    #[test]
    fn result_read_uses_the_observed_head_only_for_an_aligned_delta() {
        use crate::aggregate_refresh::AggregateResultPublication::*;
        let delta = ApplyChanges {
            from_state_snapshot: 6,
        };
        assert_eq!(
            result_read_window(delta, Some(6), Some(7)).unwrap(),
            (Some(6), 7)
        );
        assert!(result_read_window(delta, Some(5), Some(7)).is_err());
        assert!(result_read_window(delta, Some(6), None).is_err());
        assert_eq!(
            result_read_window(Replace, Some(6), Some(7)).unwrap(),
            (None, 7)
        );
        assert_eq!(
            result_read_window(Replace, Some(6), None).unwrap(),
            (None, 6)
        );
        assert!(result_read_window(Replace, None, None).is_err());
    }

    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorManagedPartitionTransform, ConnectorOperationControl,
    };
    use novarocks_connector_types::ConnectorError;

    /// Each candidate alone fits the limit. The second one still expires.
    #[tokio::test(start_paused = true)]
    async fn the_second_candidate_stops_at_the_limit_shared_with_the_first() {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query::{
            query_control::QueryApplicationControl,
            session_control::{QueryControlService, SessionIdentity},
        };
        use novarocks_query_admission::{AdmissionConfig, CancellationReason, PlanningTimeLimit};
        use novarocks_query_results::ResultWindowClass;
        use std::time::Duration;

        let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let deadlines = workload.clone();
        workload.admission.open();
        let owner = service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &workload.clone(),
                None,
                None,
                None,
                ResultWindowClass::Local,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        let limit = PlanningTimeLimit::new(Duration::from_millis(200), "200.00ms");
        owner.decision().freeze_planning_limit(limit.clone());
        let cancellation = owner.query_cancellation();
        let stopped = cancellation.clone();
        let cost = |cost| {
            let (deadlines, stopped) = (&deadlines, &stopped);
            async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                deadlines.expire_deadlines();
                assert_eq!(stopped.stop_token().is_stopped(), cost == 2.0);
                Ok(cost)
            }
        };
        let costs = [
            (RefreshStrategy::AppendOnly, cost(1.0)),
            (RefreshStrategy::FullReplace, cost(2.0)),
        ];
        assert!(cost_candidates(&cancellation, costs).await.is_err());
        assert_eq!(
            owner.cancellation().reason(),
            Some(CancellationReason::PlanningTimeExceeded { limit })
        );
        let _ = owner.protocol_fail();
    }

    struct Active;
    impl ConnectorOperationControl for Active {
        fn check_active(&self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    #[test]
    fn typed_repartition_binds_a_visible_physical_field_before_advancing() {
        let visible = ["id".into()].into_iter().collect();
        let physical = [("id".into(), 8), ("hidden_key".into(), 2)];
        let parse = |field: Option<&str>, _index| {
            novarocks_iceberg::table_properties::parse_table_partitioning_element(
                field.expect("non-NULL fixture field"),
                &Active,
            )
        };
        let fields = bind_property_repartition_fields(
            &[Some("bucket(id, 16)".into())],
            &visible,
            &physical,
            &Active,
            parse,
        )
        .unwrap();
        assert_eq!(fields[0].source_field_id(), 8);
        assert_eq!(fields[0].position(), 0);
        assert_eq!(
            fields[0].transform(),
            ConnectorManagedPartitionTransform::Bucket { buckets: 16 },
        );
        let error = bind_property_repartition_fields(
            &[Some("hidden_key".into()), Some("?".into())],
            &visible,
            &physical,
            &Active,
            parse,
        )
        .unwrap_err();
        assert!(error.to_string().contains("must be an output column"));
    }
}
