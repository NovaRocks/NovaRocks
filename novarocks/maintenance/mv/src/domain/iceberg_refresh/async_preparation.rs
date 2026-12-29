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

use super::*;
use crate::execution::refresh_preparation::async_facts::PreparationError as RefreshError;
use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo;
use crate::freshness::MvSourceMappings;
use crate::persistence::rebuild_classification::{
    BindingRefusal, CurrentBinding, DefinitionAnalysisFailure, RebuildEvidence,
    ReplacementEvidence, classify_current_binding,
};
use crate::refresh_strategy::{
    Equivalence, RefreshAction, RefreshFacts, RefreshReason, StateProgress,
};
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LocalConnectorBindingKey};
use novarocks_query::sql::session::registry::SessionPropertyInputs;
#[path = "private_aggregate_refresh.rs"]
pub(crate) mod private_aggregate_refresh;
#[path = "refresh_reset.rs"]
mod refresh_reset;
use private_aggregate_refresh::{
    AggregateScopedRepairEstimate, AggregateScopedRepairKind, PreparedAggregateScopedRepair,
    PreparedAppendOnlyAggregate, PrivateAggregateRefreshRequest, plan_private_aggregate_refresh,
};

/// Borrowed facts from the same retained refresh generation.
pub(crate) struct RefreshPlanningFacts<'a> {
    iceberg_target: &'a IcebergMvTarget,
    mv_definition: &'a MvKeyedDocumentProjection,
    current_binding: &'a BindingDocument,
    base_refs: &'a [TableIdentity],
    target_binding: &'a MvTargetBinding,
    target_observation: &'a MvSchemaValidationObservation,
    state_baseline: &'a RefreshStateBaseline,
}

/// Snapshot observations keyed by the original relation occurrences.
struct OccurrenceSnapshotWindow<'a> {
    bases: &'a [RefreshBaseRelationOccurrence],
    previous: &'a BTreeMap<SqlMvRelationOccurrenceId, i64>,
    current: &'a BTreeMap<SqlMvRelationOccurrenceId, Option<i64>>,
}

pub(crate) struct PlannedRequestedRefresh {
    pub(crate) plan: RefreshPlan,
    /// Original canonical syntax admitted against the retained source views.
    pub(crate) canonical_query: Arc<ast::Query>,
    pub(crate) target_binding: LocalConnectorBindingKey,
    pub(crate) storage_target: MvTargetBinding,
    pub(crate) full_overwrite: bool,
    pub(crate) refresh_start_ms: u64,
    pub(crate) can_incrementally_refresh: bool,

    /// The documents derived from this request's named Current. Private
    /// aggregate work retains the same proof in its own result plan.
    pub(crate) nonaggregate_definition: Option<MvKeyedDocumentProjection>,
    pub(crate) nonaggregate_candidate: Option<PlannedNonaggregateCandidate>,
    pub(crate) aggregate_state: Option<PlannedPrivateAggregateRefresh>,
}

pub(crate) struct PlannedPrivateAggregateRefresh {
    pub(crate) reason: RefreshReason,
    pub(crate) result: MvKeyedDocumentProjection,
    pub(crate) result_target: MvTargetBinding,
    pub(crate) result_schema: crate::persistence::runtime_bindings::MvExactTargetSchemaFacts,
    // The exact observation also belongs to progress-only work without a T write.
    pub(crate) state_target: Option<MvTargetBinding>,
    pub(crate) binding: crate::persistence::aggregate_state::AggregateStateBinding,
    pub(crate) observation: novarocks_connector_api::connector::ConnectorAggregateStateObservation,
    pub(crate) baseline: crate::aggregate_refresh::AggregateRefreshBaseline,
    pub(crate) replace_state_layout: bool,
    pub(crate) candidate: RefreshBindingCandidate,
    pub(crate) inputs: crate::persistence::publication_facts::MvPublicationInputs,
    pub(crate) source_baseline: RefreshStateBaseline,
    pub(crate) write: crate::aggregate_refresh::AggregateStateWrite,
    pub(crate) publication: crate::aggregate_refresh::AggregateResultPublication,
    pub(crate) scan_costs: Option<(Option<u128>, Option<u128>)>,
    pub(crate) partition_replace:
        Option<crate::execution::partition_replace::PreparedAggregatePartitionReplace>,
    pub(crate) partition_scan_bytes: Option<u128>,
    pub(crate) join_windows:
        Option<Vec<novarocks_sql::planning::mv::first_refresh::SqlMvPrivateAggregateSourceWindow>>,
    pub(crate) union_windows:
        Option<Vec<novarocks_sql::planning::mv::first_refresh::SqlMvPrivateAggregateBranchWindow>>,
    pub(crate) fan_in_windows:
        Option<Vec<novarocks_sql::planning::mv::first_refresh::SqlMvPrivateAggregateSourceWindow>>,
    pub(crate) join_distinct_repair:
        Option<Vec<novarocks_sql::planning::mv::first_refresh::SqlMvPrivateAggregateSourceWindow>>,
    pub(crate) scoped_repair: Option<PreparedAggregateScopedRepair>,
    pub(crate) append_only: Option<PreparedAppendOnlyAggregate>,
    pub(crate) scoped_repair_estimate:
        Option<(AggregateScopedRepairKind, AggregateScopedRepairEstimate)>,
}

impl PlannedPrivateAggregateRefresh {
    pub(crate) fn strategy_label(&self) -> &'static str {
        use crate::aggregate_refresh::{AggregateResultPublication, AggregateStateWrite};
        match self.publication {
            AggregateResultPublication::NoChange => "NoChange",
            AggregateResultPublication::AdvanceProgress { .. } => "MetadataOnly",
            _ => match self.write {
                AggregateStateWrite::None => "StateContinuation",
                AggregateStateWrite::Incremental if self.partition_replace.is_some() => {
                    "PartitionReplace"
                }
                AggregateStateWrite::Incremental if self.join_distinct_repair.is_some() => {
                    "AggregateScopedJoinDistinctRepair"
                }
                AggregateStateWrite::Incremental => self
                    .scoped_repair
                    .as_ref()
                    .map_or("AggregateIncremental", |repair| {
                        repair.kind.strategy_label()
                    }),
                AggregateStateWrite::Complete => "FullReplace",
            },
        }
    }
}

/// Every publication uses the current candidate. Only a rebuild discards From.
pub(crate) struct PlannedNonaggregateCandidate {
    pub(crate) current: Arc<RefreshBindingCandidate>,
    pub(crate) rebuild: bool,
}

pub(crate) struct RefreshBindingCandidate {
    pub(crate) policy_comparison: crate::refresh_strategy::PolicyComparison,
    pub(crate) shape_supported: bool,
    pub(crate) simple_scan: bool,
    pub(crate) restricted: bool,
    previous: Vec<novarocks_connector_types::ConnectorExactSemanticRevision>,
    query: Arc<ast::Query>,
    source_mappings: MvSourceMappings,
    pub(crate) mapping_changed: Option<u32>,
    pub(crate) public_view: crate::persistence::keyed_documents::MvPublicViewObservation,
    pub(crate) refresh_start_ms: u64,
    pub(crate) aggregate_sql_layout:
        Option<novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout>,
    pub(crate) aggregate_union_branches:
        Vec<novarocks_sql::planning::mv::SqlMvPersistenceUnionBranchFacts>,
    pub(crate) aggregate_partition_isolation:
        Option<novarocks_sql::planning::mv::SqlMvAggregatePartitionIsolation>,
    pub(crate) observed: crate::domain::persistence::source_bindings::MvObservedBinding,
    pub(crate) versions: crate::persistence::keyed_documents::MvKeyedVersions,
    pub(crate) interpretation: crate::persistence::codec::InterpretationDocument,
}

impl RefreshBindingCandidate {
    fn has_unknown_sources(&self) -> bool {
        self.observed
            .document
            .view
            .as_ref()
            .is_some_and(|view| !view.unknown_sources.is_empty())
    }

    /// Use the original binding observations first. Complete only histories
    /// which could still establish a replace-only window for every input.
    async fn equivalence(
        &self,
        io: &MvRefreshPreparationIo,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Equivalence, RefreshError> {
        use novarocks_connector_api::connector::ConnectorMvSourceWindow;
        let occurrences = &self.observed.document.occurrences;
        if occurrences.is_empty() || self.previous.len() != occurrences.len() {
            return Ok(Equivalence::NotProven);
        }
        let inventory = io.captured_sources();
        let mut missing = Vec::new();
        for (occurrence, from) in occurrences.iter().zip(&self.previous) {
            let source = inventory.occurrence(occurrence.occurrence_id)?;
            if from == &source.revision {
                continue;
            }
            let pin = &source.planning_pin;
            let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
                pin,
                context.clone(),
            )?;
            let metadata = source.read_observation();
            let evidence = pin
                .binding()
                .metadata()
                .mv_selected_source_window_evidence(
                    metadata,
                    from,
                    &source.revision,
                    source.connector_choice(),
                    &context,
                )?;
            if evidence.relation == ConnectorMvSourceWindow::Equivalent {
                continue;
            }
            if evidence.observed_change
                || !evidence.missing_body
                || source.completed.get().is_some()
            {
                return Ok(Equivalence::NotProven);
            }
            missing.push((source, from, context));
        }
        if !self.restricted && !missing.is_empty() {
            return Ok(Equivalence::MissingHistory);
        }
        for (source, from, context) in missing {
            let pin = &source.planning_pin;
            if source.completed.get().is_none() {
                let metadata = crate::domain::persistence::mapping::complete_observation(
                    pin,
                    &source.observed,
                    &context,
                )
                .await?;
                source.completed.get_or_init(|| metadata);
            }
            let evidence = pin
                .binding()
                .metadata()
                .mv_selected_source_window_evidence(
                    source.read_observation(),
                    from,
                    &source.revision,
                    source.connector_choice(),
                    &context,
                )?;
            if evidence.relation != ConnectorMvSourceWindow::Equivalent {
                return Ok(Equivalence::NotProven);
            }
        }
        Ok(Equivalence::Proven)
    }

    pub(crate) async fn action(
        &self,
        io: &MvRefreshPreparationIo,
        current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        forced: bool,
        unchanged_binding: bool,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<RefreshAction, RefreshError> {
        let mut policy = self.policy_comparison;
        policy.unknown |= self.has_unknown_sources();
        let mut facts = RefreshFacts {
            forced,
            first: current.is_before_first_view_publication(),
            unchanged: refresh_sources_unchanged(current, &self.observed),
            binding_changed: !unchanged_binding
                || refresh_view_version_changed(current, self.public_view.version.version_id),
            state: if current
                .versions
                .binding_document
                .active_state_layout()
                .is_some()
                && self.observed.document.active_state_layout().is_none()
            {
                StateProgress::Unsupported
            } else {
                StateProgress::Aligned
            },
            policy,
            usable_baseline: current.servable_publication().is_some(),
            shape_supported: self.shape_supported,
            source_capable: true,
            restricted: self.restricted,
            equivalence: Equivalence::NotProven,
        };
        if matches!(
            facts.decide(),
            RefreshAction::NeedWindow | RefreshAction::Complete(RefreshReason::UnsupportedShape)
        ) {
            facts.equivalence = self.equivalence(io, context).await?;
        }
        // A first real snapshot is not a delta from the empty relation.
        // Multi-source plans also compute their complete result with empty inputs.
        if facts.decide() == RefreshAction::NeedWindow {
            use novarocks_connector_types::ConnectorCanonicalReadPoint::Snapshot;
            if self
                .previous
                .iter()
                .any(|r| r.canonical_read_point() == Some(Snapshot(None)))
                || self
                    .observed
                    .revisions
                    .values()
                    .any(|r| r.canonical_read_point() == Some(Snapshot(None)))
            {
                return Ok(RefreshAction::Complete(
                    RefreshReason::ChangeWindowUnavailable,
                ));
            }
        }
        let action = facts.decide();
        if self.simple_scan && action == RefreshAction::NeedWindow {
            io.captured_sources().enable_append_scan();
        }
        Ok(action)
    }

    pub(crate) fn canonical_query(&self) -> &ast::Query {
        &self.query
    }
}

pub(crate) enum RefreshBindingObservation {
    Complete(Box<RefreshBindingCandidate>),
    ChangedOutput(crate::persistence::codec::BindingDigests),
    IncompatibleStorage {
        binding: crate::persistence::codec::BindingDigests,
        cause: Box<RefreshError>,
    },
}

impl RefreshBindingObservation {
    pub(crate) fn evidence(&self) -> ReplacementEvidence<RefreshError> {
        match self {
            Self::Complete(candidate) => {
                let mut evidence = RebuildEvidence::from(&candidate.versions);
                evidence.source_mappings = candidate.source_mappings.clone();
                ReplacementEvidence::Complete(evidence)
            }
            Self::ChangedOutput(binding) => ReplacementEvidence::ChangedOutput(*binding),
            Self::IncompatibleStorage { binding, cause } => {
                ReplacementEvidence::IncompatibleStorage {
                    binding: *binding,
                    cause: cause.as_ref().clone(),
                }
            }
        }
    }
}

fn stored_analysis_failure(error: RefreshError, view: &TableIdentity, sql: &str) -> RefreshError {
    use crate::domain::refresh::definition::{is_definition_failure, stored_analysis_error};
    if error.0.compile_control_error().is_none()
        && error.0.original_failure().is_none()
        && let Some(cause) = error.0.analyze_error().filter(|e| is_definition_failure(e))
    {
        let diagnostic = stored_analysis_error(view, sql, cause.clone()).into_definition_cause();
        return novarocks_sql::compiler::SqlCompileError::Analyze(diagnostic).into();
    }
    error
}

pub(crate) fn definition_analysis_failure(
    cause: &RefreshError,
) -> DefinitionAnalysisFailure<RefreshError> {
    if cause.0.compile_control_error().is_none()
        && cause
            .0
            .analyze_error()
            .is_some_and(crate::domain::refresh::definition::is_definition_failure)
    {
        DefinitionAnalysisFailure::Deterministic(cause.clone())
    } else {
        DefinitionAnalysisFailure::Transient(cause.clone())
    }
}

pub(crate) fn refresh_binding_error(refusal: BindingRefusal<RefreshError>) -> RefreshError {
    match refusal {
        BindingRefusal::Analysis(cause)
        | BindingRefusal::IncompatibleStorage(cause)
        | BindingRefusal::Transient(cause) => cause,
        BindingRefusal::ChangedOutput => novarocks_sql::compiler::SqlCompileError::Analyze(
            novarocks_sql::analyze_error::AnalyzeError::view_is_stale(
                "The analyzed materialized view output declaration changed",
                None,
            ),
        )
        .into(),
    }
}

/// Both REFRESH and EXPLAIN consume the same decision. Only the statement
/// boundary maps a rejected fixed output to VIEW_IS_STALE.
pub(crate) fn current_binding(
    current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    analyzed: &Result<RefreshBindingObservation, RefreshError>,
) -> Result<CurrentBinding, BindingRefusal<RefreshError>> {
    classify_current_binding(
        RebuildEvidence::from(&current.versions),
        analyzed
            .as_ref()
            .map(RefreshBindingObservation::evidence)
            .map_err(definition_analysis_failure),
    )
}

pub(crate) fn fresh_result(
    current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    candidate: &RefreshBindingCandidate,
    ordinary: bool,
    unchanged_binding: bool,
) -> bool {
    ordinary
        && unchanged_binding
        && candidate.policy_comparison.reusable()
        && !candidate.has_unknown_sources()
        && !refresh_view_version_changed(current, candidate.public_view.version.version_id)
        && refresh_sources_unchanged(current, &candidate.observed)
}

pub(crate) async fn prepare_refresh_binding_candidate(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    stored: &MvKeyedDocumentProjection,
    target: &MvTargetBinding,
    schema: &MvSchemaValidationObservation,
    repartition: bool,
    force_source: bool,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshBindingObservation, RefreshError> {
    use crate::domain::persistence::source_bindings::{
        MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
    };
    use crate::execution::refresh_preparation::pure_reader::capture_visible_refresh_analysis;
    use crate::persistence::{
        create_documents::{
            MvInterpretationFacts, build_mv_refresh_interpretation,
            build_mv_refresh_private_aggregate_interpretation,
        },
        keyed_documents::build_view_keyed_versions,
        storage_mapping::{build_storage_mapping, storage_mapping_requests},
    };

    let definition = stored.definition();
    let resolution = &definition.query.resolution;
    let identity = stored_mv_identity(stored);
    let query = read_stored_mv_query(&definition.query.effective_sql, &identity)
        .map_err(novarocks_sql::compiler::SqlCompileError::Analyze)?;
    let refresh_start_ms = io.refresh_start_ms().map_err(RefreshError::user)?;
    let definition_error =
        |error| stored_analysis_failure(error, &identity, &definition.query.effective_sql);
    let (analysis, bindings) = capture_visible_refresh_analysis(
        io,
        source,
        Some(&resolution.default_catalog),
        &resolution.default_namespace,
        &query,
        Some(stored.binding()),
        Some(target.require_public_view()?),
        context,
    )
    .await
    .map_err(definition_error)?;
    if repartition {
        crate::execution::refresh_preparation::pure_reader::validate_repartition_analysis(
            &analysis, context,
        )?;
    }
    let sql = analysis
        .refresh_input
        .create_persistence_facts()
        .map_err(|error| {
            definition_error(novarocks_sql::compiler::SqlCompileError::from(error).into())
        })?;
    let aggregate_partition_isolation = sql.aggregate_partition_isolation().cloned();
    let public = stored.public_view();
    let prior_view = stored
        .binding()
        .view
        .as_ref()
        .ok_or_else(|| RefreshError::user("Refresh binding has no view definition evidence"))?;
    let mut observed = observe_mv_view_binding(
        source.storage_observation(),
        &sql,
        &bindings,
        context.clone(),
        MvViewBindingInput {
            catalog: public.identity.catalog_name.as_str(),
            target: MvViewBindingTarget {
                view_uuid: Some(public.version.uuid),
                reset_operation_id: prior_view.reset_operation_id,
            },
        },
    )
    .map_err(|error| definition_error(error.into()))?;
    let policies = io.captured_sources().policies();
    let policy_comparison = if force_source {
        Default::default()
    } else {
        crate::domain::policy_sources::compare_policy_sources(
            stored.publication(),
            source.connector_control(),
            context,
            Some(io),
        )
        .await?
        .policy()
    };
    let policy_requires_full = !policy_comparison.reusable()
        || policies.as_ref().is_some_and(|p| {
            !p.simple_scan
                || p.freshness != crate::persistence::codec::keyed::PolicyFreshness::COMPARABLE
        });
    if let Some(view) = observed.document.view.as_mut() {
        view.policy_applied |= policies.as_ref().is_some_and(|p| p.applied);
    }
    let binding = observed.document.digests();
    if binding.outputs != stored.binding().digests().outputs {
        return Ok(RefreshBindingObservation::ChangedOutput(binding));
    }
    // Do not fetch history for new or already incompatible sources. The
    // provider's equivalence proof applies only to comparison, never to B.
    let (source_mappings, mapping_changed, previous, completed) =
        if let Some(publication) = stored.publication().filter(|_| !force_source) {
            let proof = crate::domain::persistence::mapping::compare_source_mappings(
                source.storage_observation(),
                stored.binding(),
                &publication.inputs,
                &observed,
                &sql,
                &bindings,
                context,
            )
            .await?;
            (proof.mappings, proof.changed, proof.from, proof.completed)
        } else {
            (
                MvSourceMappings::from_binding(&observed.document),
                None,
                Vec::new(),
                BTreeMap::new(),
            )
        };
    let exact = schema.exact_schema();
    let incompatible = |cause| RefreshBindingObservation::IncompatibleStorage {
        binding,
        cause: Box::new(cause),
    };
    let comparable = observed
        .document
        .view
        .as_ref()
        .is_none_or(|view| view.unknown_sources.is_empty());
    let aggregate_sql_layout = if comparable && stored.binding().aggregate_state.is_some() {
        let overflow = novarocks_sql::sql_mode::SqlMode::default().decimal_overflow_policy();
        analysis
            .refresh_input
            .aggregate_state_table_layout(overflow)
            .map_err(|error| {
                definition_error(novarocks_sql::compiler::SqlCompileError::from(error).into())
            })?
    } else {
        None
    };
    observed.document.aggregate_state = stored.binding().aggregate_state.clone();
    if aggregate_sql_layout.is_none()
        && let Some(state) = &mut observed.document.aggregate_state
    {
        state.layout = None;
    }
    let interpretation = if observed.document.aggregate_state.is_some() {
        build_mv_refresh_private_aggregate_interpretation(definition, &sql, exact)
    } else {
        let control =
            novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
                context,
            );
        let property = derive_fragment_property(&analysis, &control)?;
        let property = if !comparable || super::is_aggregate_identity(&property.identity) {
            analysis.refresh_input.full_property()?
        } else {
            property
        };
        build_mv_refresh_interpretation(
            MvInterpretationFacts {
                definition,
                sql_facts: &sql,
                source_observations: &observed.relations,
                runtime_layout: &stateless_mv_runtime_layout(),
                target_identity: &property.identity,
                apply_key_column_name: None,
                branch_column_name: None,
            },
            exact,
        )
    };
    let interpretation = match interpretation {
        Ok(interpretation) => interpretation,
        Err(message) => {
            return Ok(incompatible(
                ConnectorError::new(ConnectorErrorKind::Unsupported, message).into(),
            ));
        }
    };
    let requests = storage_mapping_requests(&sql, &interpretation)
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let mapped = match source
        .storage_observation()
        .observe_current_storage_mapping(
            target.planning_pin(),
            target.metadata(),
            &requests,
            context.clone(),
        ) {
        Ok(mapped) => mapped,
        Err(error) if error.kind() == ConnectorErrorKind::Unsupported => {
            return Ok(incompatible(error.into()));
        }
        Err(error) => return Err(error.into()),
    };
    if mapped.target_object != schema.exact_schema().object_id
        || mapped.target_version != schema.exact_schema().metadata_version
    {
        return Err(RefreshError::user(
            "MV mapping differs from the current target observation",
        ));
    }
    let mapping = build_storage_mapping(&sql, &requests, mapped.columns)
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let versions = build_view_keyed_versions(
        &interpretation,
        observed.document.clone(),
        mapping,
        stored
            .versions()
            .aggregate_layout
            .clone()
            .filter(|_| aggregate_sql_layout.is_some()),
    )
    .map_err(|error| RefreshError::user(error.to_string()))?;
    io.install_analyzed_refresh_sources(source, &sql, &bindings, &observed, context)
        .await?;
    for occurrence in &observed.document.occurrences {
        if let Some(metadata) = completed.get(&occurrence.occurrence_id) {
            let source = io.captured_sources().occurrence(occurrence.occurrence_id)?;
            source.completed.get_or_init(|| metadata.clone());
        }
    }
    io.captured_sources()
        .capture_views(bindings.freeze_statement_views().await?)?;
    Ok(RefreshBindingObservation::Complete(Box::new(
        RefreshBindingCandidate {
            policy_comparison,
            restricted: policies.is_some(),
            shape_supported: !analysis.refresh_input.full_only()
                && !analysis.refresh_input.may_evaluate_on_extra_rows()
                && (policies.is_none()
                    || analysis.refresh_input.simple_scan() && !policy_requires_full),
            simple_scan: analysis.refresh_input.simple_scan(),
            previous,
            query: Arc::new(query),
            source_mappings,
            mapping_changed,
            public_view: public.clone(),
            refresh_start_ms,
            aggregate_sql_layout,
            aggregate_union_branches: sql.union_branches().to_vec(),
            aggregate_partition_isolation,
            observed,
            versions,
            interpretation,
        },
    )))
}

pub(crate) async fn plan_iceberg_mv_refresh_with_connector_context(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    current_catalog: Option<&str>,
    current_database: &str,
    stmt: &MvRefreshRequest,
    target: MvTarget,
    full_sources: bool,
    session_properties: Option<&SessionPropertyInputs>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<PlannedRequestedRefresh, RefreshError> {
    let iceberg_target =
        resolve_refresh_target(current_catalog, current_database, &stmt.name_parts)
            .map_err(RefreshError::from)?;
    connector_context
        .original_operation_control()
        .check_active()
        .map_err(RefreshError::from)?;
    let (mut target_binding, mut observed_current) = io
        .named_mv_current(source, &iceberg_target, connector_context)
        .await?;
    let current_layout = crate::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        target_binding.planning_pin(),
        target_binding.metadata(),
        connector_context.clone(),
    )?;
    if refresh_reset::requires_result_reset(&observed_current, &current_layout)? {
        (target_binding, observed_current) = refresh_reset::reset_to_current_view(
            io,
            source,
            &target_binding,
            &observed_current,
            &iceberg_target,
            session_properties,
            connector_context,
        )
        .await?;
    }
    let aggregate_state = observed_current
        .root_aggregate_state_binding()
        .map_err(crate::execution::refresh_preparation::io_gate::document_error)?;
    let mv_definition = MvKeyedDocumentProjection::try_from_current(observed_current.clone())
        .map_err(crate::execution::refresh_preparation::io_gate::contract_error)
        .map_err(RefreshError::from)?;
    crate::domain::refresh::target::validate_target_snapshot_observed(
        &iceberg_target,
        &mv_definition,
        &target_binding,
        &observed_current,
    )
    .map_err(RefreshError::from)?;
    let lease = target_binding.planning_pin();
    let target_binding_key = LocalConnectorBindingKey {
        catalog_name: lease.binding().descriptor().catalog_name.clone(),
        incarnation: lease.binding().incarnation(),
    };
    let force_source = full_sources
        || crate::session_properties::refresh_requires_full(
            session_properties,
            lease.binding(),
            stmt.is_full(),
        )
        .map_err(|message| {
            RefreshError(MvApplicationError::new(
                MvApplicationErrorKind::Engine,
                message,
            ))
        })?;
    let ordinary_refresh = !force_source;
    let refresh_state_baseline = build_refresh_state_baseline(&mv_definition, &target_binding)?;
    let target_schema_observation = crate::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        target_binding.planning_pin(),
        target_binding.metadata(),
        connector_context.clone(),
    )?;
    if observed_current.view.metadata_version
        != target_schema_observation.exact_schema().metadata_version
        || observed_current.versions.binding.identity()
            != mv_definition.versions().binding.identity()
        || observed_current.publication_revision
            != mv_definition.source_revision().publication_revision
    {
        return Err(RefreshError(MvApplicationError::new(
            MvApplicationErrorKind::BindingInvalidated,
            "MV Current changed while capturing its refresh binding",
        )));
    }
    let analyzed = prepare_refresh_binding_candidate(
        io,
        source,
        &mv_definition,
        &target_binding,
        &target_schema_observation,
        full_sources,
        force_source,
        connector_context,
    )
    .await;
    let needs_rebuild = current_binding(&observed_current, &analyzed)
        .map_err(refresh_binding_error)?
        == CurrentBinding::FullRefresh;
    let RefreshBindingObservation::Complete(candidate) = analyzed? else {
        return Err(RefreshError::user(
            "MV refresh classification has no admitted storage layout",
        ));
    };
    if let Some(binding) = aggregate_state.filter(|_| candidate.aggregate_sql_layout.is_some()) {
        return plan_private_aggregate_refresh(
            io,
            source,
            PrivateAggregateRefreshRequest {
                target,
                target_binding,
                target_schema_observation,
                target_binding_key,
                mv_definition,
                observed_current,
                candidate,
                unchanged: !needs_rebuild,
                binding,
                result_baseline: refresh_state_baseline,
                force_source,
                ordinary_refresh,
            },
            connector_context,
        )
        .await;
    }
    let candidate: Arc<RefreshBindingCandidate> = Arc::from(candidate);

    let action = candidate
        .action(
            io,
            &observed_current,
            force_source,
            !needs_rebuild,
            connector_context,
        )
        .await?;
    let can_incrementally_refresh = action == RefreshAction::NeedWindow;
    let full_overwrite = matches!(action, RefreshAction::Complete(reason) if reason != RefreshReason::FirstRefresh || force_source);
    let full_statement = full_overwrite.then(|| {
        let mut full = stmt.clone();
        full.mode = crate::domain::application::MvRefreshRequestMode::Full;
        full
    });
    let stmt = full_statement.as_ref().unwrap_or(stmt);
    let no_change = action == RefreshAction::Skip;
    let advance = action == RefreshAction::Advance;
    if needs_rebuild {
        io.capture_refresh_sources(
            source,
            &candidate.observed.document,
            &refresh_state_baseline,
            true,
            connector_context,
        )
        .await?;
        let sources = io.captured_sources();
        let mut bases = Vec::new();
        let mut snapshots = BTreeMap::new();
        for occurrence in &candidate.observed.document.occurrences {
            let table = occurrence_table(occurrence);
            let occurrence_id =
                novarocks_sql::compiler::SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
            snapshots.insert(
                occurrence_id,
                sources.occurrence(occurrence_id.get())?.snapshot,
            );
            bases.push(RefreshBaseRelationOccurrence {
                occurrence_id,
                table,
            });
        }
        let mut baseline = refresh_state_baseline;
        let RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } = &mut baseline;
        previous_sources.clear();
        return Ok(PlannedRequestedRefresh {
            plan: build_iceberg_refresh_plan(
                &mv_definition,
                target,
                stmt,
                current_catalog,
                current_database,
                &bases,
                snapshots,
                ExecutableRefreshDecision::FirstRefresh,
                baseline,
                crate::domain::model::AffectedTargetPartitions::not_derived("MV binding rebuild"),
            ),
            canonical_query: Arc::clone(&candidate.query),
            refresh_start_ms: candidate.refresh_start_ms,
            target_binding: target_binding_key,
            storage_target: target_binding.clone(),
            full_overwrite: true,
            can_incrementally_refresh: false,
            nonaggregate_definition: Some(mv_definition),
            aggregate_state: None,
            nonaggregate_candidate: Some(PlannedNonaggregateCandidate {
                current: candidate,
                rebuild: true,
            }),
        });
    }
    if !no_change && !advance {
        io.capture_refresh_sources(
            source,
            &candidate.observed.document,
            &refresh_state_baseline,
            !can_incrementally_refresh,
            connector_context,
        )
        .await?;
    }
    let current_binding = &candidate.observed.document;
    let base_refs = definition_base_refs(current_binding)?;
    let canonical_select_query = Arc::clone(&candidate.query);
    let finish = |plan| PlannedRequestedRefresh {
        plan,
        canonical_query: Arc::clone(&canonical_select_query),
        refresh_start_ms: candidate.refresh_start_ms,
        target_binding: target_binding_key.clone(),
        storage_target: target_binding.clone(),
        full_overwrite,
        can_incrementally_refresh,
        nonaggregate_definition: Some(mv_definition.clone()),
        nonaggregate_candidate: Some(PlannedNonaggregateCandidate {
            current: Arc::clone(&candidate),
            rebuild: false,
        }),
        aggregate_state: None,
    };
    if !can_incrementally_refresh {
        let sources = io.captured_sources();
        let mut bases = Vec::new();
        let mut snapshots = BTreeMap::new();
        for occurrence in &candidate.observed.document.occurrences {
            let table = occurrence_table(occurrence);
            let occurrence_id =
                novarocks_sql::compiler::SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
            snapshots.insert(
                occurrence_id,
                sources.occurrence(occurrence_id.get())?.snapshot,
            );
            bases.push(RefreshBaseRelationOccurrence {
                occurrence_id,
                table,
            });
        }
        return Ok(finish(build_iceberg_refresh_plan(
            &mv_definition,
            target,
            stmt,
            current_catalog,
            current_database,
            &bases,
            snapshots,
            if no_change {
                ExecutableRefreshDecision::NoChange
            } else if advance {
                ExecutableRefreshDecision::MetadataOnly
            } else {
                ExecutableRefreshDecision::FirstRefresh
            },
            refresh_state_baseline,
            noop_affected_partitions(target_binding.partition()),
        )));
    }
    // Driver dispatch: plan-side dispatch is capability-driven, matching the
    // execute path. The capabilities come from L plus the exact target
    // observation L was validated against, never from a persisted contract.
    let runtime_bindings = validate_projection_target(&mv_definition, &target_schema_observation)
        .map_err(RefreshError::from)?;
    validate_published_refresh_aggregate_contracts(
        source.function_catalog(),
        &mv_definition,
        stmt.is_full(),
    )?;
    let caps = RefreshCapabilities::from_canonical_facts(
        mv_definition.interpretation(),
        &runtime_bindings,
        current_binding.occurrences.len(),
        definition_has_join(&canonical_select_query),
    )
    .map_err(RefreshError::from)?;
    let is_join = matches!(caps.snapshot_policy, BaseSnapshotPolicy::JoinPair);
    match (caps.has_agg_state, &caps.snapshot_policy, &caps.identity) {
        // UNION ALL of projection/filter branches.
        (false, BaseSnapshotPolicy::AllBasesRequired, _) => {
            // The query's own branch count; L's branch interpretations are the
            // persisted counterpart the per-base validator compares it against.
            let branch_count = union_branch_count(&canonical_select_query) as usize;
            return plan_iceberg_union_projection_mv_refresh(
                io,
                source,
                RefreshPlanningFacts {
                    iceberg_target: &iceberg_target,
                    mv_definition: &mv_definition,
                    current_binding,
                    base_refs: &base_refs,
                    target_binding: &target_binding,
                    target_observation: &target_schema_observation,
                    state_baseline: &refresh_state_baseline,
                },
                target,
                stmt,
                branch_count,
                connector_context,
            )
            .await
            .map(finish);
        }
        // Aggregate shapes: single-base, fan-in, branch-union, and join
        // aggregate all route through the aggregate planner, which selects the
        // per-shape plan by capability. The branch-union sub-path sources its
        // branch count + first-branch aggregate calls from the focused extractor
        // (not the union classifier), so composed branches are supported.
        (true, _, _) => {
            return plan_iceberg_aggregate_mv_refresh(
                io,
                source,
                RefreshPlanningFacts {
                    iceberg_target: &iceberg_target,
                    mv_definition: &mv_definition,
                    current_binding,
                    base_refs: &base_refs,
                    target_binding: &target_binding,
                    target_observation: &target_schema_observation,
                    state_baseline: &refresh_state_baseline,
                },
                target,
                stmt,
                current_catalog,
                current_database,
                &caps,
                &canonical_select_query,
                connector_context,
            )
            .await
            .map(finish);
        }
        // Join / single-base projection-filter: fall through to the inline
        // paths below.
        (false, BaseSnapshotPolicy::JoinPair, _) | (false, BaseSnapshotPolicy::SingleBase, _) => {}
    }
    if is_join {
        // The join projection/filter plan path resolves left/right from D's own
        // effective SQL. There is no persisted join lineage and no contract
        // version to compare: the canonical documents carry their own revisions
        // and were already verified when the projection was reconstructed.
        let occurrences = definition_occurrences_for_base_refs(current_binding, &base_refs)
            .map_err(RefreshError::from)?;
        let base_occurrences =
            base_relation_occurrences(current_binding, &base_refs).map_err(RefreshError::from)?;
        let (left_occurrence, right_occurrence) = join_base_refs_for_definition(
            &mv_definition,
            &canonical_select_query,
            &base_occurrences,
        )
        .map_err(RefreshError::from)?;
        let left_refresh = io
            .current_base(
                source,
                left_occurrence.occurrence_id.get(),
                connector_context,
            )
            .await
            .map_err(RefreshError::from)?;
        let right_refresh = io
            .current_base(
                source,
                right_occurrence.occurrence_id.get(),
                connector_context,
            )
            .await
            .map_err(RefreshError::from)?;
        let left_observation = io
            .schema(
                source,
                left_occurrence.occurrence_id.get(),
                connector_context,
            )
            .await?;
        let right_observation = io
            .schema(
                source,
                right_occurrence.occurrence_id.get(),
                connector_context,
            )
            .await?;
        // The join validator demands D occurrence order, which is not the
        // join's own left/right order, so the observations are re-paired with
        // their occurrences rather than with the join sides. By occurrence, not
        // by table: in a self-join both sides read the same table.
        let bases = occurrences
            .iter()
            .copied()
            .map(|occurrence| {
                if occurrence.occurrence_id == left_occurrence.occurrence_id.get() {
                    Ok((occurrence, &left_observation))
                } else if occurrence.occurrence_id == right_occurrence.occurrence_id.get() {
                    Ok((occurrence, &right_observation))
                } else {
                    Err(RefreshError::user(format!(
                        "iceberg join MV D occurrence {} is neither join side",
                        occurrence.occurrence_id
                    )))
                }
            })
            .collect::<Result<Vec<_>, RefreshError>>()?;
        let renames = validate_join_schema_contract(
            &mv_definition,
            current_binding,
            &bases,
            &target_schema_observation,
        )
        .map_err(RefreshError::from)?;
        require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;
        let left_current = left_refresh.current_snapshot_id();
        let right_current = right_refresh.current_snapshot_id();
        // Each side is pinned as the occurrence it is. A join of one table
        // with itself has two occurrences of one name, and keying by name
        // would let the second side overwrite the first.
        let mut snapshot_pins = BTreeMap::new();
        snapshot_pins.insert(left_occurrence.occurrence_id, left_current);
        snapshot_pins.insert(right_occurrence.occurrence_id, right_current);
        let mut current_snapshots = BTreeMap::new();
        current_snapshots.insert(left_occurrence.occurrence_id, left_current);
        current_snapshots.insert(right_occurrence.occurrence_id, right_current);
        let previous = previous_refresh_locators(
            io,
            &refresh_state_baseline,
            source.connector_control(),
            connector_context,
        )
        .await?;
        let previous_snapshots = &previous.snapshots;
        let refresh_label = format!(
            "iceberg join MV {}.{}.{}",
            iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
        );
        let refresh_statuses = base_snapshot_statuses_for_plan(
            &base_occurrences,
            previous_snapshots,
            &current_snapshots,
        );
        let decision = decide_requested_refresh_plan(
            &RefreshPlanningInput {
                snapshot_policy: BaseSnapshotPolicy::JoinPair,
                base_snapshots: &refresh_statuses,
                label: &refresh_label,
            },
            stmt.is_full(),
        )
        .map_err(RefreshError::from)?;
        let has_previous = base_occurrences
            .iter()
            .any(|base| previous_snapshots.contains_key(&base.occurrence_id));
        if has_previous {
            for base in &base_occurrences {
                let named = base.display();
                if previous_snapshots.contains_key(&base.occurrence_id)
                    && current_snapshots
                        .get(&base.occurrence_id)
                        .copied()
                        .flatten()
                        .is_none()
                {
                    return Err(RefreshError::user(format!(
                        "cannot refresh iceberg join materialized view {}.{}.{}: previously-refreshed base snapshot for {} is no longer reachable",
                        iceberg_target.catalog,
                        iceberg_target.namespace,
                        iceberg_target.table,
                        named
                    )));
                }
            }
            for base in &base_occurrences {
                let named = base.display();
                previous_snapshots
                    .get(&base.occurrence_id)
                    .copied()
                    .ok_or_else(|| {
                        RefreshError::user(format!(
                            "iceberg join MV {}.{}.{} has partial previous refresh snapshots; recreate the MV",
                            iceberg_target.catalog,
                            iceberg_target.namespace,
                            iceberg_target.table
                        ))
                    })?;
                current_snapshots
                    .get(&base.occurrence_id)
                    .copied()
                    .flatten()
                    .ok_or_else(|| {
                        RefreshError::user(format!(
                            "cannot refresh iceberg join materialized view {}.{}.{}: previously-refreshed base snapshot for {} is no longer reachable",
                            iceberg_target.catalog,
                            iceberg_target.namespace,
                            iceberg_target.table,
                            named
                        ))
                    })?;
            }
        }
        let affected_partitions = unknown_join_affected_partitions();
        log_planned_iceberg_mv_affected_partitions(&iceberg_target, &affected_partitions);
        return Ok(finish(RefreshPlan {
            contract: RefreshPlanContract {
                identity: mv_definition.identity(),
                target,
                storage_engine: MvStorageEngine::Iceberg,
                decision: decision.refresh,
                state_baseline: refresh_state_baseline.clone(),
                base_refs: base_occurrences.clone(),
                snapshot_pins,
                affected_partitions,
            },
        }));
    }
    // The capability dispatch above (has_agg=false, SingleBase, non-join) routes only
    // single-base projection/filter MVs to this point. No classify guard needed.
    let [base_ref] = base_refs.as_slice() else {
        return Err(RefreshError::user(
            "iceberg materialized view refresh requires exactly one base table reference",
        ));
    };
    let occurrences = definition_occurrences_for_base_refs(current_binding, &base_refs)
        .map_err(RefreshError::from)?;
    let [occurrence] = occurrences.as_slice() else {
        return Err(RefreshError::user(
            "iceberg materialized view refresh requires exactly one D relation occurrence",
        ));
    };
    let base_occurrences =
        base_relation_occurrences(current_binding, &base_refs).map_err(RefreshError::from)?;
    let [base_occurrence] = base_occurrences.as_slice() else {
        return Err(RefreshError::user(
            "iceberg materialized view refresh requires exactly one base relation occurrence",
        ));
    };
    let current_snapshot_id_before_pin = io
        .current_base(
            source,
            base_occurrence.occurrence_id.get(),
            connector_context,
        )
        .await
        .map_err(RefreshError::from)?
        .current_snapshot_id();
    let previous = previous_refresh_locators(
        io,
        &refresh_state_baseline,
        source.connector_control(),
        connector_context,
    )
    .await?;
    let previous_snapshot_id = previous
        .snapshots
        .get(&base_occurrence.occurrence_id)
        .copied();
    let refresh_label = format!(
        "iceberg materialized view {}.{}.{}",
        iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
    );
    let base_observation = io
        .schema(
            source,
            base_occurrence.occurrence_id.get(),
            connector_context,
        )
        .await?;
    let renames = validate_schema_contract(
        &mv_definition,
        current_binding,
        occurrence,
        &base_observation,
        &target_schema_observation,
    )
    .map_err(RefreshError::from)?;
    require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;
    let current_snapshot_id = current_snapshot_id_before_pin;

    let refresh_statuses = [base_snapshot_status_for_refresh(
        base_occurrence,
        previous_snapshot_id,
        current_snapshot_id,
    )];
    let decision = decide_requested_refresh_plan(
        &RefreshPlanningInput {
            snapshot_policy: BaseSnapshotPolicy::SingleBase,
            base_snapshots: &refresh_statuses,
            label: &refresh_label,
        },
        stmt.is_full(),
    )
    .map_err(RefreshError::from)?;
    let mode = decision.mode();
    let mut snapshot_pins = BTreeMap::new();
    snapshot_pins.insert(base_occurrence.occurrence_id, current_snapshot_id);
    let affected_partitions = plan_aggregate_mv_affected_partitions(
        io,
        source,
        connector_context,
        base_occurrence,
        &refresh_state_baseline,
        &mv_definition,
        target_binding.partition(),
        mode,
        previous_snapshot_id,
        current_snapshot_id,
    )
    .await?;
    log_planned_iceberg_mv_affected_partitions(&iceberg_target, &affected_partitions);
    Ok(finish(RefreshPlan {
        contract: RefreshPlanContract {
            identity: mv_definition.identity(),
            target,
            storage_engine: MvStorageEngine::Iceberg,
            decision: decision.refresh,
            state_baseline: refresh_state_baseline,
            base_refs: base_occurrences.clone(),
            snapshot_pins,
            affected_partitions,
        },
    }))
}

pub(crate) fn refresh_view_version_changed(
    current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    current_version: i32,
) -> bool {
    current
        .publication
        .as_ref()
        .and_then(|publication| publication.refresh_state.as_ref())
        .is_some_and(|state| state.view_version_id != current_version)
}

pub(crate) fn refresh_sources_unchanged(
    current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    observed: &crate::domain::persistence::source_bindings::MvObservedBinding,
) -> bool {
    use crate::persistence::exact_revision::restore_exact_query_revision;

    current.servable_publication().is_some_and(|publication| {
        publication.inputs.len() == observed.revisions.len()
            && publication.inputs.iter().all(|input| {
                let current = observed.revisions.get(&input.relation_occurrence_id);
                restore_exact_query_revision(&input.object_id, &input.native_data_version)
                    .is_ok_and(|published| current == Some(&published))
            })
    })
}

pub(crate) async fn plan_iceberg_union_projection_mv_refresh(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    facts: RefreshPlanningFacts<'_>,
    target: MvTarget,
    stmt: &MvRefreshRequest,
    branch_count: usize,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshPlan, RefreshError> {
    let RefreshPlanningFacts {
        iceberg_target,
        mv_definition,
        current_binding,
        base_refs,
        target_binding,
        target_observation,
        state_baseline,
    } = facts;
    // The resolved bases ARE D's occurrences, in D's own order; the retired
    // contract base set that used to be compared here no longer exists.
    let occurrences = definition_occurrences_for_base_refs(current_binding, base_refs)
        .map_err(RefreshError::from)?;
    let base_occurrences =
        base_relation_occurrences(current_binding, base_refs).map_err(RefreshError::from)?;

    let mut current_snapshots = BTreeMap::new();
    let mut current_table_object_ids = BTreeMap::new();
    let mut snapshot_pins = BTreeMap::new();
    for (occurrence, base) in occurrences.iter().copied().zip(&base_occurrences) {
        let base_ref = &base.table;
        let refresh = io
            .current_base(source, base.occurrence_id.get(), connector_context)
            .await
            .map_err(RefreshError::from)?;
        let base_observation = io
            .schema(source, base.occurrence_id.get(), connector_context)
            .await?;
        validate_union_projection_schema_contract_for_base(
            iceberg_target,
            mv_definition,
            current_binding,
            branch_count,
            occurrence,
            &base_observation,
            target_observation,
        )
        .map_err(RefreshError::from)?;
        let current = refresh.current_snapshot_id();
        snapshot_pins.insert(base.occurrence_id, current);
        current_snapshots.insert(base.occurrence_id, current);
        current_table_object_ids.insert(base.occurrence_id, refresh.object_id().clone());
    }

    let previous = previous_refresh_locators(
        io,
        state_baseline,
        source.connector_control(),
        connector_context,
    )
    .await?;
    let previous_snapshots = &previous.snapshots;
    let previous_table_object_ids = &previous.table_object_ids;
    let has_previous_snapshots = base_occurrences
        .iter()
        .any(|base| previous_snapshots.contains_key(&base.occurrence_id));
    let has_previous_table_object_ids = base_occurrences
        .iter()
        .any(|base| previous_table_object_ids.contains_key(&base.occurrence_id));
    let has_previous = has_previous_snapshots || has_previous_table_object_ids;
    let all_previous_snapshots = base_occurrences
        .iter()
        .all(|base| previous_snapshots.contains_key(&base.occurrence_id));
    let all_previous_table_object_ids = base_occurrences
        .iter()
        .all(|base| previous_table_object_ids.contains_key(&base.occurrence_id));

    if has_previous && (!all_previous_snapshots || !all_previous_table_object_ids) {
        return Err(RefreshError::user(format!(
            "iceberg UNION ALL projection/filter MV {}.{}.{} has partial previous refresh metadata; recreate the MV",
            iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
        )));
    }
    let refresh_label = format!(
        "iceberg UNION ALL projection/filter MV {}.{}.{}",
        iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
    );
    let refresh_statuses =
        base_snapshot_statuses_for_plan(&base_occurrences, previous_snapshots, &current_snapshots);
    let decision = decide_requested_refresh_plan(
        &RefreshPlanningInput {
            snapshot_policy: BaseSnapshotPolicy::AllBasesRequired,
            base_snapshots: &refresh_statuses,
            label: &refresh_label,
        },
        stmt.is_full(),
    )
    .map_err(RefreshError::from)?;
    let mode = decision.mode();
    if has_previous {
        for base in &base_occurrences {
            let named = base.display();
            if let Some(previous_object_id) = previous_table_object_ids.get(&base.occurrence_id) {
                let current_object_id = current_table_object_ids
                    .get(&base.occurrence_id)
                    .ok_or_else(|| {
                        RefreshError::user(format!(
                            "refresh observation missing object ID for base {named} (this should not happen)"
                        ))
                    })?;
                if previous_object_id != current_object_id {
                    return Err(RefreshError::user(format!(
                        "iceberg MV base table identity changed for {named}; incremental refresh is unsafe, rebuild or recreate the MV"
                    )));
                }
            }
            previous_snapshots
                .get(&base.occurrence_id)
                .copied()
                .ok_or_else(|| {
                    RefreshError::user(format!(
                        "iceberg UNION ALL projection/filter MV {}.{}.{} has partial previous refresh metadata; recreate the MV",
                        iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
                    ))
                })?;
            current_snapshots
                .get(&base.occurrence_id)
                .copied()
                .flatten()
                .ok_or_else(|| {
                    RefreshError::user(format!(
                        "cannot refresh iceberg UNION ALL projection/filter MV {}.{}.{}: previously-refreshed base snapshot for {} is no longer reachable",
                        iceberg_target.catalog,
                        iceberg_target.namespace,
                        iceberg_target.table,
                        named
                    ))
                })?;
        }
    }

    let affected_partitions = plan_multi_base_affected_partitions_original(
        io,
        source,
        state_baseline,
        connector_context,
        mv_definition,
        target_binding.partition(),
        mode,
        OccurrenceSnapshotWindow {
            bases: &base_occurrences,
            previous: previous_snapshots,
            current: &current_snapshots,
        },
        "UNION ALL MV affected partition planning",
    )
    .await?;
    log_planned_iceberg_mv_affected_partitions(iceberg_target, &affected_partitions);
    Ok(RefreshPlan {
        contract: RefreshPlanContract {
            identity: mv_definition.identity(),
            target,
            storage_engine: MvStorageEngine::Iceberg,
            decision: decision.refresh,
            state_baseline: state_baseline.clone(),
            base_refs: base_occurrences.clone(),
            snapshot_pins,
            affected_partitions,
        },
    })
}

pub(crate) async fn plan_iceberg_all_bases_aggregate_mv_refresh(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    facts: RefreshPlanningFacts<'_>,
    target: MvTarget,
    stmt: &MvRefreshRequest,
    current_catalog: Option<&str>,
    current_database: &str,
    caps: &RefreshCapabilities,
    canonical_select_query: &ast::Query,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshPlan, RefreshError> {
    let RefreshPlanningFacts {
        iceberg_target,
        mv_definition,
        current_binding,
        base_refs,
        target_binding,
        target_observation,
        state_baseline,
    } = facts;
    // The branch-union variant validates the branch count (off the AST, so a
    // composed branch union is supported) + the resolved base-ref set; the
    // fan-in variant validates the resolved base-ref set directly (the resolved
    // bases ARE the fan-in base set now that the classifier is retired).
    let is_branch_union = matches!(caps.identity, RefreshIdentity::BranchScoped(_));
    let is_composed_join_aggregate =
        !is_branch_union && !from_clause_is_fan_in_union(canonical_select_query);
    let occurrences = definition_occurrences_for_base_refs(current_binding, base_refs)
        .map_err(RefreshError::from)?;
    if is_branch_union {
        let branch_count = union_branch_count(canonical_select_query) as usize;
        validate_branch_union_contract(
            iceberg_target,
            mv_definition,
            branch_count,
            target_observation,
        )
        .map_err(RefreshError::from)?;
        // Nothing more to check about the bases here: whether they correspond
        // one-for-one to D's occurrences is settled by
        // `definition_occurrences_for_base_refs` above, and each one is checked
        // against the persisted schema contract per occurrence below. Both
        // paths used to also require the bases to be distinct by table name,
        // which was never the invariant -- a union whose branches read one
        // table twice is two occurrences of it, not a duplicate.
    } else if is_composed_join_aggregate {
        validate_composed_aggregate_fallback_query(canonical_select_query)
            .map_err(RefreshError::from)?;
    }
    let base_occurrences =
        base_relation_occurrences(current_binding, base_refs).map_err(RefreshError::from)?;
    let mut current_snapshots = BTreeMap::new();
    let mut snapshot_pins = BTreeMap::new();
    for (occurrence, base) in occurrences.iter().copied().zip(&base_occurrences) {
        let base_ref = &base.table;
        let refresh = io
            .current_base(source, base.occurrence_id.get(), connector_context)
            .await
            .map_err(RefreshError::from)?;
        let base_observation = io
            .schema(source, base.occurrence_id.get(), connector_context)
            .await?;
        let renames = validate_aggregate_schema_contract_for_base(
            mv_definition,
            occurrence,
            &base_observation,
            target_observation,
        )
        .map_err(RefreshError::from)?;
        require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;
        let current = refresh.current_snapshot_id();
        current_snapshots.insert(base.occurrence_id, current);
        snapshot_pins.insert(base.occurrence_id, current);
    }
    let previous = previous_refresh_locators(
        io,
        state_baseline,
        source.connector_control(),
        connector_context,
    )
    .await?;
    let previous_snapshots = &previous.snapshots;
    let refresh_kind_label = if is_branch_union {
        "branch UNION ALL aggregate"
    } else if is_composed_join_aggregate {
        "composed join aggregate"
    } else {
        "aggregate-over-UNION-ALL"
    };
    let refresh_label = format!(
        "iceberg {refresh_kind_label} MV {}.{}.{}",
        iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
    );
    let refresh_statuses =
        base_snapshot_statuses_for_plan(&base_occurrences, previous_snapshots, &current_snapshots);
    let decision = decide_requested_refresh_plan(
        &RefreshPlanningInput {
            snapshot_policy: BaseSnapshotPolicy::AllBasesRequired,
            base_snapshots: &refresh_statuses,
            label: &refresh_label,
        },
        stmt.is_full(),
    )
    .map_err(RefreshError::from)?;
    let mode = decision.mode();
    let has_previous = base_occurrences
        .iter()
        .any(|base| previous_snapshots.contains_key(&base.occurrence_id));
    if has_previous {
        for base in &base_occurrences {
            let named = base.display();
            previous_snapshots
                .get(&base.occurrence_id)
                .copied()
                .ok_or_else(|| {
                    RefreshError::user(format!(
                        "iceberg {refresh_kind_label} MV {}.{}.{} has partial previous refresh snapshots; recreate the MV",
                        iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
                    ))
                })?;
            current_snapshots
                .get(&base.occurrence_id)
                .copied()
                .flatten()
                .ok_or_else(|| {
                    RefreshError::user(format!(
                        "cannot refresh iceberg {refresh_kind_label} MV {}.{}.{}: previously-refreshed base snapshot for {} is no longer reachable",
                        iceberg_target.catalog,
                        iceberg_target.namespace,
                        iceberg_target.table,
                        named
                    ))
                })?;
        }
    }
    let affected_partition_context =
        format!("iceberg {refresh_kind_label} MV affected partition planning");
    let affected_partitions = plan_multi_base_affected_partitions_original(
        io,
        source,
        state_baseline,
        connector_context,
        mv_definition,
        target_binding.partition(),
        mode,
        OccurrenceSnapshotWindow {
            bases: &base_occurrences,
            previous: previous_snapshots,
            current: &current_snapshots,
        },
        &affected_partition_context,
    )
    .await?;
    log_planned_iceberg_mv_affected_partitions(iceberg_target, &affected_partitions);
    Ok(build_iceberg_refresh_plan(
        mv_definition,
        target,
        stmt,
        current_catalog,
        current_database,
        &base_occurrences,
        snapshot_pins,
        decision.refresh,
        state_baseline.clone(),
        affected_partitions,
    ))
}

pub(crate) async fn plan_iceberg_aggregate_mv_refresh(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    facts: RefreshPlanningFacts<'_>,
    target: MvTarget,
    stmt: &MvRefreshRequest,
    current_catalog: Option<&str>,
    current_database: &str,
    caps: &RefreshCapabilities,
    canonical_select_query: &ast::Query,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshPlan, RefreshError> {
    let RefreshPlanningFacts {
        iceberg_target,
        mv_definition,
        current_binding,
        base_refs,
        target_binding,
        target_observation,
        state_baseline,
    } = facts;
    // L is the only aggregate authority; there is no persisted contract version
    // to compare against any more.
    validate_aggregate_schema_contract_metadata(iceberg_target, mv_definition)
        .map_err(RefreshError::from)?;
    // Aggregate plan dispatch (Phase 3 / B2): selected by capability.
    //   SingleBase                 -> single-base aggregate
    //   AllBasesRequired           -> fan-in (GroupRowId) or branch-union
    //                                 (BranchScoped), gated on the row identity
    //   JoinPair -> join aggregate
    match &caps.snapshot_policy {
        BaseSnapshotPolicy::SingleBase | BaseSnapshotPolicy::AllBasesRequired => {
            // AllBasesRequired (fan-in `GroupRowId` / branch-union
            // `BranchScoped`) is planned by a dedicated helper (I2) mirroring
            // the execute-side `refresh_fan_in_aggregate_iceberg_mv` fold.
            if matches!(caps.snapshot_policy, BaseSnapshotPolicy::AllBasesRequired) {
                return plan_iceberg_all_bases_aggregate_mv_refresh(
                    io,
                    source,
                    RefreshPlanningFacts {
                        iceberg_target,
                        mv_definition,
                        current_binding,
                        base_refs,
                        target_binding,
                        target_observation,
                        state_baseline,
                    },
                    target,
                    stmt,
                    current_catalog,
                    current_database,
                    caps,
                    canonical_select_query,
                    connector_context,
                )
                .await;
            }
            let [base_ref] = base_refs else {
                return Err(RefreshError::user(
                    "iceberg aggregate materialized view refresh requires exactly one base table reference",
                ));
            };
            let occurrences = definition_occurrences_for_base_refs(current_binding, base_refs)
                .map_err(RefreshError::from)?;
            let [occurrence] = occurrences.as_slice() else {
                return Err(RefreshError::user(
                    "iceberg aggregate materialized view refresh requires exactly one D relation occurrence",
                ));
            };
            let base_occurrences = base_relation_occurrences(current_binding, base_refs)
                .map_err(RefreshError::from)?;
            let [base_occurrence] = base_occurrences.as_slice() else {
                return Err(RefreshError::user(
                    "iceberg aggregate materialized view refresh requires exactly one base relation occurrence",
                ));
            };
            let refresh = io
                .current_base(
                    source,
                    base_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await
                .map_err(RefreshError::from)?;
            let base_observation = io
                .schema(
                    source,
                    base_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await?;
            let renames = validate_schema_contract(
                mv_definition,
                current_binding,
                occurrence,
                &base_observation,
                target_observation,
            )
            .map_err(RefreshError::from)?;
            require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;
            let current = refresh.current_snapshot_id();
            let previous_locators = previous_refresh_locators(
                io,
                state_baseline,
                source.connector_control(),
                connector_context,
            )
            .await?;
            let previous = previous_locators
                .snapshots
                .get(&base_occurrence.occurrence_id)
                .copied();
            let refresh_label = format!(
                "iceberg aggregate materialized view {}.{}.{}",
                iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
            );
            let refresh_statuses = [base_snapshot_status_for_refresh(
                base_occurrence,
                previous,
                current,
            )];
            let decision = decide_requested_refresh_plan(
                &RefreshPlanningInput {
                    snapshot_policy: BaseSnapshotPolicy::SingleBase,
                    base_snapshots: &refresh_statuses,
                    label: &refresh_label,
                },
                stmt.is_full(),
            )
            .map_err(RefreshError::from)?;
            let mode = decision.mode();
            let mut snapshot_pins = BTreeMap::new();
            snapshot_pins.insert(base_occurrence.occurrence_id, current);
            let affected_partitions = plan_aggregate_mv_affected_partitions(
                io,
                source,
                connector_context,
                base_occurrence,
                state_baseline,
                mv_definition,
                target_binding.partition(),
                mode,
                previous,
                current,
            )
            .await?;
            log_planned_iceberg_mv_affected_partitions(iceberg_target, &affected_partitions);
            Ok(build_iceberg_refresh_plan(
                mv_definition,
                target,
                stmt,
                current_catalog,
                current_database,
                &base_occurrences,
                snapshot_pins,
                decision.refresh,
                state_baseline.clone(),
                affected_partitions,
            ))
        }
        BaseSnapshotPolicy::JoinPair => {
            // The join-aggregate plan resolves left/right from D's own effective
            // SQL (FROM-side only); the join ON keys are never read by the plan
            // path.
            let occurrences = definition_occurrences_for_base_refs(current_binding, base_refs)
                .map_err(RefreshError::from)?;
            let base_occurrences = base_relation_occurrences(current_binding, base_refs)
                .map_err(RefreshError::from)?;
            let (left_occurrence, right_occurrence) = join_base_refs_for_definition(
                mv_definition,
                canonical_select_query,
                &base_occurrences,
            )
            .map_err(RefreshError::from)?;
            let left_refresh = io
                .current_base(
                    source,
                    left_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await
                .map_err(RefreshError::from)?;
            let right_refresh = io
                .current_base(
                    source,
                    right_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await
                .map_err(RefreshError::from)?;
            let left_observation = io
                .schema(
                    source,
                    left_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await?;
            let right_observation = io
                .schema(
                    source,
                    right_occurrence.occurrence_id.get(),
                    connector_context,
                )
                .await?;
            // The join validator demands D occurrence order, which is not the
            // join's own left/right order, so the observations are re-paired
            // with their occurrences rather than with the join sides. By
            // occurrence, not by table: in a self-join both sides read the
            // same table.
            let bases = occurrences
                .iter()
                .copied()
                .map(|occurrence| {
                    if occurrence.occurrence_id == left_occurrence.occurrence_id.get() {
                        Ok((occurrence, &left_observation))
                    } else if occurrence.occurrence_id == right_occurrence.occurrence_id.get() {
                        Ok((occurrence, &right_observation))
                    } else {
                        Err(RefreshError::user(format!(
                            "iceberg join aggregate MV D occurrence {} is neither join side",
                            occurrence.occurrence_id
                        )))
                    }
                })
                .collect::<Result<Vec<_>, RefreshError>>()?;
            let renames = validate_join_schema_contract(
                mv_definition,
                current_binding,
                &bases,
                target_observation,
            )
            .map_err(RefreshError::from)?;
            require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;

            let mut snapshot_pins = BTreeMap::new();
            let mut current_snapshots = BTreeMap::new();
            current_snapshots.insert(
                left_occurrence.occurrence_id,
                left_refresh.current_snapshot_id(),
            );
            current_snapshots.insert(
                right_occurrence.occurrence_id,
                right_refresh.current_snapshot_id(),
            );
            for base in &base_occurrences {
                snapshot_pins.insert(
                    base.occurrence_id,
                    current_snapshots
                        .get(&base.occurrence_id)
                        .copied()
                        .flatten(),
                );
            }
            let previous_locators = previous_refresh_locators(
                io,
                state_baseline,
                source.connector_control(),
                connector_context,
            )
            .await?;
            let previous_snapshots = &previous_locators.snapshots;
            let refresh_label = format!(
                "iceberg join aggregate MV {}.{}.{}",
                iceberg_target.catalog, iceberg_target.namespace, iceberg_target.table
            );
            let refresh_statuses = base_snapshot_statuses_for_plan(
                &base_occurrences,
                previous_snapshots,
                &current_snapshots,
            );
            let decision = decide_requested_refresh_plan(
                &RefreshPlanningInput {
                    snapshot_policy: BaseSnapshotPolicy::JoinPair,
                    base_snapshots: &refresh_statuses,
                    label: &refresh_label,
                },
                stmt.is_full(),
            )
            .map_err(RefreshError::from)?;
            let has_previous = base_occurrences
                .iter()
                .any(|base| previous_snapshots.contains_key(&base.occurrence_id));
            if has_previous {
                for base in &base_occurrences {
                    let named = base.display();
                    previous_snapshots
                        .get(&base.occurrence_id)
                        .copied()
                        .ok_or_else(|| {
                            RefreshError::user(format!(
                                "iceberg join aggregate MV {}.{}.{} has partial previous refresh snapshots; recreate the MV",
                                iceberg_target.catalog,
                                iceberg_target.namespace,
                                iceberg_target.table
                            ))
                        })?;
                    current_snapshots
                        .get(&base.occurrence_id)
                        .copied()
                        .flatten()
                        .ok_or_else(|| {
                            RefreshError::user(format!(
                                "cannot refresh iceberg join aggregate MV {}.{}.{}: previously-refreshed base snapshot for {} is no longer reachable",
                                iceberg_target.catalog,
                                iceberg_target.namespace,
                                iceberg_target.table,
                                named
                            ))
                        })?;
                }
            }
            let affected_partitions = unknown_join_affected_partitions();
            log_planned_iceberg_mv_affected_partitions(iceberg_target, &affected_partitions);
            Ok(build_iceberg_refresh_plan(
                mv_definition,
                target,
                stmt,
                current_catalog,
                current_database,
                &base_occurrences,
                snapshot_pins,
                decision.refresh,
                state_baseline.clone(),
                affected_partitions,
            ))
        }
    }
}

/// Validate the original predecessor after its source pins and saved name
/// context have been captured, including decisions that would reuse its data
/// without executing a new query.
fn validate_published_refresh_aggregate_contracts(
    functions: &novarocks_functions::EngineFunctionCatalog,
    projection: &MvKeyedDocumentProjection,
    full: bool,
) -> Result<(), RefreshError> {
    if projection.publication().is_some() && !full {
        crate::persistence::aggregate_bindings::validate_published_aggregate_contracts(
            projection.interpretation(),
            functions,
        )
        .map_err(RefreshError::user)?;
    }
    Ok(())
}

/// Read-only policy projection over the already captured source/target facts.
/// It performs no target reload, management recovery, publication or split opening.
pub(crate) async fn captured_refresh_decision_original(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    projection: &MvKeyedDocumentProjection,
    current_binding: &BindingDocument,
    bindings: &crate::persistence::runtime_bindings::MvRuntimeBindings,
    baseline: &RefreshStateBaseline,
    query: &novarocks_sql_parser::ast::Query,
    full: bool,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ExecutableRefreshDecision, RefreshError> {
    validate_published_refresh_aggregate_contracts(source.function_catalog(), projection, full)?;
    let refs = definition_base_refs(current_binding)?;
    let bases = base_relation_occurrences(current_binding, &refs)?;
    let previous =
        previous_refresh_locators(io, baseline, source.connector_control(), context).await?;
    let mut current = BTreeMap::new();
    for base in &bases {
        current.insert(
            base.occurrence_id,
            io.current_base(source, base.occurrence_id.get(), context)
                .await?
                .current_snapshot_id(),
        );
    }
    let caps = RefreshCapabilities::from_canonical_facts(
        projection.interpretation(),
        bindings,
        current_binding.occurrences.len(),
        definition_has_join(query),
    )?;
    let statuses = base_snapshot_statuses_for_plan(&bases, &previous.snapshots, &current);
    Ok(decide_requested_refresh_plan(
        &RefreshPlanningInput {
            snapshot_policy: caps.snapshot_policy,
            base_snapshots: &statuses,
            label: "EXPLAIN REFRESH MATERIALIZED VIEW",
        },
        full,
    )?
    .refresh)
}

async fn previous_refresh_locators(
    io: &MvRefreshPreparationIo,
    baseline: &RefreshStateBaseline,
    connector_control: &dyn ConnectorControlRegistry,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<PreviousRefreshLocators, RefreshError> {
    let previous_sources = match baseline {
        RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } => previous_sources.as_slice(),
    };
    let predecessors = crate::domain::refresh::planning::baseline_predecessors_original(
        io,
        previous_sources,
        connector_control,
        connector_context,
    )
    .await?;
    Ok(PreviousRefreshLocators {
        snapshots: predecessors.snapshots,
        table_object_ids: predecessors.table_object_ids,
    })
}

pub(crate) async fn plan_aggregate_mv_affected_partitions(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    base: &RefreshBaseRelationOccurrence,
    state_baseline: &RefreshStateBaseline,
    projection: &MvKeyedDocumentProjection,
    target_partition: &mv_schema::MvPartitionContract,
    mode: RefreshMode,
    previous_snapshot_id: Option<i64>,
    current_snapshot_id: Option<i64>,
) -> Result<crate::domain::model::AffectedTargetPartitions, RefreshError> {
    use crate::domain::model::AffectedTargetPartitions;
    match mode {
        RefreshMode::Noop => Ok(noop_affected_partitions(target_partition)),
        RefreshMode::Incremental => {
            let previous = previous_snapshot_id
                .ok_or("incremental partition planning has no From snapshot")?;
            let current =
                current_snapshot_id.ok_or("incremental partition planning has no To snapshot")?;
            plan_prepared_base_partitions(
                io,
                source,
                connector_context,
                base,
                state_baseline,
                projection,
                target_partition,
                previous,
                current,
            )
            .await
        }
        RefreshMode::Full | RefreshMode::Rebuild => {
            if is_unpartitioned_mv_target(target_partition) {
                return Ok(AffectedTargetPartitions::Unpartitioned);
            }
            crate::domain::partition::planner::plan_affected_partitions(
                &crate::domain::partition::planner::AffectedPartitionPlanInput {
                    projection,
                    source_occurrence_id: base.occurrence_id.get(),
                    target_partition,
                    prepared_source: None,
                    direct_output_sources: None,
                },
            )
            .map_err(Into::into)
        }
    }
}

async fn plan_prepared_base_partitions(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    base: &RefreshBaseRelationOccurrence,
    baseline: &RefreshStateBaseline,
    projection: &MvKeyedDocumentProjection,
    target_partition: &mv_schema::MvPartitionContract,
    previous: i64,
    current: i64,
) -> Result<crate::domain::model::AffectedTargetPartitions, RefreshError> {
    let revision =
        crate::domain::refresh::planning::baseline_revision_for_occurrence(baseline, base)?;
    let captured = io.captured_sources().occurrence(base.occurrence_id.get())?;
    if captured.snapshot != Some(current) {
        return Err("partition planning To differs from its original pin".into());
    }
    let receipt = captured
        .receipt(Some(revision))
        .ok_or("partition planning has no original typed window")?;
    let novarocks_connector_types::ConnectorReadSourceSelection::ChangeWindow(window) =
        receipt.request().selection()
    else {
        return Err("partition planning cannot use a snapshot as a window".into());
    };
    if window.from_snapshot_id() != previous || window.to_snapshot_id() != current {
        return Err(
            "partition planning numeric window differs from its exact prepared source".into(),
        );
    }
    let observation = io.schema(source, base.occurrence_id.get(), context).await?;
    let captured_sources = io.captured_sources();
    crate::domain::partition::planner::plan_affected_partitions(
        &crate::domain::partition::planner::AffectedPartitionPlanInput {
            projection,
            source_occurrence_id: base.occurrence_id.get(),
            target_partition,
            direct_output_sources: captured_sources.direct_output_sources(),
            prepared_source: Some(crate::domain::partition::planner::PreparedPartitionSource {
                receipt: &receipt,
                planning: &captured.planning_pin,
                schema: &observation,
            }),
        },
    )
    .map_err(Into::into)
}

async fn plan_multi_base_affected_partitions_original(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    baseline: &RefreshStateBaseline,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    projection: &MvKeyedDocumentProjection,
    target_partition: &mv_schema::MvPartitionContract,
    mode: RefreshMode,
    window: OccurrenceSnapshotWindow<'_>,
    context: &str,
) -> Result<crate::domain::model::AffectedTargetPartitions, RefreshError> {
    use crate::domain::model::AffectedTargetPartitions;
    let OccurrenceSnapshotWindow {
        bases,
        previous,
        current,
    } = window;
    match mode {
        RefreshMode::Noop => Ok(noop_affected_partitions(target_partition)),
        RefreshMode::Full | RefreshMode::Rebuild => {
            if is_unpartitioned_mv_target(target_partition) {
                Ok(AffectedTargetPartitions::Unpartitioned)
            } else {
                Ok(AffectedTargetPartitions::not_derived(format!(
                    "{context}: full refresh affected partition planning is not implemented"
                )))
            }
        }
        RefreshMode::Incremental => {
            let mut results = Vec::with_capacity(bases.len());
            for base in bases {
                let previous = previous
                    .get(&base.occurrence_id)
                    .copied()
                    .ok_or("incremental partition planning has no From snapshot")?;
                let current = current
                    .get(&base.occurrence_id)
                    .copied()
                    .flatten()
                    .ok_or("incremental partition planning has no To snapshot")?;
                let result = plan_prepared_base_partitions(
                    io,
                    source,
                    connector_context,
                    base,
                    baseline,
                    projection,
                    target_partition,
                    previous,
                    current,
                )
                .await?;
                let stop = matches!(result, AffectedTargetPartitions::NotDerived { .. });
                results.push((base.display(), result));
                if stop {
                    break;
                }
            }
            Ok(merge_affected_partition_results(context, results))
        }
    }
}

/// The original document observation runs outside the pure reader's CPU turn.
pub(crate) async fn validate_target_snapshot_original(
    io: &MvRefreshPreparationIo,
    target: &IcebergMvTarget,
    definition: &MvKeyedDocumentProjection,
    binding: &crate::domain::refresh::target_binding::MvTargetBinding,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), RefreshError> {
    let documents = binding.planning_pin().derive_document_storage_lease()?;
    let request = crate::domain::staged_create::keyed_request(
        &documents,
        binding.identity().clone(),
        definition.source_revision().target_object_id.clone(),
        context.clone(),
    );
    let public = binding
        .public_view()
        .ok_or_else(|| RefreshError::user("MV lost its original public view"))?;
    let observed = io.observe_current(&documents, request, public).await?;
    crate::domain::refresh::target::validate_target_snapshot_observed(
        target, definition, binding, &observed,
    )
    .map_err(Into::into)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod partition_planning_tests {
    use super::*;
    use crate::domain::test_admission::KeyedProjectionFixture as ProjectionFixture;
    use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationServices;
    use mv_schema::{MvPartitionContract, MvPartitionFieldContract, MvPartitionTransformContract};
    use novarocks_connector_api::connector::{ConnectorControlResolver, ConnectorRequestContext};
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::internal_result_cpu::InternalResultCpuOwner;
    use novarocks_query::io_admission::MetadataIoAdmission;
    use novarocks_query::wake::StatusIntakeWake;
    use novarocks_query::{cancellation::QueryCancellationView, cpu::CoordinatorCpuExecutorConfig};
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_resource_api::stop::StopSource;
    use std::{
        future::{Future, poll_fn},
        num::NonZeroUsize,
        task::Poll,
        time::{Duration, Instant},
    };

    #[derive(Debug)]
    struct Wake;
    impl StatusIntakeWake for Wake {
        fn wake(&self) {}
    }

    async fn component_watchdog<F: std::future::Future>(future: F) -> F::Output {
        tokio::time::timeout(std::time::Duration::from_secs(5), future)
            .await
            .expect("original component watchdog")
    }

    fn base_ref(table: &str) -> TableIdentity {
        TableIdentity {
            catalog: "ice".to_string(),
            namespace: "db".to_string(),
            table: table.to_string(),
        }
    }

    /// The MV target's partitioning is the connector's own typed observation,
    /// carried by the exact target binding. The retired schema contract used to
    /// keep a second copy; it is gone.
    fn identity_partition() -> MvPartitionContract {
        MvPartitionContract {
            target_spec_id: 7,
            fields: vec![MvPartitionFieldContract {
                partition_field_id: 100,
                partition_field_name: "id".to_string(),
                source_target_field_id: 10,
                source_column_name: "id".to_string(),
                transform: MvPartitionTransformContract::Identity,
            }],
        }
    }

    fn projection() -> MvKeyedDocumentProjection {
        ProjectionFixture::new(
            crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(11),
        )
        .build()
        .expect("fixture projection")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unchanged_partition_bases_require_the_original_exact_window_preparation() {
        let projection = projection();
        let partition = identity_partition();
        let base_refs = vec![
            RefreshBaseRelationOccurrence {
                occurrence_id: SqlMvRelationOccurrenceId::new(0),
                table: base_ref("left"),
            },
            RefreshBaseRelationOccurrence {
                occurrence_id: SqlMvRelationOccurrenceId::new(1),
                table: base_ref("right"),
            },
        ];
        let previous_snapshots = BTreeMap::from([
            (SqlMvRelationOccurrenceId::new(0), 11_i64),
            (SqlMvRelationOccurrenceId::new(1), 22_i64),
        ]);
        let current_snapshots = BTreeMap::from([
            (SqlMvRelationOccurrenceId::new(0), Some(11_i64)),
            (SqlMvRelationOccurrenceId::new(1), Some(22_i64)),
        ]);

        let mut control = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 8,
                ..AdmissionConfig::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();

        let mut cpu = InternalResultCpuOwner::try_new(
            CoordinatorCpuExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
            &mut control,
        )
        .unwrap();
        control.admission.open();
        let root = control.test_query();
        let scope = root.statement.clone();
        let io = MetadataIoAdmission::for_original_source(&root.statement, Vec::new()).unwrap();
        component_watchdog(poll_fn(|cx| {
            if io.poll_progress(&root.statement, cx).unwrap() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;
        let capacity = io.root_capacity().unwrap();
        let window = capacity.try_window_alias().unwrap();
        let stop = StopSource::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(io.clone());
        let cancellation = QueryCancellationView::governed(scope.cancellation(), None);
        let gate = Arc::new(MvRefreshPreparationIo::new(
            MvRefreshPreparationServices {
                workers: novarocks_query::statement_workers::testkit::statement_workers(1),
                view_owners: Default::default(),
                cpu: cpu.runtime(),
                scope: scope.clone(),
                window: window.clone(),
                cancellation,
                runtime: tokio::runtime::Handle::current(),
                wake: Arc::new(Wake),
            },
            io.original_result_scope(&context).unwrap(),
        ));
        let source_revision = projection.source_revision();
        let instance = source_revision.target.catalog_name.clone();
        let binding =
            novarocks_catalog::test_support::test_control_binding_for(instance.clone(), 8)
                .with_catalog_properties(crate::domain::test_admission::catalog_properties(
                    &instance,
                ))
                .unwrap();
        let host = Arc::new(novarocks_catalog::ConnectorControlHost::new());
        novarocks_catalog::test_support::register_binding(&host, binding).unwrap();
        let planning = host.acquire_current(&instance).unwrap();
        let ports = {
            let trc_catalog =
                Arc::new(novarocks_catalog::query_catalog::new_query_catalog_service());
            let trc_controls = host.clone();
            let trc_system_relations = std::sync::Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed declaration fixture"),
            );
            let sealed = crate::test_functions::identity_only();
            IcebergMvCorePorts::new(
                Arc::new(sealed.metadata().clone()),
                trc_catalog.clone(),
                None,
                trc_controls.clone(),
                host.clone(),
                Default::default(),
                Arc::new(novarocks_connector_api::connector::UnavailableMvStorageObservationPort),
                novarocks_query::preparation::testing::test_constant_policy(),
                Arc::new(novarocks_query::view::QueryViewService::new()),
                trc_system_relations,
                sealed,
            )
        };
        // Equal numeric IDs cannot replace the original exact source/window preparation.
        let baseline = RefreshStateBaseline::SnapshotBacked {
            previous_sources: Vec::new(),
            target_snapshot_id: projection.publication_snapshot(),
            target_table_uuid: "unchanged-partition-target".to_string(),
            definition_fingerprint: mv_definition_fingerprint(
                &projection.definition().query.effective_sql,
            ),
        };
        let planned = {
            let mut future = std::pin::pin!(plan_multi_base_affected_partitions_original(
                &gate,
                &ports,
                &baseline,
                &context,
                &projection,
                &partition,
                RefreshMode::Incremental,
                OccurrenceSnapshotWindow {
                    bases: &base_refs,
                    previous: &previous_snapshots,
                    current: &current_snapshots,
                },
                "UNION ALL MV affected partition planning",
            ));
            // Exactly one poll: a requested change window cannot be serviced here.
            poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
        };
        // Preserve the no-call observation before close may withdraw an unstarted request.
        let requested_change_window = gate.has_request();
        component_watchdog(poll_fn(|cx| gate.poll_closed(cx)))
            .await
            .unwrap();
        drop(gate);
        drop(ports);
        drop(planning);
        drop(host);
        drop(context);
        let _ = component_watchdog(poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)))
            .await
            .unwrap();
        drop(window);
        drop(capacity);
        drop(io);
        drop(scope);
        root.statement.settle();

        drop(control);
        cpu.shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            !requested_change_window,
            "unprepared source facts must fail before submitting physical work"
        );
        let Poll::Ready(planned) = planned else {
            panic!("missing original exact facts must refuse synchronously");
        };

        let error = planned
            .expect_err("unprepared unchanged windows cannot authorize an empty partition set");
        assert!(error.to_string().contains("no exact revision"));
    }
}
