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
use crate::mv::domain::refresh::recovery::StrictRecovery;
use crate::query_execution::mv_assembly::refresh_preparation::async_facts::PreparationError as RefreshError;
use crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo;
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorProviderBindingKey};
use novarocks_mv::persistence::identity::DocumentRevision;
use novarocks_mv::persistence::rebuild_classification::{
    DefinitionAnalysisFailure, RebuildEvidence, ReplacementEvidence,
};
use novarocks_mv::persistence::resolution::ApplicablePublication;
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
    mv_definition: &'a StoredKeyedMvProjection,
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
    pub(crate) target_binding: ConnectorProviderBindingKey,
    pub(crate) storage_target: MvTargetBinding,
    pub(crate) full_overwrite: bool,
    pub(crate) refresh_start_ms: u64,
    pub(crate) view_sources: Vec<(
        novarocks_connector_api::connector::ConnectorMvSourceName,
        i32,
    )>,
    pub(crate) explicit_recovery: Option<Vec<novarocks_mv::persistence::codec::RecoverySource>>,

    pub(crate) can_incrementally_refresh: bool,
    pub(crate) replay: Option<Arc<crate::mv::domain::refresh::pending_fence::PendingFence>>,

    pub(crate) original_current:
        novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    /// The projection installed from this request's named Current. Private
    /// aggregate work retains the same proof in its own result plan.
    pub(crate) nonaggregate_definition: Option<StoredKeyedMvProjection>,
    pub(crate) rebuild: Option<RefreshRebuildBinding>,
    pub(crate) aggregate_state: Option<PlannedPrivateAggregateRefresh>,
}

pub(crate) struct PlannedPrivateAggregateRefresh {
    pub(crate) result: StoredKeyedMvProjection,
    pub(crate) definition_markers_remove:
        BTreeSet<novarocks_connector_api::connector::ConnectorMarkerKey>,
    pub(crate) result_target: MvTargetBinding,
    pub(crate) result_schema: novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts,
    pub(crate) state_target: Option<MvTargetBinding>,
    pub(crate) binding: novarocks_mv::persistence::aggregate_state::AggregateStateBinding,
    pub(crate) observation:
        Option<novarocks_connector_api::connector::ConnectorAggregateStateObservation>,
    pub(crate) baseline: novarocks_mv::aggregate_refresh::AggregateRefreshBaseline,
    pub(crate) replace_state_layout: bool,
    pub(crate) candidate: RefreshBindingCandidate,
    pub(crate) inputs: novarocks_mv::persistence::publication_facts::MvPublicationInputs,
    pub(crate) source_baseline: RefreshStateBaseline,
    pub(crate) write: novarocks_mv::aggregate_refresh::AggregateStateWrite,
    pub(crate) effects: novarocks_mv::aggregate_refresh::AggregateRefreshEffects,
    pub(crate) scan_costs: Option<(Option<u128>, Option<u128>)>,
    pub(crate) partition_replace: Option<
        crate::query_execution::mv_assembly::partition_replace::PreparedAggregatePartitionReplace,
    >,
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
        use novarocks_mv::aggregate_refresh::{AggregateResultPublication, AggregateStateWrite};
        match self.effects.publication {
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
                AggregateStateWrite::Complete | AggregateStateWrite::ExplicitRebuild => {
                    "FullReplace"
                }
            },
        }
    }

    pub(crate) fn state_observation(
        &self,
    ) -> Result<
        &novarocks_connector_api::connector::ConnectorAggregateStateObservation,
        ConnectorError,
    > {
        self.observation.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Aggregate state table has no exact observation",
            )
        })
    }
}

pub(crate) struct RefreshRebuildBinding {
    pub(crate) candidate: RefreshBindingCandidate,
    pub(crate) markers_remove: BTreeSet<novarocks_connector_api::connector::ConnectorMarkerKey>,
}

pub(crate) struct RefreshBindingCandidate {
    query: Arc<ast::Query>,
    pub(crate) public_view: novarocks_mv::persistence::keyed_documents::MvPublicViewObservation,
    pub(crate) refresh_start_ms: u64,
    pub(crate) aggregate_sql_layout:
        Option<novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout>,
    pub(crate) aggregate_union_branches:
        Vec<novarocks_sql::planning::mv::SqlMvPersistenceUnionBranchFacts>,
    pub(crate) aggregate_partition_isolation:
        Option<novarocks_sql::planning::mv::SqlMvAggregatePartitionIsolation>,
    pub(crate) observed: crate::mv::domain::persistence::source_bindings::MvObservedBinding,
    pub(crate) versions: novarocks_mv::persistence::keyed_documents::MvKeyedVersions,
    pub(crate) interpretation: novarocks_mv::persistence::codec::InterpretationDocument,
}

impl RefreshBindingCandidate {
    pub(crate) fn canonical_query(&self) -> &ast::Query {
        &self.query
    }
}

pub(crate) enum RefreshBindingObservation {
    Complete(Box<RefreshBindingCandidate>),
    ChangedOutput(novarocks_mv::persistence::codec::BindingDigests),
    IncompatibleStorage {
        binding: novarocks_mv::persistence::codec::BindingDigests,
        target_revision: DocumentRevision,
        cause: Box<RefreshError>,
    },
}

impl RefreshBindingObservation {
    pub(crate) fn evidence(&self) -> ReplacementEvidence<RefreshError> {
        match self {
            Self::Complete(candidate) => {
                ReplacementEvidence::Complete(RebuildEvidence::from(&candidate.versions))
            }
            Self::ChangedOutput(binding) => ReplacementEvidence::ChangedOutput(*binding),
            Self::IncompatibleStorage {
                binding,
                target_revision,
                cause,
            } => ReplacementEvidence::IncompatibleStorage {
                binding: *binding,
                target_revision: *target_revision,
                cause: cause.as_ref().clone(),
            },
        }
    }
}

pub(crate) fn definition_analysis_failure(
    cause: &RefreshError,
) -> DefinitionAnalysisFailure<RefreshError> {
    use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
    fn deterministic(error: &AnalyzeError) -> bool {
        if error.control_error().is_some() || error.source_failure().is_some() {
            return false;
        }
        if let Some(cause) =
            std::error::Error::source(error).and_then(|error| error.downcast_ref::<AnalyzeError>())
        {
            return deterministic(cause);
        }
        matches!(
            error.kind(),
            AnalyzeErrorKind::UnknownTable
                | AnalyzeErrorKind::UnknownCatalog
                | AnalyzeErrorKind::UnknownSchema
                | AnalyzeErrorKind::UnknownColumn
                | AnalyzeErrorKind::UnknownFunction
                | AnalyzeErrorKind::UnknownType
                | AnalyzeErrorKind::AmbiguousFunctionCall
                | AnalyzeErrorKind::TypeMismatch
                | AnalyzeErrorKind::InvalidFunctionArgument
                | AnalyzeErrorKind::UnsupportedQueryShape
                | AnalyzeErrorKind::MvDefinitionEffect
                | AnalyzeErrorKind::InvalidView
                | AnalyzeErrorKind::ViewIsStale
                | AnalyzeErrorKind::ViewIsRecursive
        )
    }
    if cause.0.compile_control_error().is_none()
        && cause.0.analyze_error().is_some_and(deterministic)
    {
        DefinitionAnalysisFailure::Deterministic(cause.clone())
    } else {
        DefinitionAnalysisFailure::Transient(cause.clone())
    }
}

fn stale_definition_error(diagnostic: String, cause: Option<RefreshError>) -> RefreshError {
    let stale = novarocks_sql::analyze_error::AnalyzeError::view_is_stale(diagnostic, None);
    let failure =
        MvApplicationError::from_compile(novarocks_sql::compiler::SqlCompileError::Analyze(stale));
    RefreshError(
        match cause.and_then(|cause| cause.0.original_failure().cloned()) {
            Some(cause) => failure.with_original_failure(cause),
            None => failure,
        },
    )
}

pub(crate) async fn prepare_refresh_binding_candidate(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    stored: &StoredKeyedMvProjection,
    target: &MvTargetBinding,
    schema: &MvSchemaValidationObservation,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshBindingObservation, RefreshError> {
    prepare_refresh_binding_candidate_with_replay(io, source, stored, target, schema, None, context)
        .await
}

async fn prepare_refresh_binding_candidate_with_replay(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    stored: &StoredKeyedMvProjection,
    target: &MvTargetBinding,
    schema: &MvSchemaValidationObservation,
    replay: Option<&StrictRecovery>,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<RefreshBindingObservation, RefreshError> {
    use crate::mv::domain::persistence::source_bindings::{
        MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
    };
    use crate::query_execution::mv_assembly::refresh_preparation::pure_reader::capture_visible_refresh_analysis;
    use novarocks_mv::persistence::{
        create_documents::{
            MvInterpretationFacts, build_mv_refresh_interpretation,
            build_mv_refresh_private_aggregate_interpretation,
        },
        keyed_documents::build_view_keyed_versions,
        storage_mapping::{build_storage_mapping, storage_mapping_requests},
    };

    let definition = stored.facts.definition();
    let resolution = &definition.query.resolution;
    let query = read_stored_mv_query(&definition.query.effective_sql, &stored_mv_identity(stored))
        .map_err(novarocks_sql::compiler::SqlCompileError::Analyze)?;
    let query = canonicalize_iceberg_mv_select_query(
        &query,
        Some(&resolution.default_catalog),
        &resolution.default_namespace,
    );
    let refresh_start_ms = match replay {
        Some(recovery) => recovery.fence.refresh_start_ms(),
        None => crate::mv::domain::staged_create::now_unix_millis()?,
    };
    let (analysis, bindings) = capture_visible_refresh_analysis(
        io,
        source,
        Some(&resolution.default_catalog),
        &resolution.default_namespace,
        &query,
        Some(stored.facts.binding()),
        context,
    )
    .await?;
    let sql = analysis
        .refresh_input
        .create_persistence_facts()
        .map_err(novarocks_sql::compiler::SqlCompileError::from)?;
    let aggregate_partition_isolation = sql.aggregate_partition_isolation().cloned();
    let aggregate_sql_layout = if stored.facts.binding().aggregate_state.is_some() {
        let overflow = novarocks_sql::sql_mode::SqlMode::default().decimal_overflow_policy();
        Some(
            analysis
                .refresh_input
                .aggregate_state_table_layout(overflow)
                .map_err(novarocks_sql::compiler::SqlCompileError::from)?
                .ok_or_else(|| RefreshError::user("Aggregate state binding lost its SQL layout"))?,
        )
    } else {
        None
    };
    let public = stored
        .facts
        .public_view()
        .ok_or_else(|| RefreshError::user("Refresh binding has no current public view"))?;
    let prior_view = stored
        .facts
        .binding()
        .view
        .as_ref()
        .ok_or_else(|| RefreshError::user("Refresh binding has no view definition evidence"))?;
    let nested = bindings.mv_nested_view_reads();
    let mut observed = observe_mv_view_binding(
        source.storage_observation(),
        &sql,
        &bindings,
        replay.is_none(),
        context.clone(),
        MvViewBindingInput {
            target: MvViewBindingTarget {
                view_uuid: Some(public.version.uuid),
                reset_operation_id: prior_view.reset_operation_id,
            },
            nested: &nested,
        },
    )?;
    let binding = observed.document.digests();
    if binding.outputs != stored.facts.binding().digests().outputs {
        return Ok(RefreshBindingObservation::ChangedOutput(binding));
    }
    let exact = schema.exact_schema();
    let incompatible = |cause| {
        use novarocks_scalar_types::CanonicalFactWriter;
        use sha2::{Digest, Sha256};

        let mut facts = CanonicalFactWriter::new("novarocks.mv.incompatible-storage", 1);
        facts.bytes(exact.object_id.as_bytes());
        facts.bytes(exact.schema_version.as_bytes());
        facts.bytes(exact.partition_spec_version.as_bytes());
        facts.sequence(exact.fields.len());
        for field in &exact.fields {
            facts.bytes(field.field_id.as_bytes());
            facts.text(&field.name);
            facts.bytes(&field.source_type.canonical_bytes());
            facts.boolean(field.nullable);
        }
        RefreshBindingObservation::IncompatibleStorage {
            binding,
            target_revision: DocumentRevision::try_from_bytes(&Sha256::digest(facts.finish()))
                .expect("a SHA-256 digest is an exact document revision"),
            cause: Box::new(cause),
        }
    };
    observed.document.aggregate_state = stored.facts.binding().aggregate_state.clone();
    let interpretation = if observed.document.aggregate_state.is_some() {
        build_mv_refresh_private_aggregate_interpretation(definition, &sql, exact)
    } else {
        let control =
            crate::query_execution::planning::sql_compile_control_from_connector_request(context);
        let property = derive_fragment_property(&analysis, &control)?;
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
        stored.facts.versions().aggregate_layout.clone(),
    )
    .map_err(|error| RefreshError::user(error.to_string()))?;
    io.install_analyzed_refresh_sources(
        source,
        &sql,
        &bindings,
        &observed,
        replay.map(|recovery| &recovery.targets),
        context,
    )?;
    io.captured_sources()
        .capture_views(bindings.freeze_statement_views().await?)?;
    Ok(RefreshBindingObservation::Complete(Box::new(
        RefreshBindingCandidate {
            query: Arc::new(query),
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
    expected_replay: Option<&crate::mv::domain::refresh::pending_fence::PendingFence>,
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
        .named_mv_current(
            source,
            &iceberg_target,
            stmt.is_explicit_rebuild(),
            connector_context,
        )
        .await?;
    let eligibility = observed_current.eligibility();
    let has_active_obligation =
        eligibility.strict_recovery_required || eligibility.explicit_rebuild_required;
    // A physical replacement can leave a different main without rewriting P.
    // The original Pending must still prove an exact, equivalent window.
    let can_prove_pending = eligibility.strict_recovery_required
        && !eligibility.explicit_rebuild_required
        && !observed_current.interpretation.is_aggregate()
        && target_binding.current_snapshot_id().is_some();
    if !stmt.is_explicit_rebuild()
        && has_active_obligation
        && !can_prove_pending
        && matches!(
            observed_current.applicable_publication(),
            ApplicablePublication::Unattributed
        )
    {
        return Err(RefreshError::user(
            "Materialized view storage has no attributable publication and an active obligation; the target requires an explicit rebuild",
        ));
    }
    let current_layout = crate::mv::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        target_binding.planning_pin(),
        target_binding.metadata(),
        connector_context.clone(),
    )?;
    if refresh_reset::requires_result_reset(&observed_current, &current_layout)? {
        if observed_current.damaged_publication.is_some() {
            return Err(RefreshError::user(
                "MV explicit rebuild cannot prove the damaged publication's original storage layout",
            ));
        }

        if expected_replay.is_some() || (!stmt.is_explicit_rebuild() && has_active_obligation) {
            return Err(RefreshError::user(
                "Materialized view definition or storage layout changed with an active publication obligation; explicitly rebuild the materialized view",
            ));
        }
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
    let aggregate_state = observed_current.root_aggregate_state_binding().map_err(
        crate::query_execution::mv_assembly::refresh_preparation::io_gate::document_error,
    )?;
    let strict_recovery =
        aggregate_state.is_none() && observed_current.eligibility().strict_recovery_required;
    if let Some(expected) = expected_replay
        && (!strict_recovery || !expected.is_present(&observed_current.view))
    {
        return Err(RefreshError::user(
            "MV strict retry no longer has its original Pending",
        ));
    }
    let unattributed_full = observed_current.requires_unattributed_full_refresh()
        && !(aggregate_state.is_some() && observed_current.is_before_first_view_publication());
    let explicit_rebuild = stmt.is_explicit_rebuild();
    let current_version = target_binding.require_public_view()?.version.version_id;
    let version_changed = refresh_view_version_changed(&observed_current, current_version);
    let mv_definition = io
        .install_named_current(
            source,
            observed_current.clone(),
            Some(target_binding.planning_pin()),
            connector_context.clone(),
        )
        .await
        .map_err(RefreshError::from)?;
    if !explicit_rebuild
        && !observed_current.interpretation.is_aggregate()
        && observed_current.eligibility().explicit_rebuild_required
    {
        return Err(RefreshError::user("MV target requires an explicit rebuild"));
    }
    if strict_recovery || explicit_rebuild {
        if observed_current.view.object_id != mv_definition.facts.source_revision().target_object_id
            || observed_current.view.current_snapshot != target_binding.current_snapshot_id()
        {
            return Err(RefreshError::user(
                "MV strict recovery target changed before preparation",
            ));
        }
    } else {
        crate::mv::domain::refresh::target::validate_target_snapshot_observed(
            &iceberg_target,
            &mv_definition,
            &target_binding,
            &observed_current,
        )
        .map_err(RefreshError::from)?;
    }
    let lease = target_binding.planning_pin();
    let target_binding_key = ConnectorProviderBindingKey {
        instance_id: lease.binding().descriptor().instance_id.clone(),
        incarnation: lease.binding().incarnation(),
    };
    let full_overwrite = if strict_recovery && !explicit_rebuild {
        false
    } else {
        novarocks_mv::session_properties::new_refresh_prefers_full(
            session_properties,
            lease.binding(),
            stmt.is_full(),
        )
        .map_err(|message| {
            RefreshError(MvApplicationError::new(
                MvApplicationErrorKind::Engine,
                message,
            ))
        })? || unattributed_full
            || version_changed
    };
    let ordinary_refresh = !full_sources && !stmt.is_full();
    let full_statement = (full_sources || full_overwrite).then(|| {
        let mut full = stmt.clone();
        if !full.is_explicit_rebuild() {
            full.mode = crate::mv::domain::application::MvRefreshRequestMode::Full;
        }
        full
    });
    let stmt = full_statement.as_ref().unwrap_or(stmt);
    let refresh_state_baseline = build_refresh_state_baseline(&mv_definition, &target_binding)?;
    let target_schema_observation =
        crate::mv::domain::storage_observation::observe_schema_validation(
            source.storage_observation(),
            target_binding.planning_pin(),
            target_binding.metadata(),
            connector_context.clone(),
        )?;
    if let Some(binding) = aggregate_state {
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
                binding,
                result_baseline: refresh_state_baseline,
                force_full: full_sources || full_overwrite || explicit_rebuild,
                explicit_rebuild,
                ordinary_refresh,
                publish_definition_marker: true,
            },
            connector_context,
        )
        .await;
    }
    if strict_recovery && !explicit_rebuild {
        let proof = crate::mv::domain::refresh::recovery::prove_strict_recovery(
            io,
            source,
            &observed_current,
            &target_binding,
            connector_context,
        )
        .await?;
        if expected_replay.is_some_and(|expected| {
            expected.publication() != proof.fence.publication()
                || expected.evidence() != proof.fence.evidence()
        }) {
            return Err(RefreshError::user(
                "MV strict retry selected a different verification obligation",
            ));
        }
        let RefreshBindingObservation::Complete(candidate) =
            prepare_refresh_binding_candidate_with_replay(
                io,
                source,
                &mv_definition,
                &target_binding,
                &target_schema_observation,
                Some(&proof),
                connector_context,
            )
            .await?
        else {
            return Err(RefreshError::user(
                "MV strict recovery original semantics are unavailable",
            ));
        };
        if candidate.versions != proof.baseline.versions {
            return Err(RefreshError::user(
                "MV strict recovery original binding or storage mapping no longer compiles",
            ));
        }
        let mut baseline = refresh_state_baseline;
        let RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } = &mut baseline;
        previous_sources.clear();
        let mut bases = Vec::new();
        for (occurrence, prior) in proof
            .baseline
            .versions
            .binding_document
            .occurrences
            .iter()
            .zip(&proof.baseline.publication.inputs)
        {
            let table = occurrence_table(occurrence);
            let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
            previous_sources.push(
                crate::mv::domain::refresh::planning::RefreshStateBaselineSource {
                    occurrence_id,
                    table: table.clone(),
                    semantic_revision: restore_exact_query_revision(
                        &prior.object_id,
                        &prior.native_data_version,
                    )?,
                },
            );
            bases.push(RefreshBaseRelationOccurrence {
                occurrence_id,
                table,
            });
        }
        io.capture_refresh_sources(
            source,
            &proof.baseline.versions.binding_document,
            &baseline,
            false,
            connector_context,
        )
        .await?;
        let retained = io.captured_sources();
        let mut snapshots = BTreeMap::new();
        for base in &bases {
            let captured = retained.require(&base.table)?;
            let previous = crate::mv::domain::refresh::planning::baseline_revision_for_occurrence(
                &baseline, base,
            )?;
            let receipt = captured.receipt(Some(previous)).ok_or_else(|| {
                RefreshError::user("MV strict recovery could not reopen an original source window")
            })?;
            if !matches!(
                receipt.window_facts(),
                Some(
                    novarocks_connector_api::connector::ConnectorChangeWindowFacts::NetZero(_)
                        | novarocks_connector_api::connector::ConnectorChangeWindowFacts::Difference { .. }
                )
            ) {
                return Err(RefreshError::user(format!(
                    "MV strict recovery original source window is unavailable for {}",
                    base.display()
                )));
            }
            snapshots.insert(base.occurrence_id, captured.snapshot);
        }
        return Ok(PlannedRequestedRefresh {
            plan: build_iceberg_refresh_plan(
                &mv_definition,
                target,
                stmt,
                current_catalog,
                current_database,
                &bases,
                snapshots,
                ExecutableRefreshDecision::Incremental,
                baseline,
                crate::mv::domain::model::AffectedTargetPartitions::not_derived(
                    "strict content recovery",
                ),
            ),
            canonical_query: Arc::clone(&candidate.query),
            refresh_start_ms: candidate.refresh_start_ms,
            view_sources: candidate.observed.view_sources.clone(),
            target_binding: target_binding_key,
            storage_target: target_binding.clone(),
            full_overwrite: false,
            explicit_recovery: None,
            can_incrementally_refresh: false,
            replay: Some(proof.fence),
            original_current: observed_current,
            nonaggregate_definition: Some(mv_definition),
            rebuild: None,
            aggregate_state: None,
        });
    }
    if explicit_rebuild {
        use novarocks_mv::persistence::codec::{Marker, RecoverySource};
        if observed_current.interpretation.is_aggregate() {
            return Err(RefreshError::user(
                "Explicit content rebuild requires a non-aggregate MV",
            ));
        }
        let mut recovered_from = observed_current
            .eligibility()
            .active
            .iter()
            .filter_map(|marker| match marker {
                Marker::Pending {
                    publication,
                    evidence,
                } => Some(RecoverySource::Pending {
                    publication: publication.clone(),
                    attempt: evidence.attempt,
                }),
                Marker::Invalid { publication, .. } => Some(RecoverySource::Invalid {
                    publication: publication.clone(),
                }),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        if let novarocks_mv::persistence::resolution::ApplicablePublication::RetiredPublication(
            retired,
        ) = observed_current.applicable_publication()
        {
            recovered_from.insert(RecoverySource::Invalid {
                publication: retired.retired_publication.clone(),
            });
        }
        if let Some(damaged) = &observed_current.damaged_publication {
            recovered_from.insert(damaged.clone());
        }
        if recovered_from.is_empty() {
            return Err(RefreshError::user(
                "Explicit rebuild has no original Pending or Invalid obligation",
            ));
        }
        let RefreshBindingObservation::Complete(candidate) = prepare_refresh_binding_candidate(
            io,
            source,
            &mv_definition,
            &target_binding,
            &target_schema_observation,
            connector_context,
        )
        .await?
        else {
            return Err(RefreshError::user(
                "Explicit rebuild cannot rebind the existing MV storage",
            ));
        };
        let candidate = *candidate;
        let mut baseline = refresh_state_baseline;
        let RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } = &mut baseline;
        previous_sources.clear();
        io.capture_refresh_sources(
            source,
            &candidate.observed.document,
            &baseline,
            true,
            connector_context,
        )
        .await?;
        let retained = io.captured_sources();
        let mut bases = Vec::new();
        let mut snapshots = BTreeMap::new();
        for occurrence in &candidate.observed.document.occurrences {
            let table = occurrence_table(occurrence);
            let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
            snapshots.insert(occurrence_id, retained.require(&table)?.snapshot);
            bases.push(RefreshBaseRelationOccurrence {
                occurrence_id,
                table,
            });
        }
        let plan = build_iceberg_refresh_plan(
            &mv_definition,
            target,
            stmt,
            current_catalog,
            current_database,
            &bases,
            snapshots,
            ExecutableRefreshDecision::FirstRefresh,
            baseline,
            crate::mv::domain::model::AffectedTargetPartitions::not_derived(
                "explicit content rebuild",
            ),
        );
        // The original statement reserve supplies the publication operation
        // identity after this read-only preparation phase.
        return Ok(PlannedRequestedRefresh {
            plan,
            canonical_query: Arc::clone(&candidate.query),
            refresh_start_ms: candidate.refresh_start_ms,
            view_sources: candidate.observed.view_sources.clone(),
            target_binding: target_binding_key,
            storage_target: target_binding.clone(),
            full_overwrite: true,
            explicit_recovery: Some(recovered_from.into_iter().collect()),
            can_incrementally_refresh: false,
            replay: None,
            original_current: observed_current,
            nonaggregate_definition: Some(mv_definition),
            aggregate_state: None,
            rebuild: Some(RefreshRebuildBinding {
                candidate,
                markers_remove: BTreeSet::new(),
            }),
        });
    }
    if observed_current.view.metadata_version
        != target_schema_observation.exact_schema().metadata_version
        || observed_current.versions.binding.identity()
            != mv_definition.facts.versions().binding.identity()
        || observed_current.publication_revision
            != mv_definition.facts.source_revision().publication_revision
    {
        return Err(RefreshError(MvApplicationError::new(
            MvApplicationErrorKind::BindingInvalidated,
            "MV Current changed while capturing its refresh binding",
        )));
    }
    use novarocks_mv::persistence::{
        codec::{Marker, PublicationEvidence, marker_eligibility},
        rebuild_classification::{RefreshBindingClassification, classify_refresh_observation},
    };
    let analyzed = prepare_refresh_binding_candidate(
        io,
        source,
        &mv_definition,
        &target_binding,
        &target_schema_observation,
        connector_context,
    )
    .await;
    let markers = observed_current
        .decoded_markers()
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let root = observed_current.root_binding_revision();
    let scope = observed_current.publication_evidence(&root);
    if matches!(scope, PublicationEvidence::Unattributed) && !unattributed_full {
        return Err(RefreshError::user(
            "The materialized-view binding has no reusable current generation",
        ));
    }
    let eligibility = marker_eligibility(scope, &markers);
    if eligibility.strict_recovery_required && stmt.is_full() {
        return Err(RefreshError::user(
            "MV has unresolved content verification and requires an explicit rebuild",
        ));
    }
    let can_incrementally_refresh =
        eligibility.automatic_refresh && !eligibility.automatic_reuse_blocked && !version_changed;
    let mut clear = eligibility.inactive;
    let classified = classify_refresh_observation(
        RebuildEvidence::from(&observed_current.versions),
        analyzed
            .as_ref()
            .map(RefreshBindingObservation::evidence)
            .map_err(definition_analysis_failure),
        scope,
        &markers,
    )?;
    let needs_rebuild = matches!(
        classified,
        RefreshBindingClassification::NeedsRebuild(_)
            | RefreshBindingClassification::NeedsRebuildWithoutMarker
    );
    let rebuild_marker = match classified {
        RefreshBindingClassification::Blocked => {
            return Err(RefreshError::user(
                "The materialized-view binding has no reusable current generation",
            ));
        }
        RefreshBindingClassification::InvalidDefinition { marker, cause } => {
            let Marker::InvalidDefinition { diagnostic, .. } = &marker else {
                unreachable!("invalid-definition classification produces its typed marker");
            };
            let diagnostic = diagnostic.clone();
            io.write_binding_marker(
                source,
                target_binding.planning_pin(),
                target_binding.require_public_view()?,
                observed_current,
                &mv_definition.facts,
                marker,
                connector_context.clone(),
            )
            .await?;
            return Err(stale_definition_error(diagnostic, cause));
        }
        RefreshBindingClassification::NeedsRebuild(marker) => Some(marker),
        RefreshBindingClassification::IncompatibleStorage { marker, cause } => {
            io.write_binding_marker(
                source,
                target_binding.planning_pin(),
                target_binding.require_public_view()?,
                observed_current,
                &mv_definition.facts,
                marker,
                connector_context.clone(),
            )
            .await?;
            return Err(cause);
        }
        RefreshBindingClassification::Unchanged
        | RefreshBindingClassification::NeedsRebuildWithoutMarker => None,
    };
    let RefreshBindingObservation::Complete(candidate) = analyzed? else {
        return Err(RefreshError::user(
            "MV refresh classification has no admitted storage layout",
        ));
    };
    let candidate = *candidate;
    let visibility_requires_full =
        !refresh_row_visibility_proven(&observed_current, &candidate.observed);
    let visibility_full_statement = visibility_requires_full.then(|| {
        let mut full = stmt.clone();
        full.mode = crate::mv::domain::application::MvRefreshRequestMode::Full;
        full
    });
    let stmt = visibility_full_statement.as_ref().unwrap_or(stmt);
    let full_overwrite = full_overwrite || visibility_requires_full;
    let can_incrementally_refresh = can_incrementally_refresh && !visibility_requires_full;
    let no_change = !needs_rebuild
        && !version_changed
        && !visibility_requires_full
        && ordinary_refresh
        && !observed_current.interpretation.is_aggregate()
        && eligibility.active.is_empty()
        && refresh_sources_unchanged(&observed_current, &candidate.observed);
    if needs_rebuild {
        let writes_marker = rebuild_marker.is_some();
        if let Some(marker) = rebuild_marker {
            for (key, existing) in markers {
                if existing.scope() == marker.scope() {
                    clear.insert(key);
                }
            }
            clear.insert(
                marker
                    .encode()
                    .map_err(|error| RefreshError::user(error.to_string()))?
                    .0,
            );
            io.write_binding_marker(
                source,
                target_binding.planning_pin(),
                target_binding.require_public_view()?,
                observed_current.clone(),
                &mv_definition.facts,
                marker,
                connector_context.clone(),
            )
            .await?;
        }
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
            snapshots.insert(occurrence_id, sources.require(&table)?.snapshot);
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
        let rebuild_current = if writes_marker {
            let documents = target_binding
                .planning_pin()
                .derive_document_storage_lease()?;
            let after_marker = io
                .observe_current(
                    &documents,
                    crate::mv::domain::staged_create::keyed_request(
                        &documents,
                        observed_current.view.table.clone(),
                        observed_current.view.object_id.clone(),
                        connector_context.clone(),
                    ),
                    target_binding
                        .public_view()
                        .ok_or_else(|| RefreshError::user("MV lost its original public view"))?,
                )
                .await?;
            if after_marker.eligibility().strict_recovery_required
                || after_marker.eligibility().explicit_rebuild_required
                || after_marker.view.current_snapshot != observed_current.view.current_snapshot
            {
                return Err(RefreshError::user(
                    "MV rebuild observation changed after the binding marker",
                ));
            }
            after_marker
        } else {
            observed_current
        };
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
                crate::mv::domain::model::AffectedTargetPartitions::not_derived(
                    "MV binding rebuild",
                ),
            ),
            canonical_query: Arc::clone(&candidate.query),
            refresh_start_ms: candidate.refresh_start_ms,
            view_sources: candidate.observed.view_sources.clone(),
            target_binding: target_binding_key,
            storage_target: target_binding.clone(),
            full_overwrite: true,
            explicit_recovery: None,
            can_incrementally_refresh: false,
            replay: None,
            original_current: rebuild_current,
            nonaggregate_definition: Some(mv_definition),
            aggregate_state: None,
            rebuild: Some(RefreshRebuildBinding {
                candidate,
                markers_remove: clear,
            }),
        });
    }
    io.capture_refresh_sources(
        source,
        &candidate.observed.document,
        &refresh_state_baseline,
        stmt.is_full() || full_sources,
        connector_context,
    )
    .await?;
    let base_refs = definition_base_refs(&mv_definition)?;
    let canonical_select_query = candidate.query;
    let finish = |plan| PlannedRequestedRefresh {
        plan,
        canonical_query: Arc::clone(&canonical_select_query),
        refresh_start_ms: candidate.refresh_start_ms,
        view_sources: candidate.observed.view_sources.clone(),
        target_binding: target_binding_key.clone(),
        storage_target: target_binding.clone(),
        full_overwrite,
        explicit_recovery: None,
        can_incrementally_refresh,
        replay: None,
        original_current: observed_current.clone(),
        nonaggregate_definition: Some(mv_definition.clone()),
        rebuild: None,
        aggregate_state: None,
    };
    if no_change {
        let sources = io.captured_sources();
        let mut bases = Vec::new();
        let mut snapshots = BTreeMap::new();
        for occurrence in &candidate.observed.document.occurrences {
            let table = occurrence_table(occurrence);
            let occurrence_id =
                novarocks_sql::compiler::SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
            snapshots.insert(occurrence_id, sources.require(&table)?.snapshot);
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
            ExecutableRefreshDecision::NoChange,
            refresh_state_baseline,
            noop_affected_partitions(target_binding.partition()),
        )));
    }
    // Driver dispatch: plan-side dispatch is capability-driven, matching the
    // execute path. The capabilities come from L plus the exact target
    // observation L was validated against, never from a persisted contract.
    let runtime_bindings = validate_projection_target(&mv_definition, &target_schema_observation)
        .map_err(RefreshError::from)?;
    validate_published_refresh_aggregate_contracts(&mv_definition, stmt.is_full())?;
    let caps = RefreshCapabilities::from_canonical_facts(
        mv_definition.facts.interpretation(),
        &runtime_bindings,
        mv_definition.facts.binding().occurrences.len(),
        definition_has_join(&canonical_select_query),
    )
    .map_err(RefreshError::from)?;
    let is_join = matches!(
        caps.snapshot_policy,
        BaseSnapshotPolicy::JoinPairPartialInitialSkip
    );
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
        (false, BaseSnapshotPolicy::JoinPairPartialInitialSkip, _)
        | (false, BaseSnapshotPolicy::SingleBase, _) => {}
    }
    if is_join {
        // The join projection/filter plan path resolves left/right from D's own
        // effective SQL. There is no persisted join lineage and no contract
        // version to compare: the canonical documents carry their own revisions
        // and were already verified when the projection was reconstructed.
        let occurrences = definition_occurrences_for_base_refs(&mv_definition, &base_refs)
            .map_err(RefreshError::from)?;
        let base_occurrences =
            base_relation_occurrences(&mv_definition, &base_refs).map_err(RefreshError::from)?;
        let (left_occurrence, right_occurrence) = join_base_refs_for_definition(
            &mv_definition,
            &canonical_select_query,
            &base_occurrences,
        )
        .map_err(RefreshError::from)?;
        let left_refresh = io
            .current_base(source, &left_occurrence.table, connector_context)
            .await
            .map_err(RefreshError::from)?;
        let right_refresh = io
            .current_base(source, &right_occurrence.table, connector_context)
            .await
            .map_err(RefreshError::from)?;
        let left_observation = io
            .schema(source, &left_occurrence.table, connector_context)
            .await?;
        let right_observation = io
            .schema(source, &right_occurrence.table, connector_context)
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
        let renames =
            validate_join_schema_contract(&mv_definition, &bases, &target_schema_observation)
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
                snapshot_policy: BaseSnapshotPolicy::JoinPairPartialInitialSkip,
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
                mv_id: Some(mv_definition.mv_id),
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
    let occurrences = definition_occurrences_for_base_refs(&mv_definition, &base_refs)
        .map_err(RefreshError::from)?;
    let [occurrence] = occurrences.as_slice() else {
        return Err(RefreshError::user(
            "iceberg materialized view refresh requires exactly one D relation occurrence",
        ));
    };
    let base_occurrences =
        base_relation_occurrences(&mv_definition, &base_refs).map_err(RefreshError::from)?;
    let [base_occurrence] = base_occurrences.as_slice() else {
        return Err(RefreshError::user(
            "iceberg materialized view refresh requires exactly one base relation occurrence",
        ));
    };
    let current_snapshot_id_before_pin = io
        .current_base(source, base_ref, connector_context)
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
    let pre_pin_statuses = [base_snapshot_status_for_refresh(
        base_occurrence,
        previous_snapshot_id,
        current_snapshot_id_before_pin,
    )];
    let pre_pin_decision = decide_requested_refresh_plan(
        &RefreshPlanningInput {
            snapshot_policy: BaseSnapshotPolicy::SingleBase,
            base_snapshots: &pre_pin_statuses,
            label: &refresh_label,
        },
        stmt.is_full(),
    )
    .map_err(RefreshError::from)?;
    let base_observation = io.schema(source, base_ref, connector_context).await?;
    let renames = validate_schema_contract(
        &mv_definition,
        occurrence,
        &base_observation,
        &target_schema_observation,
    )
    .map_err(RefreshError::from)?;
    require_no_occurrence_rebind(&renames).map_err(RefreshError::from)?;
    match pre_pin_decision.refresh {
        ExecutableRefreshDecision::SkipEmpty => {
            let mut snapshot_pins = BTreeMap::new();
            snapshot_pins.insert(base_occurrence.occurrence_id, None);
            let affected_partitions = noop_affected_partitions(target_binding.partition());
            log_planned_iceberg_mv_affected_partitions(&iceberg_target, &affected_partitions);
            return Ok(finish(RefreshPlan {
                contract: RefreshPlanContract {
                    mv_id: Some(mv_definition.mv_id),
                    target,
                    storage_engine: MvStorageEngine::Iceberg,
                    decision: pre_pin_decision.refresh,
                    state_baseline: refresh_state_baseline.clone(),
                    base_refs: base_occurrences.clone(),
                    snapshot_pins,
                    affected_partitions,
                },
            }));
        }
        ExecutableRefreshDecision::FirstRefresh
        | ExecutableRefreshDecision::NoChange
        | ExecutableRefreshDecision::MetadataOnly
        | ExecutableRefreshDecision::Incremental => {}
    }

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
            mv_id: Some(mv_definition.mv_id),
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
    current: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    current_version: i32,
) -> bool {
    current
        .publication
        .as_ref()
        .and_then(|publication| publication.refresh_state.as_ref())
        .is_some_and(|state| state.view_version_id != current_version)
}

pub(crate) fn refresh_sources_unchanged(
    current: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    observed: &crate::mv::domain::persistence::source_bindings::MvObservedBinding,
) -> bool {
    use novarocks_mv::persistence::exact_revision::restore_exact_query_revision;

    current.servable_publication().is_some_and(|publication| {
        publication.inputs.len() == observed.revisions.len()
            && publication.inputs.iter().all(|input| {
                let current = observed.revisions.get(&input.relation_occurrence_id);
                restore_exact_query_revision(&input.object_id, &input.native_data_version)
                    .is_ok_and(|published| current == Some(&published))
            })
    })
}

pub(crate) fn refresh_row_visibility_proven(
    previous: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    observed: &crate::mv::domain::persistence::source_bindings::MvObservedBinding,
) -> bool {
    use novarocks_mv::{
        freshness::{MvRowVisibility, binding_covers_source_revision, mv_row_visibility},
        persistence::exact_revision::restore_exact_query_revision,
    };
    let Some(publication) = previous.publication.as_ref() else {
        return true;
    };
    let original = &previous.versions.binding_document.occurrences;
    let current = &observed.document.occurrences;
    mv_row_visibility(original, current) == Ok(MvRowVisibility::Equivalent)
        && publication.inputs.len() == original.len()
        && original
            .iter()
            .zip(&publication.inputs)
            .all(|(occurrence, input)| {
                input.relation_occurrence_id == occurrence.occurrence_id
                    && restore_exact_query_revision(&input.object_id, &input.native_data_version)
                        .ok()
                        .is_some_and(|revision| {
                            binding_covers_source_revision(occurrence, &revision) == Ok(true)
                        })
            })
        && current.iter().all(|occurrence| {
            observed
                .revisions
                .get(&occurrence.occurrence_id)
                .is_some_and(|revision| {
                    binding_covers_source_revision(occurrence, revision) == Ok(true)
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
        base_refs,
        target_binding,
        target_observation,
        state_baseline,
    } = facts;
    // The resolved bases ARE D's occurrences, in D's own order; the retired
    // contract base set that used to be compared here no longer exists.
    let occurrences = definition_occurrences_for_base_refs(mv_definition, base_refs)
        .map_err(RefreshError::from)?;
    let base_occurrences =
        base_relation_occurrences(mv_definition, base_refs).map_err(RefreshError::from)?;

    let mut current_snapshots = BTreeMap::new();
    let mut current_table_object_ids = BTreeMap::new();
    let mut snapshot_pins = BTreeMap::new();
    for (occurrence, base) in occurrences.iter().copied().zip(&base_occurrences) {
        let base_ref = &base.table;
        let refresh = io
            .current_base(source, base_ref, connector_context)
            .await
            .map_err(RefreshError::from)?;
        let base_observation = io.schema(source, base_ref, connector_context).await?;
        validate_union_projection_schema_contract_for_base(
            iceberg_target,
            mv_definition,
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
            mv_id: Some(mv_definition.mv_id),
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
    let occurrences = definition_occurrences_for_base_refs(mv_definition, base_refs)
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
        base_relation_occurrences(mv_definition, base_refs).map_err(RefreshError::from)?;
    let mut current_snapshots = BTreeMap::new();
    let mut snapshot_pins = BTreeMap::new();
    for (occurrence, base) in occurrences.iter().copied().zip(&base_occurrences) {
        let base_ref = &base.table;
        let refresh = io
            .current_base(source, base_ref, connector_context)
            .await
            .map_err(RefreshError::from)?;
        let base_observation = io.schema(source, base_ref, connector_context).await?;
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
    //   JoinPairPartialInitialSkip -> join aggregate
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
            let occurrences = definition_occurrences_for_base_refs(mv_definition, base_refs)
                .map_err(RefreshError::from)?;
            let [occurrence] = occurrences.as_slice() else {
                return Err(RefreshError::user(
                    "iceberg aggregate materialized view refresh requires exactly one D relation occurrence",
                ));
            };
            let base_occurrences =
                base_relation_occurrences(mv_definition, base_refs).map_err(RefreshError::from)?;
            let [base_occurrence] = base_occurrences.as_slice() else {
                return Err(RefreshError::user(
                    "iceberg aggregate materialized view refresh requires exactly one base relation occurrence",
                ));
            };
            let refresh = io
                .current_base(source, base_ref, connector_context)
                .await
                .map_err(RefreshError::from)?;
            let base_observation = io.schema(source, base_ref, connector_context).await?;
            let renames = validate_schema_contract(
                mv_definition,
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
        BaseSnapshotPolicy::JoinPairPartialInitialSkip => {
            // The join-aggregate plan resolves left/right from D's own effective
            // SQL (FROM-side only); the join ON keys are never read by the plan
            // path.
            let occurrences = definition_occurrences_for_base_refs(mv_definition, base_refs)
                .map_err(RefreshError::from)?;
            let base_occurrences =
                base_relation_occurrences(mv_definition, base_refs).map_err(RefreshError::from)?;
            let (left_occurrence, right_occurrence) = join_base_refs_for_definition(
                mv_definition,
                canonical_select_query,
                &base_occurrences,
            )
            .map_err(RefreshError::from)?;
            let left_refresh = io
                .current_base(source, &left_occurrence.table, connector_context)
                .await
                .map_err(RefreshError::from)?;
            let right_refresh = io
                .current_base(source, &right_occurrence.table, connector_context)
                .await
                .map_err(RefreshError::from)?;
            let left_observation = io
                .schema(source, &left_occurrence.table, connector_context)
                .await?;
            let right_observation = io
                .schema(source, &right_occurrence.table, connector_context)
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
            let renames = validate_join_schema_contract(mv_definition, &bases, target_observation)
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
                    snapshot_policy: BaseSnapshotPolicy::JoinPairPartialInitialSkip,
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
    projection: &StoredKeyedMvProjection,
    full: bool,
) -> Result<(), RefreshError> {
    if projection.facts.publication().is_some() && !full {
        novarocks_mv::persistence::aggregate_bindings::validate_published_aggregate_contracts(
            projection.facts.interpretation(),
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
    projection: &StoredKeyedMvProjection,
    bindings: &novarocks_mv::persistence::runtime_bindings::MvRuntimeBindings,
    baseline: &RefreshStateBaseline,
    query: &novarocks_sql_parser::ast::Query,
    full: bool,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ExecutableRefreshDecision, RefreshError> {
    validate_published_refresh_aggregate_contracts(projection, full)?;
    let refs = definition_base_refs(projection)?;
    let bases = base_relation_occurrences(projection, &refs)?;
    let previous =
        previous_refresh_locators(io, baseline, source.connector_control(), context).await?;
    let mut current = BTreeMap::new();
    for base in &bases {
        current.insert(
            base.occurrence_id,
            io.current_base(source, &base.table, context)
                .await?
                .current_snapshot_id(),
        );
    }
    let caps = RefreshCapabilities::from_canonical_facts(
        projection.facts.interpretation(),
        bindings,
        projection.facts.binding().occurrences.len(),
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
    let predecessors = crate::mv::domain::refresh::planning::baseline_predecessors_original(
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
    projection: &StoredKeyedMvProjection,
    target_partition: &mv_schema::MvPartitionContract,
    mode: RefreshMode,
    previous_snapshot_id: Option<i64>,
    current_snapshot_id: Option<i64>,
) -> Result<crate::mv::domain::model::AffectedTargetPartitions, RefreshError> {
    use crate::mv::domain::model::AffectedTargetPartitions;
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
            crate::mv::domain::partition::planner::plan_affected_partitions(
                &crate::mv::domain::partition::planner::AffectedPartitionPlanInput {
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
    projection: &StoredKeyedMvProjection,
    target_partition: &mv_schema::MvPartitionContract,
    previous: i64,
    current: i64,
) -> Result<crate::mv::domain::model::AffectedTargetPartitions, RefreshError> {
    let revision =
        crate::mv::domain::refresh::planning::baseline_revision_for_occurrence(baseline, base)?;
    let captured = io.captured_sources().require(&base.table)?;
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
    let observation = io.schema(source, &base.table, context).await?;
    let captured_sources = io.captured_sources();
    crate::mv::domain::partition::planner::plan_affected_partitions(
        &crate::mv::domain::partition::planner::AffectedPartitionPlanInput {
            projection,
            source_occurrence_id: base.occurrence_id.get(),
            target_partition,
            direct_output_sources: captured_sources.direct_output_sources(),
            prepared_source: Some(
                crate::mv::domain::partition::planner::PreparedPartitionSource {
                    receipt: &receipt,
                    planning: &captured.planning_pin,
                    schema: &observation,
                },
            ),
        },
    )
    .map_err(Into::into)
}

async fn plan_multi_base_affected_partitions_original(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    baseline: &RefreshStateBaseline,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    projection: &StoredKeyedMvProjection,
    target_partition: &mv_schema::MvPartitionContract,
    mode: RefreshMode,
    window: OccurrenceSnapshotWindow<'_>,
    context: &str,
) -> Result<crate::mv::domain::model::AffectedTargetPartitions, RefreshError> {
    use crate::mv::domain::model::AffectedTargetPartitions;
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
    definition: &StoredKeyedMvProjection,
    binding: &crate::mv::domain::refresh::target_binding::MvTargetBinding,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), RefreshError> {
    let documents = binding.planning_pin().derive_document_storage_lease()?;
    let request = crate::mv::domain::staged_create::keyed_request(
        &documents,
        binding.identity().clone(),
        definition.facts.source_revision().target_object_id.clone(),
        context.clone(),
    );
    let public = binding
        .public_view()
        .ok_or_else(|| RefreshError::user("MV lost its original public view"))?;
    let observed = io.observe_current(&documents, request, public).await?;
    crate::mv::domain::refresh::target::validate_target_snapshot_observed(
        target, definition, binding, &observed,
    )
    .map_err(Into::into)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod partition_planning_tests {
    use super::*;
    use crate::mv::domain::test_admission::KeyedProjectionFixture as ProjectionFixture;
    use crate::query_execution::{
        internal_result_cpu::InternalResultCpuOwner,
        maintenance::io_admission::MetadataIoAdmission,
        mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationServices,
    };
    use crate::wake::StatusIntakeWake;
    use mv_schema::{MvPartitionContract, MvPartitionFieldContract, MvPartitionTransformContract};
    use novarocks_connector_api::connector::{
        ConnectorControlResolver, ConnectorRequestContext, ConnectorStopOwner,
    };
    use novarocks_query::{cancellation::QueryCancellationView, cpu::CoordinatorCpuExecutorConfig};
    use novarocks_state_store::{
        StateStoreExecutionContext, StateStoreExecutionFailure, StateStoreExecutionRequests,
        StateStoreReadExecution,
    };
    use novarocks_workload_control::{
        ControlStorageConfig, ResultCapacityConfig, WorkClass, WorkRequest, WorkloadConfig,
        WorkloadControl,
        joint_admission::{JointProgress, ResponsibilityConfig},
    };
    use std::{
        future::{Future, poll_fn},
        num::NonZeroUsize,
        task::Poll,
        time::{Duration, Instant},
    };

    struct NoRepositoryIo;
    impl StateStoreReadExecution for NoRepositoryIo {
        fn read_transaction_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("unchanged bases must not request repository I/O")
        }
    }
    impl StateStoreExecutionRequests for NoRepositoryIo {
        fn write_operation_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("unchanged bases must not request a repository write")
        }
    }
    #[derive(Debug)]
    struct Wake;
    impl StatusIntakeWake for Wake {
        fn wake(&self) {}
    }

    async fn with_driver<F: Future>(
        control: &WorkloadControl,
        driver: &mut novarocks_workload_control::joint_admission::JointProgressDriver,
        future: F,
    ) -> F::Output {
        tokio::pin!(future);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match driver.step() {
                    JointProgress::More => tokio::task::yield_now().await,
                    JointProgress::Idle(revision) => tokio::select! {
                        biased;
                        result = &mut future => return result,
                        _ = control.wait_progress(revision) => {},
                    },
                }
            }
        })
        .await
        .expect("unchanged-base component cleanup watchdog")
    }

    fn base_ref(table: &str) -> TableIdentity {
        TableIdentity {
            catalog: "ice".to_string(),
            namespace: "db".to_string(),
            table: table.to_string(),
        }
    }

    /// The MV target's partitioning is the provider's own typed observation,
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

    fn projection() -> StoredKeyedMvProjection {
        StoredKeyedMvProjection {
            mv_id: 1,
            facts: ProjectionFixture::new(
                novarocks_mv::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
                Some(11),
            )
            .build()
            .expect("fixture projection"),
        }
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

        let mut control = WorkloadControl::try_new_counted(WorkloadConfig {
            root_limit: 8,
            business_limit: 8,
            query_concurrency_limit: 8,
            scope_records_limit: 8,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let (_, mut driver) = control
            .configure_responsibility(ResponsibilityConfig {
                work_per_turn: NonZeroUsize::new(7).unwrap(),
            })
            .unwrap();
        control
            .configure_control_storage(ControlStorageConfig::new(8, &[]))
            .unwrap();
        control
            .configure_result_capacity(ResultCapacityConfig::V1)
            .unwrap();
        let mut cpu = InternalResultCpuOwner::try_new(
            CoordinatorCpuExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
            &mut control,
        )
        .unwrap();
        control.mark_ready().unwrap();
        let root = control
            .root_admission()
            .try_begin_root(WorkRequest::new(WorkClass::Management))
            .unwrap();
        let scope = root.owner.scope();
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        with_driver(
            &control,
            &mut driver,
            poll_fn(|cx| {
                if io.poll_progress(&root.owner, cx).unwrap() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await;
        let capacity = io.root_capacity().unwrap();
        let window = capacity.try_window_alias().unwrap();
        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            4096,
            64 * 1024,
        )
        .unwrap()
        .with_io_admission(io.clone());
        let cancellation = QueryCancellationView::governed(scope.cancellation().unwrap(), None);
        let gate = Arc::new(MvRefreshPreparationIo::new(
            MvRefreshPreparationServices {
                cpu: cpu.runtime(),
                scope: scope.clone(),
                window: window.clone(),
                cancellation,
                runtime: tokio::runtime::Handle::current(),
                wake: Arc::new(Wake),
                requests: Arc::new(NoRepositoryIo),
            },
            io.original_result_scope(&context).unwrap(),
        ));
        let source_revision = projection.facts.source_revision();
        let instance = source_revision.target.instance_id.clone();
        let binding =
            novarocks_catalog::test_support::test_control_binding_for(instance.clone(), 8)
                .with_catalog_properties(crate::mv::domain::test_admission::catalog_properties(
                    &instance,
                ))
                .unwrap();
        let host = Arc::new(novarocks_catalog::ConnectorControlHost::new());
        host.register(binding).unwrap();
        let planning = host.acquire_current(&instance).unwrap();
        let (_product, repository) = crate::mv::domain::test_admission::keyed_product().await;
        let entrance = crate::mv::domain::test_admission::management_entrance();
        let readiness = Arc::new(crate::mv::domain::readiness::MvReadinessPort::from_product(
            novarocks_mv::readiness::MvKeyedReadinessService::new(repository, Arc::default()),
            tokio::runtime::Handle::current(),
            entrance.clone(),
        ));
        let ports = {
            let trc_catalog =
                Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service());
            let trc_controls = host.clone();
            let trc_system_relations = std::sync::Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed declaration fixture"),
            );
            IcebergMvCorePorts::new_with_management_entrance(
                Arc::new(
                    novarocks_builtin_functions::build_builtin_engine_function_catalog().unwrap(),
                ),
                trc_catalog.clone(),
                None,
                trc_controls.clone(),
                host.clone(),
                readiness,
                Arc::new(novarocks_connector_api::connector::UnavailableMvStorageObservationPort),
                entrance,
                crate::application::test_constant_policy(),
                Arc::new(novarocks_query::view::QueryViewService::new()),
                trc_system_relations,
                novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
            )
        };
        // Equal numeric IDs cannot replace the original exact source/window preparation.
        let baseline = RefreshStateBaseline::SnapshotBacked {
            previous_sources: Vec::new(),
            target_snapshot_id: projection.facts.publication_snapshot(),
            target_table_uuid: "unchanged-partition-target".to_string(),
            definition_fingerprint: mv_definition_fingerprint(
                &projection.facts.definition().query.effective_sql,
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
        with_driver(&control, &mut driver, poll_fn(|cx| gate.poll_closed(cx)))
            .await
            .unwrap();
        drop(gate);
        drop(ports);
        drop(planning);
        drop(host);
        drop(context);
        let _ = with_driver(
            &control,
            &mut driver,
            poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)),
        )
        .await
        .unwrap();
        drop(window);
        drop(capacity);
        drop(io);
        drop(scope);
        root.owner.complete();
        root.business.release();
        drop(driver);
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
