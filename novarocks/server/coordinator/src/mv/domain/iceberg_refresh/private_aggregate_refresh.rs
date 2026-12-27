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

#[path = "private_aggregate_refresh/repair_to_slice.rs"]
mod repair_to_slice;
pub(crate) use repair_to_slice::PreparedAggregateRepairToSlice;

use novarocks_connector_api::connector::read_stack::ConnectorPreparedSourceRead;
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight, ConnectorRequestContext,
};
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorSourceType, IcebergSourcePrimitive, IcebergSourceTypeNode,
};
use novarocks_connector_types::{ConnectorReadSourceProjection, ConnectorReadSourceSelection};
use novarocks_connector_types::{
    StatisticsDataVersion, StatisticsEvidence, StatisticsMetric, StatisticsMetricRequest,
    StatisticsMetricSource, StatisticsMetricState, StatisticsMetricValue, StatisticsNumericNature,
    StatisticsRowCoverage,
};
use novarocks_mv::aggregate_refresh::{
    AggregateRefreshBaseline, AggregateRefreshTarget, AggregateResultPublication,
    AggregateStateWrite,
};
use novarocks_mv::persistence::{
    aggregate_state::{AggregateStateBinding, AggregateStateLayoutReference, AggregateStateUpdate},
    codec::{BindingDocument, BindingOccurrence, PublicationInput},
    documents::MvDocumentError,
    keyed_documents::MvKeyedObservedCurrentDocuments,
    publication_facts::MvPublicationInputs,
};
use novarocks_sql::planning::mv::first_refresh::{
    SqlMvPrivateAggregateBranchWindow, SqlMvPrivateAggregateSourceWindow,
    private_aggregate_append_only_extrema_available,
    private_aggregate_append_only_sketch_available, private_aggregate_distinct_join_repair_operand,
    private_aggregate_distinct_repair_operand_column,
    private_aggregate_fan_in_incremental_available, private_aggregate_join_incremental_available,
    private_aggregate_scoped_bigint_average_operand_column,
    private_aggregate_scoped_extrema_available, private_aggregate_scoped_sketch_available,
    private_aggregate_union_incremental_available,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AggregateScopedRepairKind {
    Distinct,
    IntegralExtrema,
    BigintAverage,
    Sketch,
}

impl AggregateScopedRepairKind {
    pub(crate) fn explain_family(self) -> &'static str {
        match self {
            Self::Distinct => "DISTINCT",
            Self::IntegralExtrema => "MIN/MAX",
            Self::BigintAverage => "AVG(BIGINT)",
            Self::Sketch => "HLL",
        }
    }

    pub(crate) fn strategy_label(self) -> &'static str {
        match self {
            Self::Distinct => "AggregateScopedDistinctRepair",
            Self::IntegralExtrema => "AggregateScopedExtremaRepair",
            Self::BigintAverage => "AggregateScopedBigintAverageRepair",
            Self::Sketch => "AggregateScopedSketchRepair",
        }
    }
}

pub(crate) struct PreparedAggregateScopedRepair {
    pub(crate) source_window: PreparedPrivateAggregateSourceWindow,
    pub(crate) sliced_to: Option<Arc<PreparedAggregateRepairToSlice>>,
    pub(crate) kind: AggregateScopedRepairKind,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum AppendOnlyAggregateKind {
    Extrema,
    Sketch,
}

pub(crate) struct PreparedAppendOnlyAggregate {
    pub(crate) source_window: PreparedPrivateAggregateSourceWindow,
    pub(crate) kind: AppendOnlyAggregateKind,
}

/// A single source's original signed connector window and the fixed T head.
/// Each candidate keeps the same captured To and its original window facts.
#[derive(Clone)]
pub(crate) struct PreparedPrivateAggregateSourceWindow {
    window: SqlMvPrivateAggregateSourceWindow,
    receipt: ConnectorPreparedSourceRead,
    state_head: i64,
}

impl PreparedPrivateAggregateSourceWindow {
    pub(crate) fn difference_facts(&self) -> Option<&ConnectorChangeWindowFacts> {
        self.receipt
            .window_facts()
            .filter(|facts| matches!(facts, ConnectorChangeWindowFacts::Difference { .. }))
    }

    pub(crate) fn append_only_facts(&self) -> Option<&ConnectorChangeWindowFacts> {
        self.difference_facts().filter(|facts| {
            matches!(
                facts,
                ConnectorChangeWindowFacts::Difference {
                    negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                    ..
                }
            )
        })
    }

    pub(crate) fn window_for(
        &self,
        basis: &RefreshPlanContract,
        sources: &crate::query_execution::mv_assembly::refresh_preparation::captured_sources::CapturedRefreshSources,
        observed_state_head: Option<i64>,
    ) -> Result<SqlMvPrivateAggregateSourceWindow, ConnectorError> {
        let mismatch = || {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Aggregate delta does not use its original source window and state head",
            )
        };
        let (
            [base],
            RefreshStateBaseline::SnapshotBacked {
                previous_sources, ..
            },
        ) = (basis.base_refs.as_slice(), &basis.state_baseline)
        else {
            return Err(mismatch());
        };
        let [previous] = previous_sources.as_slice() else {
            return Err(mismatch());
        };
        let window = &self.window;
        let source = sources.by_table(&window.table).ok_or_else(mismatch)?;
        let installed = source
            .receipt(Some(&previous.semantic_revision))
            .ok_or_else(mismatch)?;
        let original = self.receipt.request();
        let frozen = installed.request();
        if observed_state_head != Some(self.state_head)
            || base.occurrence_id != window.occurrence
            || base.table != window.table
            || previous.occurrence_id != window.occurrence
            || previous.table != window.table
            || basis.snapshot_pins.get(&window.occurrence) != Some(&Some(window.to_snapshot))
            || source.snapshot != Some(window.to_snapshot)
            || frozen.selection() != original.selection()
            || frozen.object_id() != original.object_id()
            || frozen.from_revision() != original.from_revision()
            || frozen.to_revision() != original.to_revision()
            || frozen.observed_table() != original.observed_table()
            || installed.window_facts() != self.receipt.window_facts()
            || !permits_private_aggregate_delta(&installed)
        {
            return Err(mismatch());
        }
        Ok(window.clone())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AggregateScopedRepairExclusion {
    NoExactSourceWindow,
    ToReadVolumeUnknown,
    IncrementalReadVolumeUnknown,
    CompleteReadVolumeUnknown,
    CompletePreferred,
    ExistingMaintenancePreferred,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AggregateScopedRepairToBasis {
    FullManifest,
    /// Complete exact To manifest counts on the direct operand, combined with
    /// an append-only Delta. The original RPC gate still consumes R.
    AllNullAppend {
        rows: u64,
    },
    /// Exact To data-file roster for the changed identity partitions.
    IdentityPartitionSlice {
        partitions: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AggregateScopedRepairEstimate {
    /// The quote covers manifested data files. It omits delete-file and metadata
    /// I/O, output writes, and operator costs. An exact all-NULL append proof
    /// reduces the expected To data reads to zero for this single operand.
    pub(crate) to_basis: AggregateScopedRepairToBasis,
    pub(crate) to_read_bytes: Option<u128>,
    pub(crate) total_read_bytes: Option<u128>,
    pub(crate) exclusion: Option<AggregateScopedRepairExclusion>,
}

pub(crate) struct PrivateAggregateRefreshRequest {
    pub(crate) candidate: Box<RefreshBindingCandidate>,
    pub(crate) unchanged: bool,
    pub(crate) target: MvTarget,
    pub(crate) target_binding: MvTargetBinding,
    pub(crate) target_schema_observation: MvSchemaValidationObservation,
    pub(crate) target_binding_key: LocalConnectorBindingKey,
    pub(crate) mv_definition: MvKeyedDocumentProjection,
    pub(crate) observed_current: MvKeyedObservedCurrentDocuments,
    pub(crate) binding: AggregateStateBinding,
    pub(crate) result_baseline: RefreshStateBaseline,
    // The visible version can lag behind an already committed complete
    // state. Only an explicit source computation overrides that proof.
    pub(crate) force_source: bool,
    pub(crate) ordinary_refresh: bool,
}

pub(crate) async fn plan_private_aggregate_refresh(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    mut input: PrivateAggregateRefreshRequest,
    context: &ConnectorRequestContext,
) -> Result<PlannedRequestedRefresh, RefreshError> {
    use crate::query_execution::mv_assembly::refresh_preparation::io_gate::document_error;

    let mut candidate = input.candidate;
    let mut unchanged = input.unchanged;
    let binding = &candidate.observed.document;
    let sources = io.captured_sources();
    let mut bases = Vec::new();
    let mut snapshots = BTreeMap::new();
    for occurrence in &binding.occurrences {
        let table = occurrence_table(occurrence);
        let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
        snapshots.insert(occurrence_id, sources.require(&table)?.snapshot);
        bases.push(RefreshBaseRelationOccurrence {
            occurrence_id,
            table,
        });
    }
    let publication = input.observed_current.servable_publication();

    let first_view_publication = input.observed_current.is_before_first_view_publication();
    let target = if let Some(publication) = publication.filter(|_| input.binding.layout.is_some()) {
        AggregateRefreshTarget::Published(publication)
    } else if first_view_publication {
        AggregateRefreshTarget::FirstRefresh
    } else {
        AggregateRefreshTarget::Replace
    };
    let documents = input
        .target_binding
        .planning_pin()
        .derive_document_storage_lease()?;
    let result_view = &input.observed_current.view;
    let state_table = input.binding.state_table(&result_view.table);
    let state_object =
        ConnectorTableObjectId::try_new(bytes::Bytes::from(input.binding.table_uuid.to_string()))?;
    // Use one full-history observation for the baseline, the From→To window
    // and the original state handle, including progress-only publications.
    let planning = input.target_binding.planning_pin();
    let metadata = io
        .source_table_metadata(
            planning,
            context.clone(),
            &state_table.namespace,
            &state_table.table,
        )
        .await
        .map_err(|error| {
            let error = if error.kind() == ConnectorErrorKind::NotFound
                && !error.is_table_object_binding_failure()
            {
                ConnectorError::table_object_binding(
                    novarocks_connector_types::ConnectorTableObjectBindingFailure::Missing,
                    "Aggregate state table no longer resolves for its durable object binding",
                )
            } else {
                error
            };
            document_error(MvDocumentError::KeyedStorage(error.into()))
        })?;
    let exact_state = crate::mv::domain::refresh::target_binding::complete_target_binding(
        source.storage_observation(),
        planning.clone(),
        metadata,
        context,
    )?;
    let observation = documents
        .project_aggregate_state(
            crate::mv::domain::staged_create::keyed_request(
                &documents,
                state_table,
                state_object,
                context.clone(),
            ),
            exact_state.metadata(),
            &result_view.object_id,
            publication.and_then(|publication| publication.state_snapshot),
        )
        .map_err(|error| document_error(MvDocumentError::KeyedStorage(error)))?;
    io.protect(&observation.current.table, &observation.current.object_id);
    let mut baseline =
        AggregateRefreshBaseline::observe(target, &observation).map_err(document_error)?;
    #[cfg(novarocks_dev_controls)]
    io.aggregate_state_observed().await?;
    let replace_state_layout;
    {
        let state = &exact_state;
        let schema = crate::mv::domain::storage_observation::observe_schema_validation(
            source.storage_observation(),
            state.planning_pin(),
            state.metadata(),
            context.clone(),
        )?;
        let sql_layout = candidate
            .aggregate_sql_layout
            .as_ref()
            .ok_or_else(|| RefreshError::user("Aggregate refresh has no SQL state layout"))?;
        let fields = &schema.exact_schema().fields;
        let different_schema = fields.len() != sql_layout.state_columns.len()
            || fields
                .iter()
                .zip(&sql_layout.state_columns)
                .any(|(field, column)| {
                    field.name != column.ddl.name || field.nullable != column.ddl.nullable
                });
        let version = crate::mv::domain::staged_create::create_original::private_aggregate_create::bind_observed_state_layout(
            sql_layout, schema.exact_schema(),
        );
        let observed_layout = version.and_then(|version| {
            let reference =
                AggregateStateLayoutReference::from_version(&version).map_err(document_error)?;
            Ok((version, reference))
        });
        if !different_schema && let Err(error) = observed_layout {
            return Err(error.into());
        }
        let original_layout = observation
            .current
            .roots
            .get(novarocks_connector_api::connector::AGGREGATE_STATE_DOCUMENT_OWNER)
            .filter(|root| !root.dangling)
            .map(|root| root.identity);
        let planned_layout = candidate
            .versions
            .aggregate_layout
            .as_ref()
            .map(|layout| layout.identity());
        let reset = first_view_publication
            && candidate
                .versions
                .binding_document
                .view
                .as_ref()
                .is_some_and(|view| view.reset_operation_id.is_some());
        let resuming = input.binding.layout.is_none();
        let same_layout = observed_layout
            .as_ref()
            .is_ok_and(|(_, reference)| Some(*reference) == input.binding.layout);
        let committed_transition = observed_layout.as_ref().is_ok_and(|(_, reference)| {
            baseline.latest.as_ref().is_some_and(|latest| {
                latest.layout == *reference
                    && latest.update == AggregateStateUpdate::Complete
                    && latest.view_version_id == candidate.public_view.version.version_id
                    && latest.generation.reset_operation_id.is_some()
                    && latest.generation.reset_operation_id
                        != input
                            .observed_current
                            .versions
                            .binding_document
                            .view
                            .as_ref()
                            .and_then(|view| view.reset_operation_id)
            })
        });
        let physical_change = match (
            &observed_layout,
            input.binding.layout,
            candidate.versions.aggregate_layout.as_ref(),
        ) {
            (Ok((version, reference)), Some(old), Some(prior)) if !same_layout => {
                let installed = old.decode(prior).map_err(document_error)?;
                let rebound = reference.decode(version).map_err(document_error)?;
                !installed.same_physical_layout(&rebound)
            }
            (Err(_), _, _) => true,
            _ => false,
        };
        replace_state_layout = !committed_transition
            && (physical_change
                || resuming
                || reset && original_layout.is_some() && original_layout != planned_layout);
        unchanged &= same_layout;
        if replace_state_layout && !reset {
            let operation = novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                uuid::Uuid::now_v7().into_bytes(),
            );
            let (_, version) = crate::mv::domain::staged_create::create_original::private_aggregate_create::preview_replacement_layout(
                &documents, &observation.current, &exact_state, &result_view.object_id, sql_layout, operation, context,
            )?;
            input.binding.layout = Some(
                AggregateStateLayoutReference::from_version(&version).map_err(document_error)?,
            );
            candidate
                .observed
                .document
                .view
                .as_mut()
                .ok_or_else(|| RefreshError::user("Missing aggregate view generation"))?
                .reset_operation_id = Some(operation.to_bytes());
            candidate.observed.document.aggregate_state = Some(input.binding.clone());
            candidate.versions =
                novarocks_mv::persistence::keyed_documents::build_view_keyed_versions(
                    &candidate.interpretation,
                    candidate.observed.document.clone(),
                    candidate.versions.mapping_document.clone(),
                    Some(version),
                )
                .map_err(document_error)?;
        } else if !replace_state_layout {
            let (version, reference) = observed_layout?;
            if same_layout {
                authorize_state_layout(&input.binding, &baseline, reference)?;
            } else {
                if committed_transition && (physical_change || resuming) {
                    let author = baseline
                        .latest
                        .as_ref()
                        .expect("proved complete transition");
                    candidate
                        .observed
                        .document
                        .view
                        .as_mut()
                        .ok_or_else(|| RefreshError::user("Missing aggregate view generation"))?
                        .reset_operation_id = author.generation.reset_operation_id;
                }
                input.binding.layout = Some(reference);
                candidate.observed.document.aggregate_state = Some(input.binding.clone());
                candidate.versions =
                    novarocks_mv::persistence::keyed_documents::build_view_keyed_versions(
                        &candidate.interpretation,
                        candidate.observed.document.clone(),
                        candidate.versions.mapping_document.clone(),
                        Some(version),
                    )
                    .map_err(document_error)?;
            }
        }
    }
    let current_version = input
        .target_binding
        .require_public_view()?
        .version
        .version_id;
    let published_version = publication
        .and_then(|publication| publication.refresh_state.as_ref())
        .map(|state| state.view_version_id);
    let aligned = baseline.aligned();
    let prior_marked = input.observed_current.publication_policy_applied();
    if prior_marked {
        baseline.disallow_aligned_reuse();
    }
    baseline
        .require_view_generation(
            candidate.versions.binding.identity(),
            &candidate.versions.binding_document,
            first_view_publication,
            current_version,
            published_version,
            unchanged,
        )
        .map_err(document_error)?;
    if aligned
        && !replace_state_layout
        && super::fresh_result(
            &input.observed_current,
            &candidate,
            input.ordinary_refresh,
            unchanged,
        )
    {
        let decision = ExecutableRefreshDecision::NoChange;
        return Ok(PlannedRequestedRefresh {
            plan: RefreshPlan {
                contract: RefreshPlanContract {
                    identity: input.mv_definition.identity(),
                    target: input.target,
                    storage_engine: MvStorageEngine::Iceberg,
                    decision,
                    state_baseline: input.result_baseline,
                    base_refs: bases,
                    snapshot_pins: snapshots,
                    affected_partitions:
                        crate::mv::domain::model::AffectedTargetPartitions::not_derived(
                            "Aggregate refresh state",
                        ),
                },
            },
            canonical_query: candidate.query.clone(),
            refresh_start_ms: candidate.refresh_start_ms,
            view_sources: candidate.observed.view_sources.clone(),
            target_binding: input.target_binding_key,
            storage_target: input.target_binding.clone(),
            full_overwrite: false,
            can_incrementally_refresh: false,
            nonaggregate_definition: Some(input.mv_definition),
            nonaggregate_candidate: None,
            aggregate_state: None,
        });
    }
    let binding = &candidate.observed.document;
    let layout = candidate
        .aggregate_sql_layout
        .as_ref()
        .ok_or_else(|| RefreshError::user("Aggregate refresh has no SQL state layout"))?;
    let functions = source.function_catalog().as_ref();
    let availability =
        novarocks_sql::planning::mv::first_refresh::private_aggregate_plan_availability(
            functions,
            candidate.canonical_query(),
            layout,
        );
    let join_available = private_aggregate_join_incremental_available(
        functions,
        candidate.canonical_query(),
        layout,
    );
    let union_available = private_aggregate_union_incremental_available(
        functions,
        candidate.canonical_query(),
        layout,
        &candidate.aggregate_union_branches,
    );
    let fan_in_available = private_aggregate_fan_in_incremental_available(
        functions,
        candidate.canonical_query(),
        layout,
    );
    let join_repair_operand = private_aggregate_distinct_join_repair_operand(
        functions,
        candidate.canonical_query(),
        layout,
    );
    let (repair_kind, null_proof_operand) = if let Some(operand) =
        private_aggregate_distinct_repair_operand_column(
            functions,
            candidate.canonical_query(),
            layout,
        ) {
        (Some(AggregateScopedRepairKind::Distinct), Some(operand))
    } else if private_aggregate_scoped_extrema_available(
        functions,
        candidate.canonical_query(),
        layout,
    ) {
        (Some(AggregateScopedRepairKind::IntegralExtrema), None)
    } else if let Some(operand) = private_aggregate_scoped_bigint_average_operand_column(
        functions,
        candidate.canonical_query(),
        layout,
    ) {
        (
            Some(AggregateScopedRepairKind::BigintAverage),
            Some(operand),
        )
    } else if private_aggregate_scoped_sketch_available(
        functions,
        candidate.canonical_query(),
        layout,
    ) {
        (Some(AggregateScopedRepairKind::Sketch), None)
    } else {
        (None, None)
    };
    let append_kind = if private_aggregate_append_only_extrema_available(
        functions,
        candidate.canonical_query(),
        layout,
    ) {
        Some(AppendOnlyAggregateKind::Extrema)
    } else if private_aggregate_append_only_sketch_available(
        functions,
        candidate.canonical_query(),
        layout,
    ) {
        Some(AppendOnlyAggregateKind::Sketch)
    } else {
        None
    };
    let mut inputs = MvPublicationInputs::freeze(binding, &candidate.observed.revisions)
        .map_err(RefreshError::user)?;
    if let Some(policies) = sources.policies() {
        inputs.set_policy_sources(policies.sources.clone(), policies.freshness);
    }
    let same_source_endpoints = baseline.from.as_deref() == Some(inputs.inputs());
    let predecessor = baseline.from.as_deref();
    let source_baseline =
        with_source_baseline(input.result_baseline.clone(), binding, predecessor)?;
    let mut incremental_source_bytes = None;
    use novarocks_mv::refresh_strategy::{
        Equivalence, RefreshAction, RefreshFacts, RefreshReason, StateProgress,
    };
    let leading = !aligned && baseline.from.is_some() && !replace_state_layout;
    let state = if replace_state_layout {
        StateProgress::Rebuild
    } else if leading && same_source_endpoints {
        StateProgress::Ready
    } else if leading {
        StateProgress::Leading
    } else {
        StateProgress::Aligned
    };
    let mut policy = candidate.policy_comparison;
    policy.unknown |= candidate.has_unknown_sources();
    let mut facts = RefreshFacts {
        forced: input.force_source,
        first: first_view_publication,
        state,
        unchanged: false,
        binding_changed: !unchanged
            || published_version != Some(current_version) && publication.is_some(),
        usable_baseline: publication.is_some(),
        policy,
        restricted: candidate.restricted,
        equivalence: Equivalence::NotProven,
        shape_supported: leading || !candidate.restricted,
        source_capable: baseline.from.is_some(),
    };
    if aligned
        && matches!(
            facts.decide(),
            RefreshAction::NeedWindow | RefreshAction::Complete(RefreshReason::UnsupportedShape)
        )
    {
        facts.equivalence = candidate.equivalence(io, context).await?;
    }
    let action = facts.decide();
    let mut write = if matches!(action, RefreshAction::Complete(_)) {
        AggregateStateWrite::Complete
    } else if action == RefreshAction::Advance || same_source_endpoints {
        AggregateStateWrite::None
    } else {
        match prepare_source_window(io, source, binding, &source_baseline, context).await? {
            SourceWindow::Unchanged => AggregateStateWrite::None,
            SourceWindow::Incremental { bytes }
                if repair_kind.is_some()
                    || (bytes.is_some()
                        && (availability.can_apply_incremental()
                            || append_kind.is_some()
                            || join_available
                            || union_available
                            || fan_in_available
                            || join_repair_operand.is_some()
                            || candidate.aggregate_partition_isolation.is_some())) =>
            {
                incremental_source_bytes = bytes;
                AggregateStateWrite::Incremental
            }
            SourceWindow::Incremental { .. } => AggregateStateWrite::Complete,
            SourceWindow::NeedsComplete => AggregateStateWrite::Complete,
        }
    };
    let mut effects = if action == RefreshAction::Advance {
        let previous = publication
            .ok_or_else(|| RefreshError::user("Aggregate progress requires a published result"))?;
        inputs.set_policy_sources(previous.policy_sources.clone(), previous.policy_freshness);
        AggregateResultPublication::AdvanceProgress {
            state_snapshot: previous
                .state_snapshot
                .ok_or_else(|| RefreshError::user("Aggregate progress has no state snapshot"))?,
        }
    } else {
        baseline
            .effects(write, same_source_endpoints, input.ordinary_refresh)
            .map_err(document_error)?
    };
    let mut cost_comparison = false;
    let mut scan_costs = None;
    let mut partition_replace = None;
    let mut partition_scan_bytes = None;
    let mut join_windows = None;
    let mut union_windows = None;
    let mut fan_in_windows = None;
    let mut join_distinct_repair = None;
    let mut scoped_repair = None;
    let mut append_only = None;
    let mut scoped_repair_estimate = None;
    if write == AggregateStateWrite::Incremental {
        let state = &exact_state;
        let original_delta_volume = incremental_source_bytes.is_some();
        let scoped = if original_delta_volume {
            crate::query_execution::mv_assembly::partition_replace::prepare_aggregate_partition_replace(
                io, source, &candidate, &source_baseline, context,
            ).await?
        } else {
            None
        };
        let mut delta_source_bytes = incremental_source_bytes;
        let prepared_join =
            if (join_available || join_repair_operand.is_some()) && original_delta_volume {
                let (prepared, context_bytes) = match binding.occurrences.as_slice() {
                    [left, right] => {
                        prepare_join_windows(io, source, [left, right], &source_baseline, context)
                            .await?
                    }
                    _ => (None, None),
                };
                delta_source_bytes = delta_source_bytes
                    .zip(context_bytes)
                    .and_then(|(delta, context)| delta.checked_add(context));
                if join_available {
                    join_windows = prepared.as_ref().map(|join| join.windows.clone());
                }
                prepared
            } else {
                None
            };
        if union_available && original_delta_volume {
            let (prepared, context_bytes) = prepare_union_windows(
                io,
                source,
                binding,
                &candidate.aggregate_union_branches,
                &source_baseline,
                context,
            )
            .await?;
            delta_source_bytes = delta_source_bytes
                .zip(context_bytes)
                .and_then(|(delta, context)| delta.checked_add(context));
            if delta_source_bytes.is_some() {
                union_windows = prepared;
            }
        }
        if fan_in_available && original_delta_volume {
            fan_in_windows = prepare_fan_in_windows(io, binding, &source_baseline, context)?;
        }
        let single_source = if repair_kind.is_some() || append_kind.is_some() {
            prepare_private_aggregate_source_window(io, binding, &source_baseline, baseline.head)?
        } else {
            None
        };
        let append_window = if append_kind.is_some() && original_delta_volume {
            single_source
                .as_ref()
                .filter(|window| window.append_only_facts().is_some())
        } else {
            None
        };
        let delta_available = original_delta_volume
            && (availability.can_apply_incremental()
                || join_windows.is_some()
                || union_windows.is_some()
                || fan_in_windows.is_some()
                || append_window.is_some());
        let use_partition = scoped.as_ref().is_some_and(|scope| {
            !delta_available
                || delta_source_bytes.is_some_and(|bytes| scope.volume.file_size_in_bytes < bytes)
        });
        let state_lookups = union_windows.as_ref().map_or(1, |windows| {
            windows.iter().filter(|branch| branch.has_delta()).count()
        });
        let costs = aggregate_scan_costs(
            io,
            binding,
            matches!(effects, AggregateResultPublication::ApplyChanges { .. })
                .then_some(&input.target_binding),
            state,
            state_lookups,
            delta_source_bytes,
            scoped.as_ref().map(|scope| scope.volume.file_size_in_bytes),
            context,
        )
        .await?;
        let maintenance = if use_partition {
            costs.partition
        } else {
            costs.delta
        };
        cost_comparison =
            (use_partition || delta_available) && maintenance.zip(costs.complete).is_some();
        if let Some(kind) = repair_kind {
            let repair = single_source.as_ref().filter(|window| {
                matches!(
                    kind,
                    AggregateScopedRepairKind::Distinct | AggregateScopedRepairKind::BigintAverage
                ) || matches!(
                    window.difference_facts(),
                    Some(ConnectorChangeWindowFacts::Difference {
                        negative_weight: ConnectorChangeWindowNegativeWeight::Possible,
                        ..
                    })
                )
            });
            let all_null_rows = match (repair, null_proof_operand.as_ref()) {
                (Some(repair), Some(operand)) => {
                    exact_null_append_rows(io, source, &candidate, repair, operand, context).await?
                }
                _ => None,
            };
            let sliced_to = match repair {
                Some(repair) if all_null_rows.is_none() => {
                    repair_to_slice::prepare(io, source, &candidate, layout, repair, context)
                        .await?
                }
                _ => None,
            };
            let exact_to = match (all_null_rows, sliced_to.as_ref()) {
                (Some(rows), _) => Some((AggregateScopedRepairToBasis::AllNullAppend { rows }, 0)),
                (None, Some(slice)) => Some((
                    AggregateScopedRepairToBasis::IdentityPartitionSlice {
                        partitions: slice.partitions(),
                    },
                    slice.bytes(),
                )),
                (None, None) => None,
            };
            let competing_maintenance = (use_partition || delta_available).then_some(maintenance);
            let estimate =
                costs.estimate_scoped_repair(repair.is_some(), competing_maintenance, exact_to);
            if estimate.exclusion.is_none() {
                scoped_repair =
                    repair
                        .cloned()
                        .map(|source_window| PreparedAggregateScopedRepair {
                            source_window,
                            sliced_to,
                            kind,
                        });
            }
            scoped_repair_estimate = Some((kind, estimate));
        }
        if let Some((source_position, operand)) = join_repair_operand.as_ref() {
            let repair = prepared_join.as_ref();
            let all_null_rows = match repair {
                Some(repair) => match repair.append_only_operand(*source_position) {
                    Some((window, receipt)) => {
                        exact_null_rows_at_to(
                            io,
                            source,
                            &candidate,
                            OriginalNullOperand {
                                position: *source_position,
                                window,
                                receipt,
                                operand,
                            },
                            context,
                        )
                        .await?
                    }
                    None => None,
                },
                None => None,
            };
            let exact_to =
                all_null_rows.map(|rows| (AggregateScopedRepairToBasis::AllNullAppend { rows }, 0));
            let competing_maintenance = (use_partition || delta_available).then_some(maintenance);
            let estimate =
                costs.estimate_scoped_repair(repair.is_some(), competing_maintenance, exact_to);
            if estimate.exclusion.is_none() {
                join_distinct_repair = prepared_join.map(|join| join.windows);
            }
            scoped_repair_estimate = Some((AggregateScopedRepairKind::Distinct, estimate));
        }
        if scoped_repair.is_none() && join_distinct_repair.is_none() {
            if (!use_partition && !delta_available)
                || maintenance
                    .zip(costs.complete)
                    .is_some_and(|(maintenance, complete)| maintenance >= complete)
            {
                write = AggregateStateWrite::Complete;
                effects = baseline
                    .effects(write, same_source_endpoints, input.ordinary_refresh)
                    .map_err(document_error)?;
            } else if use_partition {
                partition_replace = scoped;
            } else if !availability.can_apply_incremental() && join_windows.is_none() {
                append_only =
                    append_window
                        .cloned()
                        .zip(append_kind)
                        .map(|(source_window, kind)| PreparedAppendOnlyAggregate {
                            source_window,
                            kind,
                        });
            }
        }
        scan_costs = Some((costs.delta, costs.complete));
        partition_scan_bytes = costs.partition;
        let state_table = exact_state.identity();
        tracing::debug!(catalog = %state_table.catalog_name.as_str(), table = %state_table.table,
            delta_scan_bytes = ?costs.delta, complete_scan_bytes = ?costs.complete, partition_scan_bytes = ?costs.partition,
            partition_replace = partition_replace.is_some(), append_only = ?append_only.as_ref().map(|plan| plan.kind),
            ?scoped_repair_estimate, strategy = ?write,
            "Selected private aggregate refresh strategy using its exact scan volumes");
    }
    if write == AggregateStateWrite::Complete {
        if !availability.can_build_complete() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Aggregate definition has no complete private state computation",
            )
            .into());
        }
        io.capture_refresh_sources(source, binding, &source_baseline, true, context)
            .await?;
    }
    let reason = match action {
        RefreshAction::Complete(reason) => reason,
        RefreshAction::PublishState => RefreshReason::StateReady,
        _ if matches!(effects, AggregateResultPublication::AdvanceProgress { .. }) => {
            RefreshReason::NoLogicalChanges
        }
        _ if cost_comparison => RefreshReason::CostBased,
        _ if write == AggregateStateWrite::Complete => RefreshReason::ChangeWindowUnavailable,
        _ => RefreshReason::OnlyApplicableStrategy,
    };
    let decision = match effects {
        AggregateResultPublication::NoChange => ExecutableRefreshDecision::NoChange,
        AggregateResultPublication::AdvanceProgress { .. } => {
            ExecutableRefreshDecision::MetadataOnly
        }
        AggregateResultPublication::ApplyChanges { .. } => ExecutableRefreshDecision::Incremental,
        AggregateResultPublication::Replace => ExecutableRefreshDecision::FirstRefresh,
    };
    Ok(PlannedRequestedRefresh {
        plan: RefreshPlan {
            contract: RefreshPlanContract {
                identity: input.mv_definition.identity(),
                target: input.target,
                storage_engine: MvStorageEngine::Iceberg,
                decision,
                state_baseline: input.result_baseline,
                base_refs: bases,
                snapshot_pins: snapshots,
                affected_partitions:
                    crate::mv::domain::model::AffectedTargetPartitions::not_derived(
                        "Aggregate refresh state",
                    ),
            },
        },
        canonical_query: candidate.query.clone(),
        refresh_start_ms: candidate.refresh_start_ms,
        view_sources: candidate.observed.view_sources.clone(),
        target_binding: input.target_binding_key,
        storage_target: input.target_binding.clone(),
        full_overwrite: effects == AggregateResultPublication::Replace,
        can_incrementally_refresh: write == AggregateStateWrite::Incremental,
        nonaggregate_definition: None,
        nonaggregate_candidate: None,
        aggregate_state: Some(PlannedPrivateAggregateRefresh {
            reason,
            result: input.mv_definition,
            result_target: input.target_binding,
            result_schema: input.target_schema_observation.exact_schema().clone(),
            state_target: Some(exact_state),
            binding: input.binding,
            observation,
            baseline,
            replace_state_layout,
            candidate: *candidate,
            inputs,
            source_baseline,
            write,
            publication: effects,
            scan_costs,
            partition_replace,
            partition_scan_bytes,
            join_windows,
            union_windows,
            fan_in_windows,
            join_distinct_repair,
            scoped_repair,
            append_only,
            scoped_repair_estimate,
        }),
    })
}

fn authorize_state_layout(
    binding: &AggregateStateBinding,
    baseline: &AggregateRefreshBaseline,
    observed: AggregateStateLayoutReference,
) -> Result<(), MvApplicationError> {
    if Some(observed) == binding.layout
        && baseline
            .latest
            .as_ref()
            .is_none_or(|latest| latest.layout == observed)
    {
        return Ok(());
    }
    if baseline.latest.as_ref().is_some_and(|latest| {
        latest.layout == observed && latest.update == AggregateStateUpdate::Complete
    }) && baseline
        .effects(AggregateStateWrite::None, false, false)
        .is_ok_and(|effects| effects == AggregateResultPublication::Replace)
    {
        // A proved full T transition is published by a full S replacement.
        return Ok(());
    }
    Err(MvApplicationError::new(
        MvApplicationErrorKind::BindingInvalidated,
        "Aggregate state layout does not match the exact storage or a proved complete transition",
    ))
}

fn with_source_baseline(
    mut baseline: RefreshStateBaseline,
    binding: &BindingDocument,
    from: Option<&[PublicationInput]>,
) -> Result<RefreshStateBaseline, RefreshError> {
    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = &mut baseline;
    previous_sources.clear();
    if let Some(from) = from {
        if binding.occurrences.len() != from.len() {
            return Err(RefreshError::user(
                "Aggregate state has a different set of source occurrences",
            ));
        }
        for (source, input) in binding.occurrences.iter().zip(from) {
            if (source.occurrence_id, &source.object_id)
                != (input.relation_occurrence_id, &input.object_id)
            {
                return Err(RefreshError::user(
                    "Aggregate state names a different source object or occurrence",
                ));
            }
            previous_sources.push(RefreshStateBaselineSource {
                occurrence_id: SqlMvRelationOccurrenceId::new(source.occurrence_id),
                table: occurrence_table(source),
                semantic_revision: restore_exact_query_revision(
                    &input.object_id,
                    &input.native_data_version,
                )?,
            });
        }
    }
    Ok(baseline)
}

enum SourceWindow {
    Unchanged,
    Incremental { bytes: Option<u128> },
    NeedsComplete,
}

struct PreparedAggregateJoinWindows {
    windows: Vec<SqlMvPrivateAggregateSourceWindow>,
    reads: Vec<ConnectorPreparedSourceRead>,
}

impl PreparedAggregateJoinWindows {
    fn append_only_operand(
        &self,
        position: usize,
    ) -> Option<(
        &SqlMvPrivateAggregateSourceWindow,
        &ConnectorPreparedSourceRead,
    )> {
        if self.windows.len() != self.reads.len()
            || !self
                .windows
                .iter()
                .zip(&self.reads)
                .all(|(window, receipt)| {
                    let ConnectorReadSourceSelection::ChangeWindow(selection) =
                        receipt.request().selection()
                    else {
                        return false;
                    };
                    selection.from_snapshot_id() == window.from_snapshot
                        && selection.to_snapshot_id() == window.to_snapshot
                        && matches!(
                            (window.has_delta, receipt.window_facts()),
                            (
                                true,
                                Some(ConnectorChangeWindowFacts::Difference {
                                    negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                                    ..
                                })
                            ) | (false, Some(ConnectorChangeWindowFacts::NetZero(_)))
                        )
                })
        {
            return None;
        }
        self.windows.get(position).zip(self.reads.get(position))
    }
}

fn exact_branch_source_window(
    inventory: &crate::query_execution::mv_assembly::refresh_preparation::captured_sources::CapturedRefreshSources,
    occurrence: &BindingOccurrence,
    baseline: &RefreshStateBaseline,
) -> Result<
    Option<(
        SqlMvPrivateAggregateSourceWindow,
        ConnectorPreparedSourceRead,
    )>,
    RefreshError,
> {
    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = baseline;
    let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
    let Some(previous) = previous_sources
        .iter()
        .find(|entry| entry.occurrence_id == occurrence_id)
    else {
        return Ok(None);
    };
    let Some(ConnectorCanonicalReadPoint::Snapshot(Some(from))) =
        previous.semantic_revision.canonical_read_point()
    else {
        return Ok(None);
    };
    if previous.table != occurrence_table(occurrence) {
        return Err(RefreshError::user(
            "Aggregate branch window lost its exact original occurrence",
        ));
    }
    let current = inventory.require(&previous.table)?;
    let Some(to) = current.snapshot else {
        return Ok(None);
    };
    let Some(receipt) = current.receipt(Some(&previous.semantic_revision)) else {
        return Ok(None);
    };
    let has_delta = match receipt.window_facts() {
        Some(ConnectorChangeWindowFacts::Difference { .. })
            if permits_private_aggregate_delta(&receipt) =>
        {
            true
        }
        Some(facts @ ConnectorChangeWindowFacts::NetZero(_))
            if facts.permits(ConnectorReadSourceProjection::To) =>
        {
            false
        }
        _ => return Ok(None),
    };
    let window = SqlMvPrivateAggregateSourceWindow {
        occurrence: occurrence_id,
        table: current.table.clone(),
        qualifier: occurrence.qualifier_at_binding.clone(),
        from_snapshot: from,
        to_snapshot: to,
        has_delta,
        equivalent_context_from: (!has_delta).then_some(from),
    };
    Ok(Some((window, receipt)))
}

async fn prepare_join_windows(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    occurrences: [&BindingOccurrence; 2],
    baseline: &RefreshStateBaseline,
    context: &ConnectorRequestContext,
) -> Result<(Option<PreparedAggregateJoinWindows>, Option<u128>), RefreshError> {
    use crate::query_execution::mv_assembly::refresh_cost::manifest_scan_bytes;
    use novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest;

    let inventory = io.captured_sources();
    let mut windows = Vec::new();
    let mut receipts = Vec::new();
    for occurrence in occurrences {
        let Some((window, receipt)) = exact_branch_source_window(&inventory, occurrence, baseline)?
        else {
            return Ok((None, None));
        };
        receipts.push((inventory.require(&window.table)?, receipt));
        windows.push(window);
    }
    let [left, right] = windows.as_slice() else {
        unreachable!("two ordered JOIN windows")
    };
    let [(left_source, left_read), (right_source, right_read)] = receipts.as_slice() else {
        unreachable!("two ordered JOIN receipts")
    };
    let mut bytes = Some(0u128);
    if left.has_delta {
        let volume = if right.has_delta {
            let original = right_read.request();
            let revision = original.from_revision().ok_or_else(|| {
                RefreshError::user("Aggregate JOIN lost the exact context From revision")
            })?;
            if !right_read.permits(ConnectorReadSourceProjection::From) {
                return Ok((None, None));
            }
            let request = ConnectorReadSourcePreparationRequest::snapshot(
                original.name().clone(),
                original.observed_table().clone(),
                original.observed_source_facts().clone(),
                original.object_id().clone(),
                right.from_snapshot,
                revision.clone(),
            );
            let historical = io
                .source_read(source, &right_source.planning_pin, request, context.clone())
                .await?;
            if historical.request().to_revision() != revision
                || historical.request().object_id() != original.object_id()
            {
                return Err(RefreshError::user(
                    "Aggregate JOIN cost read a different historical context",
                ));
            }
            manifest_scan_bytes(
                io,
                &right_source.planning_pin,
                historical.to_metadata(),
                context,
            )
            .await?
        } else {
            manifest_scan_bytes(
                io,
                &right_source.planning_pin,
                right_read.to_metadata(),
                context,
            )
            .await?
        };
        bytes = volume;
    }
    if right.has_delta {
        let volume = manifest_scan_bytes(
            io,
            &left_source.planning_pin,
            left_read.to_metadata(),
            context,
        )
        .await?;
        bytes = bytes
            .zip(volume)
            .and_then(|(left, right)| left.checked_add(right));
    }
    Ok((
        Some(PreparedAggregateJoinWindows {
            windows,
            reads: receipts.into_iter().map(|(_, receipt)| receipt).collect(),
        }),
        bytes,
    ))
}

fn prepare_fan_in_windows(
    io: &MvRefreshPreparationIo,
    binding: &BindingDocument,
    baseline: &RefreshStateBaseline,
    context: &ConnectorRequestContext,
) -> Result<Option<Vec<SqlMvPrivateAggregateSourceWindow>>, RefreshError> {
    let inventory = io.captured_sources();
    let mut windows = Vec::with_capacity(binding.occurrences.len());
    for occurrence in &binding.occurrences {
        context.original_operation_control().check_active()?;
        let Some((window, _)) = exact_branch_source_window(&inventory, occurrence, baseline)?
        else {
            return Ok(None);
        };
        windows.push(window);
    }
    Ok(windows
        .iter()
        .any(|window| window.has_delta)
        .then_some(windows))
}

async fn prepare_union_windows(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    binding: &BindingDocument,
    roster: &[novarocks_sql::planning::mv::SqlMvPersistenceUnionBranchFacts],
    baseline: &RefreshStateBaseline,
    context: &ConnectorRequestContext,
) -> Result<(Option<Vec<SqlMvPrivateAggregateBranchWindow>>, Option<u128>), RefreshError> {
    if !roster
        .iter()
        .flat_map(|branch| branch.relation_occurrence_ids())
        .map(|id| id.get())
        .eq(binding
            .occurrences
            .iter()
            .map(|occurrence| occurrence.occurrence_id))
    {
        return Err(RefreshError::user(
            "Aggregate UNION branch roster differs from its original binding",
        ));
    }
    let inventory = io.captured_sources();
    let mut occurrences = binding.occurrences.iter();
    let mut windows = Vec::with_capacity(roster.len());
    let mut context_bytes = Some(0u128);
    for branch in roster {
        context.original_operation_control().check_active()?;
        let ordered = occurrences
            .by_ref()
            .take(branch.relation_occurrence_ids().len())
            .collect::<Vec<_>>();
        let window = match ordered.as_slice() {
            [occurrence] => {
                let Some((window, _)) =
                    exact_branch_source_window(&inventory, occurrence, baseline)?
                else {
                    return Ok((None, None));
                };
                SqlMvPrivateAggregateBranchWindow::Single(window)
            }
            [left, right] => {
                let (prepared, bytes) =
                    prepare_join_windows(io, source, [left, right], baseline, context).await?;
                let Some(prepared) = prepared else {
                    return Ok((None, None));
                };
                context_bytes = context_bytes
                    .zip(bytes)
                    .and_then(|(total, branch)| total.checked_add(branch));
                let [left, right]: [SqlMvPrivateAggregateSourceWindow; 2] =
                    prepared.windows.try_into().map_err(|_| {
                        RefreshError::user(
                            "Aggregate UNION JOIN requires its two exact original windows",
                        )
                    })?;
                SqlMvPrivateAggregateBranchWindow::Join([left, right])
            }
            _ => {
                return Err(RefreshError::user(
                    "Aggregate UNION lost its original arm arity",
                ));
            }
        };
        windows.push(window);
    }
    if !windows
        .iter()
        .any(SqlMvPrivateAggregateBranchWindow::has_delta)
    {
        return Ok((None, None));
    }
    Ok((Some(windows), context_bytes))
}

fn permits_private_aggregate_delta(receipt: &ConnectorPreparedSourceRead) -> bool {
    receipt.window_facts().is_some_and(|facts| {
        matches!(facts, ConnectorChangeWindowFacts::Difference { .. })
            && facts.permits(ConnectorReadSourceProjection::Delta)
            && facts.permits(ConnectorReadSourceProjection::To)
    })
}

fn prepare_private_aggregate_source_window(
    io: &MvRefreshPreparationIo,
    binding: &BindingDocument,
    baseline: &RefreshStateBaseline,
    state_head: Option<i64>,
) -> Result<Option<PreparedPrivateAggregateSourceWindow>, RefreshError> {
    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = baseline;
    let ([occurrence], [previous], Some(state_head)) = (
        binding.occurrences.as_slice(),
        previous_sources.as_slice(),
        state_head,
    ) else {
        return Ok(None);
    };
    let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
    if previous.occurrence_id != occurrence_id || previous.table != occurrence_table(occurrence) {
        return Err(RefreshError::user(
            "Aggregate delta predecessor does not match its source occurrence",
        ));
    }
    let Some(ConnectorCanonicalReadPoint::Snapshot(Some(from))) =
        previous.semantic_revision.canonical_read_point()
    else {
        return Ok(None);
    };
    let inventory = io.captured_sources();
    let current = inventory.require(&previous.table)?;
    let Some(to) = current.snapshot else {
        return Ok(None);
    };
    let Some(receipt) = current.receipt(Some(&previous.semantic_revision)) else {
        return Ok(None);
    };
    let original = receipt.request();
    let ConnectorReadSourceSelection::ChangeWindow(selection) = original.selection() else {
        return Ok(None);
    };
    if from == to || !permits_private_aggregate_delta(&receipt) {
        return Ok(None);
    }
    if selection.from_snapshot_id() != from
        || selection.to_snapshot_id() != to
        || original.object_id() != &current.object
        || original.observed_table() != &current.observed.table
        || original.from_revision() != Some(&previous.semantic_revision)
        || original.to_revision() != &current.revision
    {
        return Err(RefreshError::user(
            "Aggregate delta source receipt does not match its frozen endpoints",
        ));
    }
    Ok(Some(PreparedPrivateAggregateSourceWindow {
        window: SqlMvPrivateAggregateSourceWindow {
            occurrence: occurrence_id,
            table: current.table.clone(),
            qualifier: occurrence.qualifier_at_binding.clone(),
            from_snapshot: from,
            to_snapshot: to,
            has_delta: true,
            equivalent_context_from: None,
        },
        receipt,
        state_head,
    }))
}

async fn exact_null_append_rows(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    candidate: &RefreshBindingCandidate,
    repair: &PreparedPrivateAggregateSourceWindow,
    operand: &ast::Ident,
    context: &ConnectorRequestContext,
) -> Result<Option<u64>, RefreshError> {
    if repair.append_only_facts().is_none() {
        return Ok(None);
    }
    exact_null_rows_at_to(
        io,
        ports,
        candidate,
        OriginalNullOperand {
            position: 0,
            window: &repair.window,
            receipt: &repair.receipt,
            operand,
        },
        context,
    )
    .await
}

struct OriginalNullOperand<'a> {
    position: usize,
    window: &'a SqlMvPrivateAggregateSourceWindow,
    receipt: &'a ConnectorPreparedSourceRead,
    operand: &'a ast::Ident,
}

async fn exact_null_rows_at_to(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    candidate: &RefreshBindingCandidate,
    input: OriginalNullOperand<'_>,
    context: &ConnectorRequestContext,
) -> Result<Option<u64>, RefreshError> {
    use novarocks_mv::persistence::codec::SourceNodeKind;

    let OriginalNullOperand {
        position,
        window,
        receipt,
        operand,
    } = input;
    let Some((occurrence, observed)) = candidate
        .observed
        .document
        .occurrences
        .get(position)
        .zip(candidate.observed.relations.get(position))
    else {
        return Ok(None);
    };
    if occurrence.occurrence_id != window.occurrence.get()
        || observed.occurrence_id != occurrence.occurrence_id
        || observed.connector_object_id.as_ref() != occurrence.object_id.as_bytes()
    {
        return Ok(None);
    }
    let mut fields = observed.fields.iter().filter(|field| {
        if operand.quoted {
            field.field_name == operand.value
        } else {
            field.field_name.eq_ignore_ascii_case(&operand.value)
        }
    });
    let Some(field) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some()
        || !matches!(&field.source_type, ConnectorSourceType::Iceberg(iceberg)
            if iceberg.nodes() == [IcebergSourceTypeNode::Primitive(IcebergSourcePrimitive::Long)])
        || !occurrence.paths.iter().any(|path| {
            matches!(&path.nodes[..], [node] if node.kind == SourceNodeKind::Scalar
                && node.field_id.as_bytes() == field.connector_field_id.as_ref())
                && path.leaf_type == field.source_type
        })
    {
        return Ok(None);
    }
    let sources = io.captured_sources();
    let captured = sources.require(&window.table)?;
    let read = receipt.request();
    if read.object_id() != &captured.object
        || read.observed_table() != &captured.observed.table
        || read.to_revision() != &captured.revision
        || captured.snapshot != Some(window.to_snapshot)
    {
        return Err(RefreshError::user(
            "Aggregate null statistics lost their original To source binding",
        ));
    }
    let to = receipt.to_metadata();
    let schema = crate::mv::domain::storage_observation::observe_source_schema(
        ports.storage_observation(),
        &captured.planning_pin,
        to,
        context.clone(),
    )?;
    if schema.table() != &to.identity
        || schema.table_object_id() != read.object_id()
        || schema.selected_snapshot_id() != Some(window.to_snapshot)
        || to.version.as_ref() != Some(schema.schema_version())
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "DISTINCT repair statistics schema differs from the frozen To observation",
        )
        .into());
    }
    // The statistics metric keys use a connector-normalized name. Verify that
    // this name still selects exactly one field and that its typed connector name
    // agrees with the original SQL-bound operand at the original ordinal.
    let mut exact_fields = schema
        .fields()
        .iter()
        .filter(|candidate| candidate.name.eq_ignore_ascii_case(&field.field_name));
    let Some(exact) = exact_fields.next() else {
        return Ok(None);
    };
    if exact_fields.next().is_some()
        || exact.ordinal != field.field_ordinal
        || exact.field_id.as_bytes() != field.connector_field_id.as_ref()
        || exact.source_type != field.source_type
    {
        return Ok(None);
    }
    let Some(version) = to.statistics_data_version.as_ref() else {
        return Ok(None);
    };
    let null_count = StatisticsMetric::NullCount {
        column: Arc::from(exact.name.as_str()),
    };
    let Some(evidence) = io
        .content_statistics(
            &captured.planning_pin,
            to,
            StatisticsMetricRequest::try_new(vec![StatisticsMetric::RowCount, null_count.clone()])?,
            context,
        )
        .await?
    else {
        return Ok(None);
    };
    Ok(prove_all_null_rows(&evidence, version, &null_count))
}

fn prove_all_null_rows(
    evidence: &StatisticsEvidence,
    version: &StatisticsDataVersion,
    null_count: &StatisticsMetric,
) -> Option<u64> {
    if evidence.data_version() != version
        || evidence.row_coverage() != StatisticsRowCoverage::AllVisibleRows
    {
        return None;
    }
    let exact = |metric: &StatisticsMetric| -> Option<u64> {
        let StatisticsMetricState::Available(observed) = evidence.metrics().get(metric)? else {
            return None;
        };
        if observed.basis_version() != version
            || observed.source() != &StatisticsMetricSource::CurrentManifest
            || observed.numeric_nature() != StatisticsNumericNature::Exact
        {
            return None;
        }
        match observed.value() {
            StatisticsMetricValue::U64(value) => Some(*value),
            _ => None,
        }
    };
    let rows = exact(&StatisticsMetric::RowCount)?;
    (rows > 0 && rows == exact(null_count)?).then_some(rows)
}

#[derive(Clone, Copy)]
struct AggregateScanCosts {
    delta: Option<u128>,
    complete: Option<u128>,
    partition: Option<u128>,
    full_to: Option<u128>,
}

impl AggregateScanCosts {
    fn estimate_scoped_repair(
        self,
        exact_window: bool,
        competing_maintenance: Option<Option<u128>>,
        exact_to: Option<(AggregateScopedRepairToBasis, u128)>,
    ) -> AggregateScopedRepairEstimate {
        use AggregateScopedRepairExclusion::*;

        let (to_basis, to_read_bytes) = exact_to.map_or(
            (AggregateScopedRepairToBasis::FullManifest, self.full_to),
            |(basis, bytes)| (basis, Some(bytes)),
        );
        let total = self
            .delta
            .zip(to_read_bytes)
            .and_then(|(delta, to)| delta.checked_add(to));
        let exclusion = match (
            exact_window,
            to_read_bytes,
            total,
            self.complete,
            competing_maintenance,
        ) {
            (false, ..) => Some(NoExactSourceWindow),
            (_, None, ..) => Some(ToReadVolumeUnknown),
            (_, _, None, ..) | (_, _, _, _, Some(None)) => Some(IncrementalReadVolumeUnknown),
            (_, _, _, None, _) => Some(CompleteReadVolumeUnknown),
            (_, _, Some(repair), Some(complete), _) if repair >= complete => {
                Some(CompletePreferred)
            }
            (_, _, Some(repair), _, Some(Some(other))) if repair >= other => {
                Some(ExistingMaintenancePreferred)
            }
            _ => None,
        };
        AggregateScopedRepairEstimate {
            to_basis,
            to_read_bytes,
            total_read_bytes: total,
            exclusion,
        }
    }
}

async fn aggregate_scan_costs(
    io: &MvRefreshPreparationIo,
    binding: &BindingDocument,
    result: Option<&MvTargetBinding>,
    state: &MvTargetBinding,
    state_lookups: usize,
    delta_source_bytes: Option<u128>,
    partition_source_bytes: Option<u128>,
    context: &ConnectorRequestContext,
) -> Result<AggregateScanCosts, RefreshError> {
    use crate::query_execution::mv_assembly::refresh_cost::manifest_scan_bytes;

    let state_bytes =
        manifest_scan_bytes(io, state.planning_pin(), state.metadata(), context).await?;
    let result_bytes = match result {
        Some(result) => {
            manifest_scan_bytes(io, result.planning_pin(), result.metadata(), context).await?
        }
        None => Some(0),
    };
    let apply = state_bytes.zip(result_bytes).and_then(|(state, result)| {
        // ContentApply matches file positions once across the complete signed bag.
        state.checked_add(result)
    });
    let delta =
        apply
            .zip(state_bytes)
            .zip(delta_source_bytes)
            .and_then(|((apply, state), source)| {
                source
                    .checked_add(apply)?
                    .checked_add(state.checked_mul(state_lookups as u128)?)
            });
    let partition = apply
        .zip(state_bytes)
        .zip(partition_source_bytes)
        .and_then(|((apply, state), source)| source.checked_add(apply)?.checked_add(state));
    let captured = io.captured_sources();
    let mut source_bytes = Some(0u128);
    for occurrence in &binding.occurrences {
        let source = captured.require(&occurrence_table(occurrence))?;
        let metadata = source.sql_metadata()?;
        let bytes = manifest_scan_bytes(io, &source.planning_pin, &metadata, context).await?;
        source_bytes = source_bytes
            .zip(bytes)
            .and_then(|(total, bytes)| total.checked_add(bytes));
    }
    let complete = source_bytes
        .zip(state_bytes)
        .and_then(|(source, state)| source.checked_add(state));
    Ok(AggregateScanCosts {
        delta,
        complete,
        partition,
        full_to: source_bytes,
    })
}

async fn prepare_source_window(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    binding: &BindingDocument,
    baseline: &RefreshStateBaseline,
    context: &ConnectorRequestContext,
) -> Result<SourceWindow, RefreshError> {
    io.capture_refresh_sources(source, binding, baseline, false, context)
        .await?;
    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = baseline;
    let sources = io.captured_sources();
    let mut any_change = false;
    let mut bytes = Some(0u128);
    for previous in previous_sources {
        let current = sources.require(&previous.table)?;
        if previous.semantic_revision == current.revision {
            continue;
        }
        if current.snapshot.is_none() {
            return Ok(SourceWindow::NeedsComplete);
        }
        if previous.semantic_revision.canonical_read_point()
            == Some(ConnectorCanonicalReadPoint::Snapshot(None))
        {
            return Ok(SourceWindow::NeedsComplete);
        }
        let receipt = current
            .receipt(Some(&previous.semantic_revision))
            .ok_or_else(|| RefreshError::user("Aggregate refresh lost its frozen source window"))?;
        match receipt.window_facts() {
            Some(ConnectorChangeWindowFacts::NetZero(_)) => {}
            Some(ConnectorChangeWindowFacts::Difference { volume, .. }) => {
                any_change = true;
                bytes = bytes.and_then(|bytes| bytes.checked_add(volume.source_data_file_bytes));
            }
            Some(ConnectorChangeWindowFacts::NotIncremental(_)) => {
                return Ok(SourceWindow::NeedsComplete);
            }
            None => {
                return Err(RefreshError::user(
                    "Aggregate refresh lacks connector change facts",
                ));
            }
        }
    }
    if any_change {
        Ok(SourceWindow::Incremental { bytes })
    } else {
        Ok(SourceWindow::Unchanged)
    }
}

#[cfg(test)]
mod distinct_repair_cost_tests {
    use super::*;
    use novarocks_connector_types::{StatisticsEvidenceRevision, StatisticsMetricObservation};

    #[test]
    fn exact_to_manifest_count_requires_both_metrics_over_all_queried_rows() {
        let current = StatisticsDataVersion::new(b"To".as_slice().into());
        let stale = StatisticsDataVersion::new(b"From".as_slice().into());
        let nulls = StatisticsMetric::NullCount {
            column: Arc::from("operand"),
        };
        let observation = |value, basis, source, nature| {
            StatisticsMetricState::Available(StatisticsMetricObservation::new(
                StatisticsMetricValue::U64(value),
                basis,
                source,
                nature,
            ))
        };
        let prove = |coverage, null_observation| {
            let mut metrics = BTreeMap::from([(
                StatisticsMetric::RowCount,
                observation(
                    17,
                    current.clone(),
                    StatisticsMetricSource::CurrentManifest,
                    StatisticsNumericNature::Exact,
                ),
            )]);
            if let Some(count) = null_observation {
                metrics.insert(nulls.clone(), count);
            }
            let evidence = StatisticsEvidence::try_new(
                current.clone(),
                StatisticsEvidenceRevision::new(b"metrics".as_slice().into()),
                coverage,
                metrics,
            )
            .unwrap();
            prove_all_null_rows(&evidence, &current, &nulls)
        };
        let exact = observation(
            17,
            current.clone(),
            StatisticsMetricSource::CurrentManifest,
            StatisticsNumericNature::Exact,
        );
        let full = StatisticsRowCoverage::AllVisibleRows;
        assert_eq!(prove(full, Some(exact.clone())), Some(17));
        assert_eq!(prove(StatisticsRowCoverage::PartialRows, Some(exact)), None);
        assert_eq!(prove(full, None), None);
        for (count, basis, source, nature) in [
            (
                16,
                current.clone(),
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::Exact,
            ),
            (
                17,
                stale,
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::Exact,
            ),
            (
                17,
                current.clone(),
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::UpperBound,
            ),
            (
                17,
                current.clone(),
                StatisticsMetricSource::ConnectorArtifact,
                StatisticsNumericNature::Exact,
            ),
        ] {
            assert_eq!(
                prove(full, Some(observation(count, basis, source, nature))),
                None
            );
        }
    }

    #[test]
    fn full_to_is_charged_even_with_required_scope_and_complete_wins() {
        let cost = AggregateScanCosts {
            delta: Some(27),
            complete: Some(107),
            partition: None,
            full_to: Some(100),
        };
        let estimate = cost.estimate_scoped_repair(true, None, None);
        assert_eq!(estimate.to_read_bytes, Some(100));
        assert_eq!(estimate.total_read_bytes, Some(127));
        assert_eq!(
            estimate.exclusion,
            Some(AggregateScopedRepairExclusion::CompletePreferred)
        );
    }

    #[test]
    fn proved_all_null_append_can_win_the_normal_read_cost_comparison() {
        let cost = AggregateScanCosts {
            delta: Some(27),
            complete: Some(107),
            partition: None,
            full_to: Some(100),
        };
        let proof = Some((AggregateScopedRepairToBasis::AllNullAppend { rows: 900 }, 0));
        let estimate = cost.estimate_scoped_repair(true, None, proof);
        assert_eq!(
            estimate.to_basis,
            AggregateScopedRepairToBasis::AllNullAppend { rows: 900 }
        );
        assert_eq!(estimate.to_read_bytes, Some(0));
        assert_eq!(estimate.total_read_bytes, Some(27));
        assert_eq!(estimate.exclusion, None);
        let equally_cheap = cost.estimate_scoped_repair(true, Some(Some(27)), proof);
        assert_eq!(
            equally_cheap.exclusion,
            Some(AggregateScopedRepairExclusion::ExistingMaintenancePreferred)
        );
    }

    #[test]
    fn exact_partition_to_is_charged_in_full_under_the_normal_cost_comparison() {
        let cost = AggregateScanCosts {
            delta: Some(27),
            complete: Some(107),
            partition: None,
            full_to: Some(100),
        };
        let basis = AggregateScopedRepairToBasis::IdentityPartitionSlice { partitions: 1 };
        let estimate = cost.estimate_scoped_repair(true, None, Some((basis, 22)));
        assert_eq!(estimate.to_basis, basis);
        assert_eq!(estimate.to_read_bytes, Some(22));
        assert_eq!(estimate.total_read_bytes, Some(49));
        assert_eq!(estimate.exclusion, None);
        assert_eq!(
            cost.estimate_scoped_repair(true, Some(Some(48)), Some((basis, 22)))
                .exclusion,
            Some(AggregateScopedRepairExclusion::ExistingMaintenancePreferred)
        );
        assert_eq!(
            cost.estimate_scoped_repair(true, None, Some((basis, 80)))
                .exclusion,
            Some(AggregateScopedRepairExclusion::CompletePreferred)
        );
    }

    #[test]
    fn unavailable_manifest_volume_and_overflow_do_not_quote_a_discount() {
        let cost = AggregateScanCosts {
            delta: Some(u128::MAX),
            complete: Some(u128::MAX),
            partition: None,
            full_to: None,
        };
        let unknown_to = cost.estimate_scoped_repair(true, None, None);
        assert_eq!(unknown_to.total_read_bytes, None);
        assert_eq!(
            unknown_to.exclusion,
            Some(AggregateScopedRepairExclusion::ToReadVolumeUnknown)
        );
        let overflow = AggregateScanCosts {
            full_to: Some(1),
            ..cost
        }
        .estimate_scoped_repair(true, None, None);
        assert_eq!(overflow.total_read_bytes, None);
        assert_eq!(
            overflow.exclusion,
            Some(AggregateScopedRepairExclusion::IncrementalReadVolumeUnknown)
        );
    }

    #[test]
    fn cost_cannot_authorize_a_missing_original_window() {
        let cost = AggregateScanCosts {
            delta: Some(12),
            complete: Some(100),
            partition: None,
            full_to: Some(0),
        };
        assert_eq!(
            cost.estimate_scoped_repair(false, None, None).exclusion,
            Some(AggregateScopedRepairExclusion::NoExactSourceWindow),
        );
    }
}
