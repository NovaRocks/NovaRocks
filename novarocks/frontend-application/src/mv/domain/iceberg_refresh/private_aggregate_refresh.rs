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
use novarocks_mv_application::aggregate_refresh::{
    AggregateRefreshBaseline, AggregateRefreshTarget, AggregateResultPublication,
    AggregateStateWrite,
};
use novarocks_mv_application::persistence::{
    aggregate_state::{AggregateStateBinding, AggregateStateLayoutReference, AggregateStateUpdate},
    codec::{BindingDocument, PublicationInput},
    documents::MvDocumentError,
    publication_facts::MvPublicationInputs,
};
use novarocks_spi::connector::{
    ConnectorCanonicalReadPoint, ConnectorChangeWindowFacts, ConnectorRequestContext,
};
use novarocks_sql::planning::mv::first_refresh::{
    SqlMvPrivateAggregateSourceWindow, private_aggregate_join_incremental_available,
};

pub(crate) struct PrivateAggregateRefreshRequest {
    pub(crate) target: MvTarget,
    pub(crate) target_binding: MvTargetBinding,
    pub(crate) target_schema_observation: MvSchemaValidationObservation,
    pub(crate) target_binding_key: ConnectorProviderBindingKey,
    pub(crate) mv_definition: StoredKeyedMvProjection,
    pub(crate) observed_current:
        novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    pub(crate) binding: AggregateStateBinding,
    pub(crate) result_baseline: RefreshStateBaseline,
    pub(crate) force_full: bool,
    pub(crate) explicit_rebuild: bool,
    pub(crate) ordinary_refresh: bool,
}

pub(crate) async fn plan_private_aggregate_refresh(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    mut input: PrivateAggregateRefreshRequest,
    context: &ConnectorRequestContext,
) -> Result<PlannedRequestedRefresh, RefreshError> {
    use crate::query_execution::mv_assembly::refresh_preparation::io_gate::document_error;

    let publication = input.observed_current.servable_publication();
    let target = if let Some(publication) = publication {
        AggregateRefreshTarget::Published(publication)
    } else if input.observed_current.is_never_published() {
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
    let observation = io
        .observe_aggregate_state(
            &documents,
            crate::mv::domain::staged_create::keyed_request(
                &documents,
                state_table.clone(),
                state_object,
                context.clone(),
            ),
            result_view.object_id.clone(),
            publication.and_then(|publication| publication.state_snapshot),
        )
        .await;
    let mut observation = match observation {
        Ok(observed) => Some(observed),
        Err(novarocks_spi::connector::KeyedDocumentReadError::Invalid(ref cause))
            if input.explicit_rebuild
                && (cause.is_table_object_binding_failure()
                    || cause.kind() == ConnectorErrorKind::CorruptData) =>
        {
            None
        }
        Err(error) => return Err(document_error(MvDocumentError::KeyedStorage(error)).into()),
    };
    let mut baseline = match &observation {
        Some(observation) => {
            AggregateRefreshBaseline::observe(target, observation).map_err(document_error)?
        }
        None => AggregateRefreshBaseline::for_replacement(),
    };
    let mut exact_state = if let Some(observed) = observation.as_ref() {
        let state = io
            .target_binding_with_lease(
                source.storage_observation(),
                &TableIdentity::new(
                    state_table.instance_id.as_str(),
                    &state_table.namespace,
                    &state_table.table,
                ),
                input.target_binding.planning_pin().clone(),
                context,
            )
            .await?;
        let documents = documents
            .project_keyed_documents_from_observed(state.metadata(), context.clone())
            .map_err(|error| document_error(MvDocumentError::KeyedStorage(error)))?;
        if documents.metadata_version != observed.current.metadata_version
            || documents.object_id != observed.current.object_id
        {
            return Err(RefreshError(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "Aggregate state main changed during refresh preparation",
            )));
        }
        Some(state)
    } else {
        None
    };
    #[cfg(novarocks_dev_controls)]
    io.aggregate_state_observed().await?;
    let RefreshBindingObservation::Complete(mut candidate) = prepare_refresh_binding_candidate(
        io,
        source,
        &input.mv_definition,
        &input.target_binding,
        &input.target_schema_observation,
        context,
    )
    .await?
    else {
        return Err(RefreshError::user(
            "Aggregate MV definition no longer binds to its exact result storage",
        ));
    };
    if let Some(state) = exact_state.as_ref() {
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
        let version = crate::mv::domain::staged_create::create_original::private_aggregate_create::bind_observed_state_layout(
            sql_layout, schema.exact_schema(),
        );
        match version.and_then(|version| {
            let reference =
                AggregateStateLayoutReference::from_version(&version).map_err(document_error)?;
            authorize_state_layout(&input.binding, &baseline, reference)?;
            Ok((version, reference))
        }) {
            Ok((version, reference)) if reference != input.binding.layout => {
                input.binding.layout = reference;
                candidate.observed.document.aggregate_state = Some(input.binding.clone());
                candidate.versions = novarocks_mv_application::persistence::keyed_documents::build_private_aggregate_keyed_versions(
                    input.mv_definition.facts.definition(),
                    &candidate.interpretation,
                    candidate.observed.document.clone(),
                    candidate.versions.mapping_document.clone(),
                    version,
                ).map_err(document_error)?;
            }
            Ok(_) => {}
            Err(_) if input.explicit_rebuild => {
                baseline = AggregateRefreshBaseline::for_replacement();
                observation = None;
                exact_state = None;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let binding = &candidate.observed.document;
    let layout = candidate
        .aggregate_sql_layout
        .as_ref()
        .ok_or_else(|| RefreshError::user("Aggregate refresh has no SQL state layout"))?;
    let availability =
        novarocks_sql::planning::mv::first_refresh::private_aggregate_plan_availability(
            candidate.canonical_query(),
            layout,
        );
    let join_available =
        private_aggregate_join_incremental_available(candidate.canonical_query(), layout);
    let inputs = MvPublicationInputs::freeze(binding, &candidate.observed.revisions)
        .map_err(RefreshError::user)?;
    let same_source_endpoints = baseline.from.as_deref() == Some(inputs.inputs());
    let predecessor = if input.explicit_rebuild {
        None
    } else {
        baseline.from.as_deref()
    };
    let source_baseline =
        with_source_baseline(input.result_baseline.clone(), binding, predecessor)?;
    let mut incremental_source_bytes = None;
    let mut write = if input.explicit_rebuild {
        AggregateStateWrite::ExplicitRebuild
    } else if same_source_endpoints && input.ordinary_refresh {
        AggregateStateWrite::None
    } else if input.force_full || baseline.from.is_none() {
        AggregateStateWrite::Complete
    } else {
        match prepare_source_window(io, source, binding, &source_baseline, context).await? {
            SourceWindow::Unchanged => AggregateStateWrite::None,
            SourceWindow::Incremental { bytes: Some(bytes) }
                if availability.can_apply_incremental()
                    || join_available
                    || candidate.aggregate_partition_isolation.is_some() =>
            {
                incremental_source_bytes = Some(bytes);
                AggregateStateWrite::Incremental
            }
            SourceWindow::Incremental { .. } => AggregateStateWrite::Complete,
            SourceWindow::NeedsComplete => AggregateStateWrite::Complete,
        }
    };
    if matches!(
        write,
        AggregateStateWrite::None | AggregateStateWrite::Incremental
    ) && let Some(publication) = publication
        && baseline.from.as_deref() != Some(publication.inputs.as_slice())
    {
        let published = with_source_baseline(
            input.result_baseline.clone(),
            binding,
            Some(&publication.inputs),
        )?;
        if matches!(
            prepare_source_window(io, source, binding, &published, context).await?,
            SourceWindow::NeedsComplete
        ) {
            write = AggregateStateWrite::Complete;
        }
    }
    let mut effects = baseline
        .effects(write, same_source_endpoints, input.ordinary_refresh)
        .map_err(document_error)?;
    let state_target = if matches!(
        effects.publication,
        AggregateResultPublication::ApplyChanges { .. } | AggregateResultPublication::Replace
    ) {
        exact_state
    } else {
        None
    };
    let mut scan_costs = None;
    let mut partition_replace = None;
    let mut partition_scan_bytes = None;
    let mut join_windows = None;
    if write == AggregateStateWrite::Incremental {
        let state = state_target
            .as_ref()
            .ok_or_else(|| RefreshError::user("Aggregate incremental cost has no state target"))?;
        let scoped = crate::query_execution::mv_assembly::partition_replace::prepare_aggregate_partition_replace(
            io, source, &candidate, &source_baseline, context,
        ).await?;
        let mut delta_source_bytes =
            Some(incremental_source_bytes.expect("incremental source volume"));
        if join_available {
            let (windows, context_bytes) =
                prepare_join_windows(io, source, binding, &source_baseline, context).await?;
            join_windows = windows;
            delta_source_bytes = delta_source_bytes
                .zip(context_bytes)
                .and_then(|(delta, context)| delta.checked_add(context));
        }
        let delta_available = availability.can_apply_incremental() || join_windows.is_some();
        let use_partition = scoped.as_ref().is_some_and(|scope| {
            !delta_available
                || delta_source_bytes.is_some_and(|bytes| scope.volume.file_size_in_bytes < bytes)
        });
        let (delta, complete, partition) = aggregate_scan_costs(
            io,
            binding,
            &input.target_binding,
            state,
            delta_source_bytes,
            scoped.as_ref().map(|scope| scope.volume.file_size_in_bytes),
            context,
        )
        .await?;
        let maintenance = if use_partition { partition } else { delta };
        if (!use_partition && !delta_available)
            || maintenance
                .zip(complete)
                .is_some_and(|(maintenance, complete)| maintenance >= complete)
        {
            write = AggregateStateWrite::Complete;
            effects = baseline
                .effects(write, same_source_endpoints, input.ordinary_refresh)
                .map_err(document_error)?;
        } else if use_partition {
            partition_replace = scoped;
        }
        scan_costs = Some((delta, complete));
        partition_scan_bytes = partition;
        tracing::debug!(catalog = %state_table.instance_id.as_str(), table = %state_table.table,
            delta_scan_bytes = ?delta, complete_scan_bytes = ?complete, partition_scan_bytes = ?partition,
            partition_replace = partition_replace.is_some(), strategy = ?write,
            "Selected private aggregate refresh strategy using its exact scan volumes");
    }
    if matches!(
        write,
        AggregateStateWrite::Complete | AggregateStateWrite::ExplicitRebuild
    ) {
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
    let decision = match effects.publication {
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
                mv_id: Some(input.mv_definition.mv_id),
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
        target_binding: input.target_binding_key,
        full_overwrite: effects.publication == AggregateResultPublication::Replace,
        explicit_recovery: None,
        can_incrementally_refresh: write == AggregateStateWrite::Incremental,
        replay: None,
        original_current: input.observed_current,
        rebuild: None,
        aggregate_state: Some(PlannedPrivateAggregateRefresh {
            result: input.mv_definition,
            result_target: input.target_binding,
            result_schema: input.target_schema_observation.exact_schema().clone(),
            state_target,
            binding: input.binding,
            observation,
            baseline,
            candidate: *candidate,
            inputs,
            source_baseline,
            write,
            effects,
            scan_costs,
            partition_replace,
            partition_scan_bytes,
            join_windows,
        }),
    })
}

fn authorize_state_layout(
    binding: &AggregateStateBinding,
    baseline: &AggregateRefreshBaseline,
    observed: AggregateStateLayoutReference,
) -> Result<(), MvApplicationError> {
    if observed == binding.layout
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
        .is_ok_and(|effects| effects.publication == AggregateResultPublication::Replace)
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

async fn prepare_join_windows(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    binding: &BindingDocument,
    baseline: &RefreshStateBaseline,
    context: &ConnectorRequestContext,
) -> Result<(Option<Vec<SqlMvPrivateAggregateSourceWindow>>, Option<u128>), RefreshError> {
    use crate::query_execution::mv_assembly::refresh_cost::manifest_scan_bytes;
    use novarocks_spi::connector::read_stack::{
        ConnectorReadSourcePreparationRequest, ConnectorReadSourceProjection,
    };

    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = baseline;
    let [left, right] = binding.occurrences.as_slice() else {
        return Ok((None, None));
    };
    let inventory = io.captured_sources();
    let mut windows = Vec::new();
    let mut receipts = Vec::new();
    for occurrence in [left, right] {
        let occurrence_id = SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
        let Some(previous) = previous_sources
            .iter()
            .find(|previous| previous.occurrence_id == occurrence_id)
        else {
            return Ok((None, None));
        };
        let Some(ConnectorCanonicalReadPoint::Snapshot(Some(from))) =
            previous.semantic_revision.canonical_read_point()
        else {
            return Ok((None, None));
        };
        let current = inventory.require(&previous.table)?;
        let Some(to) = current.snapshot else {
            return Ok((None, None));
        };
        let Some(receipt) = current.receipt(Some(&previous.semantic_revision)) else {
            return Ok((None, None));
        };
        let has_delta = match receipt.window_facts() {
            Some(ConnectorChangeWindowFacts::Difference { .. }) => true,
            Some(ConnectorChangeWindowFacts::NetZero(_)) => false,
            _ => return Ok((None, None)),
        };
        windows.push(SqlMvPrivateAggregateSourceWindow {
            occurrence: occurrence_id,
            table: current.table.clone(),
            qualifier: occurrence.qualifier_at_binding.clone(),
            from_snapshot: from,
            to_snapshot: to,
            has_delta,
            equivalent_context_from: (!has_delta).then_some(from),
        });
        receipts.push((current, receipt));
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
            if !right_read
                .window_facts()
                .is_some_and(|facts| facts.permits(ConnectorReadSourceProjection::From))
            {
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
    Ok((Some(windows), bytes))
}

async fn aggregate_scan_costs(
    io: &MvRefreshPreparationIo,
    binding: &BindingDocument,
    result: &MvTargetBinding,
    state: &MvTargetBinding,
    delta_source_bytes: Option<u128>,
    partition_source_bytes: Option<u128>,
    context: &ConnectorRequestContext,
) -> Result<(Option<u128>, Option<u128>, Option<u128>), RefreshError> {
    use crate::query_execution::mv_assembly::refresh_cost::manifest_scan_bytes;

    let state_bytes =
        manifest_scan_bytes(io, state.planning_pin(), state.metadata(), context).await?;
    let result_bytes =
        manifest_scan_bytes(io, result.planning_pin(), result.metadata(), context).await?;
    let common = state_bytes.zip(result_bytes).and_then(|(state, result)| {
        // T contributes the old component lookup and the matching file-position scan.
        state.checked_mul(2)?.checked_add(result)
    });
    let delta = common
        .zip(delta_source_bytes)
        .and_then(|(extra, source)| source.checked_add(extra));
    let partition = common
        .zip(partition_source_bytes)
        .and_then(|(extra, source)| source.checked_add(extra));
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
    Ok((delta, complete, partition))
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
            any_change = true;
            bytes = None;
            continue;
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
                    "Aggregate refresh lacks provider change facts",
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
