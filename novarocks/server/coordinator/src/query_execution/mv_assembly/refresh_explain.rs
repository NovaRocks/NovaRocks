//! Coordinator-owned assembly for `EXPLAIN REFRESH MATERIALIZED VIEW`.

use std::sync::Arc;

use super::refresh_preparation::async_facts::PreparationError;
use crate::mv::domain::application::MvRefreshRequest;
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::mv::domain::iceberg_refresh::async_preparation::refresh_binding_error;
use crate::mv::domain::refresh::strategy::RefreshStrategy;
use crate::mv::domain::refresh::target::resolve_refresh_target;
use crate::mv::domain::rewrite::context::IcebergMvRewriteContext;
use novarocks_mv::persistence::rebuild_classification::BindingRefusal;

/// The unique pure SQL explain author; its catalog cannot perform live I/O.
fn compile_captured_refresh_explain(
    ports: &IcebergMvCorePorts,
    rewrite: &IcebergMvRewriteContext,
    imv_rewrite: novarocks_sql::compiler::SqlImvPlanningInput,
    catalog: &dyn novarocks_sql::compiler::SqlCatalogSnapshot,
    level: novarocks_sql::compiler::ExplainLevel,
    control: novarocks_sql::compiler::SqlCompileControl,
) -> Result<Vec<String>, novarocks_sql::compiler::SqlCompileError> {
    novarocks_sql::compiler::compile_imv_refresh_explain_lines(
        novarocks_sql::compiler::SqlImvRefreshExplainContext {
            canonical_query: Box::new((*rewrite.canonical_select_query).clone()),
            imv_rewrite,
            current_catalog: rewrite.current_catalog.clone(),
            current_database: rewrite.current_database.clone(),
            optimizer_settings: novarocks_sql::compiler::SessionOptimizerSettings::default(),
            environment: novarocks_sql::compiler::SqlPlanningEnvironment::NotApplicable,
            catalog,
            functions: ports.function_catalog().as_ref(),
            sealed_functions: Arc::clone(ports.sealed_functions()),
            constant_policy: ports.constant_policy(),
            control,
            level,
        },
    )
}

/// Display the original no-read decision without inventing a numeric snapshot.
fn empty_refresh_explain_lines(
    decision: crate::mv::domain::refresh::snapshot::ExecutableRefreshDecision,
) -> Option<Vec<String>> {
    use crate::mv::domain::refresh::snapshot::ExecutableRefreshDecision;
    matches!(decision, ExecutableRefreshDecision::SkipEmpty).then(|| {
        vec![
            "MV refresh: SkipEmpty".to_string(),
            "Data read: none (original source snapshot policy selected SkipEmpty)".to_string(),
        ]
    })
}

/// Only a deterministic refusal of the stored definition is an explain result.
/// Access, control and storage failures retain their original category.
pub(crate) fn explain_binding_refusal(
    refusal: BindingRefusal<PreparationError>,
) -> Result<Vec<String>, PreparationError> {
    match refusal {
        BindingRefusal::Analysis(_) | BindingRefusal::ChangedOutput => {
            let error = refresh_binding_error(refusal);
            Ok(vec![
                "MV refresh: InvalidDefinition".into(),
                error.0.message().into(),
            ])
        }
        BindingRefusal::Transient(cause) | BindingRefusal::IncompatibleStorage(cause) => Err(cause),
    }
}

fn binding_change_line(
    previous: &novarocks_mv::persistence::codec::BindingDocument,
    current: &novarocks_mv::persistence::codec::BindingDocument,
    mapping_changed: Option<u32>,
) -> String {
    if let Some(id) = mapping_changed {
        return format!("MV binding changed: complete name mapping for source occurrence {id}");
    }
    if previous.dependencies != current.dependencies {
        return "MV binding changed: view dependencies".into();
    }
    for (old, new) in previous.occurrences.iter().zip(&current.occurrences) {
        let detail = if old.object_id != new.object_id {
            "object identity"
        } else if old.facts.field_paths != new.facts.field_paths {
            "field identity"
        } else if old.facts.field_types != new.facts.field_types {
            "field type or nullability"
        } else if old
            .paths
            .iter()
            .zip(&new.paths)
            .any(|(a, b)| a.read_declaration != b.read_declaration)
        {
            "read declaration"
        } else {
            continue;
        };
        return format!(
            "MV binding changed: {detail} for source occurrence {}",
            new.occurrence_id
        );
    }
    if previous.digests().resolution != current.digests().resolution {
        return "MV binding changed: source resolution or ordered field uses".into();
    }
    "MV binding changed: source or storage layout".into()
}

/// Read-only inputs; no refresh identity, publication admission or writer.
pub(crate) struct MvExplainPreparationInput {
    pub(crate) query_memory_budget_bytes: u64,
    pub(crate) optimizer_settings: novarocks_sql::compiler::SessionOptimizerSettings,
    pub(crate) session_properties:
        Option<Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>>,
    pub(crate) ports: IcebergMvCorePorts,
    pub(crate) current_catalog: Option<String>,
    pub(crate) current_database: String,
    pub(crate) statement: MvRefreshRequest,
    pub(crate) level: novarocks_sql::compiler::ExplainLevel,
    pub(crate) context: novarocks_connector_api::connector::ConnectorRequestContext,
}

/// Suspends only at the existing named I/O gate. The original reader executes
/// the pure turns and retains all exact observations across every suspension.
pub(crate) async fn explain_original(
    input: MvExplainPreparationInput,
    io: &super::refresh_preparation::io_gate::MvRefreshPreparationIo,
) -> Result<Vec<String>, crate::mv::domain::application::MvApplicationError> {
    explain_original_inner(input, io)
        .await
        .map_err(|error| error.0)
}
async fn explain_original_inner(
    input: MvExplainPreparationInput,
    io: &super::refresh_preparation::io_gate::MvRefreshPreparationIo,
) -> Result<Vec<String>, super::refresh_preparation::async_facts::PreparationError> {
    use super::refresh_preparation::async_original::{
        MvCatalogCaptureInput, MvCatalogCaptureQuery, capture_catalog,
    };
    use crate::mv::domain::iceberg_refresh::async_preparation::{
        RefreshBindingObservation, current_binding, fresh_result,
        prepare_refresh_binding_candidate, refresh_view_version_changed,
    };
    use crate::mv::domain::refresh::rewrite_context::RefreshRewriteInputs;
    use novarocks_mv::persistence::rebuild_classification::CurrentBinding;
    let ports = &input.ports;
    let context = &input.context;
    let target = resolve_refresh_target(
        input.current_catalog.as_deref(),
        &input.current_database,
        &input.statement.name_parts,
    )?;
    let (binding, current) = io.named_mv_current(ports, &target, context).await?;
    let schema = crate::mv::domain::storage_observation::observe_schema_validation(
        ports.storage_observation(),
        binding.planning_pin(),
        binding.metadata(),
        context.clone(),
    )?;
    if current.view.metadata_version != schema.exact_schema().metadata_version
        || current.view.current_snapshot != binding.current_snapshot_id()
    {
        return Err("EXPLAIN REFRESH observed a different MV generation".into());
    }
    let connector = novarocks_connector_types::LocalConnectorBindingKey {
        catalog_name: binding
            .planning_pin()
            .binding()
            .descriptor()
            .catalog_name
            .clone(),
        incarnation: binding.planning_pin().binding().incarnation(),
    };
    let unattributed_full = current.requires_unattributed_full_refresh();
    let current_version = binding.require_public_view()?.version.version_id;
    let version_changed = refresh_view_version_changed(&current, current_version);
    let force_source = novarocks_mv::session_properties::new_refresh_prefers_full(
        input.session_properties.as_deref(),
        binding.planning_pin().binding(),
        input.statement.is_full(),
    )?;
    let full = force_source || unattributed_full || version_changed;
    let projection =
        novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection::try_from_current(
            current.clone(),
        )
        .map_err(super::refresh_preparation::io_gate::contract_error)?;
    let aggregate_state = current
        .root_aggregate_state_binding()
        .map_err(super::refresh_preparation::io_gate::document_error)?;
    let analyzed = prepare_refresh_binding_candidate(
        io,
        ports,
        &projection,
        &binding,
        &schema,
        false,
        context,
    )
    .await;
    let unchanged = match current_binding(&current, &analyzed) {
        Ok(decision) => decision == CurrentBinding::Unchanged,
        Err(refusal) => return explain_binding_refusal(refusal),
    };
    let RefreshBindingObservation::Complete(candidate) = analyzed? else {
        return Err("EXPLAIN REFRESH has no admitted current binding".into());
    };
    let change = (!unchanged).then(|| {
        binding_change_line(
            projection.binding(),
            &candidate.observed.document,
            candidate.mapping_changed,
        )
    });
    if let Some(state) = aggregate_state {
        use crate::mv::domain::iceberg_refresh::{
            async_preparation::private_aggregate_refresh::{
                PrivateAggregateRefreshRequest, plan_private_aggregate_refresh,
            },
            build_refresh_state_baseline,
        };
        let baseline = build_refresh_state_baseline(&projection, &binding)?;
        let result = plan_private_aggregate_refresh(
            io,
            ports,
            PrivateAggregateRefreshRequest {
                target: novarocks_sql::planning::mv::SqlMvTarget {
                    catalog: Some(target.catalog),
                    database: target.namespace,
                    name: target.table,
                },
                target_binding: binding,
                target_schema_observation: schema,
                target_binding_key: connector,
                mv_definition: projection,
                observed_current: current,
                candidate,
                unchanged,
                binding: state,
                result_baseline: baseline,
                force_source,
                ordinary_refresh: !input.statement.is_full(),
            },
            context,
        )
        .await?;
        let Some(state) = result.aggregate_state else {
            return Ok(vec![
                "MV refresh: NoChange".into(),
                "Aggregate state write: None".into(),
                "Aggregate result publication: NoChange".into(),
            ]);
        };
        let strategy = state.strategy_label();
        let mut lines = aggregate_explain_lines(strategy, state.write, state.publication);
        lines.extend(change);
        if let Some((delta, complete)) = state.scan_costs {
            lines.extend([
                format!("Aggregate incremental scan bytes: {delta:?}"),
                format!("Aggregate complete scan bytes: {complete:?}"),
            ]);
        }
        if let Some(partition) = state.partition_scan_bytes {
            lines.push(format!(
                "Aggregate partition replacement scan bytes: {partition}"
            ));
        }
        if let Some((kind, estimate)) = state.scoped_repair_estimate {
            let family = kind.explain_family();
            lines.extend([
                format!(
                    "Aggregate scoped {family} To scan bytes: {:?}",
                    estimate.to_read_bytes
                ),
                format!(
                    "Aggregate scoped {family} To basis: {:?}",
                    estimate.to_basis
                ),
                format!(
                    "Aggregate scoped {family} total scan bytes: {:?}",
                    estimate.total_read_bytes
                ),
            ]);
            if let Some(reason) = estimate.exclusion {
                lines.push(format!(
                    "Aggregate scoped {family} candidate excluded: {reason:?}"
                ));
            }
        }
        return Ok(lines);
    }
    let can_incrementally_refresh =
        !unattributed_full && !version_changed && !candidate.policy_requires_full;
    if let Some(reason) = change {
        return Ok(vec![
            "MV refresh: FullReplace".into(),
            "Data write: full overwrite with the newly analyzed sources".into(),
            reason,
        ]);
    }
    if fresh_result(&current, &candidate, !input.statement.is_full(), true) {
        return Ok(vec!["MV refresh: NoChange".into()]);
    }
    let full = full || candidate.policy_requires_full;
    let runtime_bindings = crate::mv::domain::refresh::schema_contract::validate_projection_target(
        &projection,
        &schema,
    )?;
    let baseline =
        crate::mv::domain::iceberg_refresh::build_refresh_state_baseline(&projection, &binding)?;
    io.capture_refresh_sources(
        ports,
        &candidate.observed.document,
        &baseline,
        full,
        context,
    )
    .await?;
    let query = candidate.canonical_query();
    let decision =
        crate::mv::domain::iceberg_refresh::async_preparation::captured_refresh_decision_original(
            io,
            ports,
            &projection,
            &candidate.observed.document,
            &runtime_bindings,
            &baseline,
            query,
            full,
            context,
        )
        .await?;
    if let Some(lines) = empty_refresh_explain_lines(decision) {
        return Ok(lines);
    }
    use crate::mv::domain::refresh::snapshot::ExecutableRefreshDecision;
    let nonaggregate = !projection.interpretation().is_aggregate();
    if nonaggregate {
        match decision {
            ExecutableRefreshDecision::FirstRefresh => {
                return Ok(vec![if full {
                    "MV refresh: FullReplace".into()
                } else {
                    "MV refresh: FirstRefresh".into()
                }]);
            }
            ExecutableRefreshDecision::MetadataOnly => {
                return Ok(vec!["MV refresh: MetadataOnly".into()]);
            }
            ExecutableRefreshDecision::SkipEmpty
            | ExecutableRefreshDecision::NoChange
            | ExecutableRefreshDecision::Incremental => {}
        }
    }
    let pin = io.capture_pin(ports, &projection, context).await?;
    let aggregate = super::refresh_preparation::pure_reader::frozen_refresh_aggregate_analysis(
        io,
        ports,
        &projection,
        query,
        context,
    )
    .await?;
    let lease = binding.planning_pin().clone();
    let rewrite =
        crate::mv::domain::refresh::rewrite_context::freeze_refresh_rewrite_context_original(
            io,
            RefreshRewriteInputs {
                functions: ports.function_catalog(),
                current_binding: &candidate.observed.document,
                rebuild_layout: None,
                connector_control: ports.connector_control(),
                storage_observation: ports.storage_observation(),
                connector_context: context,
                projection: Arc::new(projection),
                pin: &pin,
                state_baseline: &baseline,
                target_binding: &binding,
                target_observation: &schema,
                runtime_bindings: &runtime_bindings,
                join_analysis: novarocks_sql::planning::mv::extract_refresh_join_analysis(query)?,
                aggregate,
            },
        )
        .await?;
    let mut lines = Vec::new();
    let content_strategy = if nonaggregate {
        let (decision, replacement) =
            super::refresh_preparation::pure_reader::choose_content_strategy(
                io,
                ports,
                &rewrite,
                &binding,
                context,
                can_incrementally_refresh,
                input.query_memory_budget_bytes,
                &input.optimizer_settings,
                super::refresh_preparation::pure_reader::ComparisonWorkers::Current,
            )
            .await?;
        for (candidate, cost) in &decision.costs {
            let (name, basis) = match candidate {
                RefreshStrategy::AppendOnly => (
                    "AppendOnly",
                    "exact change-window volume and source manifests",
                ),
                RefreshStrategy::ContentLocate(_) => (
                    "ContentLocate",
                    "exact change-window volume, source and target manifests",
                ),
                RefreshStrategy::PartitionReplace => {
                    ("PartitionReplace", "exact sliced source manifests")
                }
                RefreshStrategy::FullReplace => ("FullReplace", "complete source manifests"),
                RefreshStrategy::MetadataOnly => continue,
            };
            lines.push(format!("MV optimizer cost {name}: {cost:.6} ({basis})"));
        }
        if let Some(rejection) = decision.content_rejection {
            lines.push(format!("ContentLocate unavailable: {rejection}"));
        }
        match &decision.strategy {
            RefreshStrategy::ContentLocate(requirement) => {
                lines.insert(0, "MV refresh: ContentLocate".into());
                lines.push(format!(
                    "ContentLocate estimate: {} bytes, deployment query memory budget: {} bytes",
                    requirement.estimate_bytes, requirement.budget,
                ));
            }
            RefreshStrategy::AppendOnly => lines.insert(0, "MV refresh: AppendOnly".into()),
            RefreshStrategy::MetadataOnly => {
                lines.insert(0, "MV refresh: MetadataOnly".into());
                return Ok(lines);
            }
            RefreshStrategy::FullReplace => {
                lines.insert(0, "MV refresh: FullReplace".into());
                return Ok(lines);
            }
            RefreshStrategy::PartitionReplace => {
                let replacement =
                    replacement.ok_or("MV EXPLAIN lost its admitted replacement scope")?;
                lines.insert(0, "MV refresh: PartitionReplace".into());
                if let crate::mv::domain::model::AffectedTargetPartitions::Known { partitions } =
                    replacement.affected
                {
                    lines.push(format!("Affected target partitions: {}", partitions.len()));
                }
                return Ok(lines);
            }
        }
        Some(decision.strategy)
    } else {
        None
    };
    let physical = binding.identity();
    let table = novarocks_catalog_types::naming::TableIdentity::new(
        physical.catalog_name.as_str(),
        &physical.namespace,
        &physical.table,
    );
    let current_binding = io
        .target_binding_with_lease(ports.storage_observation(), &table, lease.clone(), context)
        .await?
        .with_public_view(binding.require_public_view()?.clone());
    crate::mv::domain::iceberg_refresh::async_preparation::validate_target_snapshot_original(
        io,
        &target,
        &rewrite.mv_definition,
        &current_binding,
        context,
    )
    .await?;
    if current_binding.table_uuid() != rewrite.target_table_uuid {
        return Err("EXPLAIN REFRESH target UUID differs from its rewrite context".into());
    }
    let bindings = io.captured_sources().execution_bindings()?;
    let target_binding_id =
        super::query_local_bindings::bind_imv_target_query_table_in_store_from_rewrite_original(
            io, &rewrite, &bindings, &lease, context, None,
        )
        .await?;
    let overlays = super::query_local_bindings::freeze_imv_base_query_local_overlays_from_captured_inputs_original(
        io, ports.connector_control(), context, &rewrite,
    ).await?;
    let mut captured = capture_catalog(
        MvCatalogCaptureInput {
            query: MvCatalogCaptureQuery::Query(Box::new(
                (*rewrite.canonical_select_query).clone(),
            )),
            ports: ports.clone(),
            current_catalog: rewrite.current_catalog.clone(),
            current_database: rewrite.current_database.clone(),
            context: context.clone(),
            control: crate::query_execution::planning::sql_compile_control_from_connector_request(
                context,
            ),
            bindings,
            overlays,
        },
        io,
    )
    .await?;
    io.captured_sources()
        .inherit_policies(&mut captured.catalog)?;
    use novarocks_sql::compiler::{SqlImvPlanningInput, SqlImvRewriteValidation};
    let sql_snapshot = match &content_strategy {
        Some(RefreshStrategy::ContentLocate(_)) => {
            rewrite.to_sql_content_rewrite_snapshot(target_binding_id, binding.metadata())?
        }
        _ => rewrite.to_sql_rewrite_snapshot(target_binding_id)?,
    };
    let mut imv = SqlImvPlanningInput::new(sql_snapshot, SqlImvRewriteValidation::None);
    imv = match content_strategy {
        Some(RefreshStrategy::AppendOnly) => imv.for_append_only(),
        Some(RefreshStrategy::ContentLocate(_)) => imv.for_content_location(),
        _ => imv,
    };
    let from_compile = |error| {
        super::refresh_preparation::async_facts::PreparationError(
            crate::mv::domain::application::MvApplicationError::from_compile(error),
        )
    };
    let explained = io
        .cancellation()
        .within_planning_limit(
            async {
                compile_captured_refresh_explain(
                    ports,
                    &rewrite,
                    imv,
                    &captured.catalog,
                    input.level,
                    crate::query_execution::planning::sql_compile_control_from_statement(
                        context,
                        io.cancellation(),
                    ),
                )
                .map_err(from_compile)
            },
            from_compile,
        )
        .await?;
    lines.extend(explained);
    Ok(lines)
}

fn aggregate_explain_lines(
    strategy: &str,
    write: novarocks_mv::aggregate_refresh::AggregateStateWrite,
    publication: novarocks_mv::aggregate_refresh::AggregateResultPublication,
) -> Vec<String> {
    vec![
        format!("MV refresh: {strategy}"),
        format!("Aggregate state write: {write:?}"),
        format!("Aggregate result publication: {publication:?}"),
    ]
}

#[cfg(test)]
mod tests;
