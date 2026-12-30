//! Coordinator-owned assembly for `EXPLAIN REFRESH MATERIALIZED VIEW`.

use std::sync::Arc;

use super::refresh_preparation::async_facts::PreparationError;
use crate::domain::application::MvRefreshRequest;
use crate::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::domain::iceberg_refresh::async_preparation::refresh_binding_error;
use crate::domain::refresh::strategy::RefreshStrategy;
use crate::domain::refresh::target::resolve_refresh_target;
use crate::domain::rewrite::context::IcebergMvRewriteContext;
use crate::persistence::rebuild_classification::BindingRefusal;
use crate::refresh_strategy::{RefreshAction, RefreshReason};

fn describe_strategy(
    mut lines: Vec<String>,
    reason: RefreshReason,
    policy: Option<bool>,
) -> Vec<String> {
    lines.insert(1, format!("Reason: {reason:?}"));
    let after_actions = if lines
        .get(2)
        .is_some_and(|line| line.starts_with("Aggregate state write: "))
    {
        4
    } else {
        2
    };
    let marker = match policy {
        Some(true) => "true",
        Some(false) => "false",
        None => "NoPublication",
    };
    lines.insert(after_actions, format!("Published policy applied: {marker}"));
    lines
}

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
    previous: &crate::persistence::codec::BindingDocument,
    current: &crate::persistence::codec::BindingDocument,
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
) -> Result<Vec<String>, crate::domain::application::MvApplicationError> {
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
    use crate::domain::iceberg_refresh::async_preparation::{
        RefreshBindingObservation, current_binding, prepare_refresh_binding_candidate,
    };
    use crate::domain::refresh::rewrite_context::RefreshRewriteInputs;
    use crate::persistence::rebuild_classification::CurrentBinding;
    let ports = &input.ports;
    let context = &input.context;
    let target = resolve_refresh_target(
        input.current_catalog.as_deref(),
        &input.current_database,
        &input.statement.name_parts,
    )?;
    let (binding, current) = io.named_mv_current(ports, &target, context).await?;
    let schema = crate::domain::storage_observation::observe_schema_validation(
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
    let published_policy = current
        .publication
        .as_ref()
        .map(|_| current.publication_policy_applied());
    let describe = |lines, reason| {
        let mut result = describe_strategy(lines, reason, published_policy);
        let eligible = io.captured_sources().eligible_views();
        if eligible > 0 {
            result.push(format!(
                "Eligible materialized view storage reads: {eligible}"
            ));
        }
        result
    };
    let force_source = crate::session_properties::refresh_requires_full(
        input.session_properties.as_deref(),
        binding.planning_pin().binding(),
        input.statement.is_full(),
    )?;
    let projection =
        crate::persistence::keyed_documents::MvKeyedDocumentProjection::try_from_current(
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
        force_source,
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
    if let Some(state) = aggregate_state.filter(|_| candidate.aggregate_sql_layout.is_some()) {
        use crate::domain::iceberg_refresh::{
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
                ordinary_refresh: !force_source,
            },
            context,
        )
        .await?;
        let Some(state) = result.aggregate_state else {
            return Ok(describe(
                vec![
                    "MV refresh: NoChange".into(),
                    "Aggregate state write: None".into(),
                    "Aggregate result publication: NoChange".into(),
                ],
                RefreshReason::SourcesUnchanged,
            ));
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
        return Ok(describe(lines, state.reason));
    }
    let action = candidate
        .action(io, &current, force_source, unchanged, context)
        .await?;
    match action {
        RefreshAction::Skip => {
            return Ok(describe(
                vec!["MV refresh: NoChange".into()],
                RefreshReason::SourcesUnchanged,
            ));
        }
        RefreshAction::Advance => {
            return Ok(describe(
                vec!["MV refresh: MetadataOnly".into()],
                RefreshReason::NoLogicalChanges,
            ));
        }
        RefreshAction::Complete(reason) => {
            let strategy = if reason == RefreshReason::FirstRefresh {
                "FirstRefresh"
            } else {
                "FullReplace"
            };
            let mut lines = vec![format!("MV refresh: {strategy}")];
            lines.extend(change);
            return Ok(describe(lines, reason));
        }
        RefreshAction::NeedWindow => (),
        _ => return Err("Unexpected MV refresh action for a stateless result".into()),
    }
    let full = false;
    let can_incrementally_refresh = true;
    let runtime_bindings =
        crate::domain::refresh::schema_contract::validate_projection_target(&projection, &schema)?;
    let baseline =
        crate::domain::iceberg_refresh::build_refresh_state_baseline(&projection, &binding)?;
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
        crate::domain::iceberg_refresh::async_preparation::captured_refresh_decision_original(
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
    use crate::domain::refresh::snapshot::ExecutableRefreshDecision;
    let nonaggregate = !projection.interpretation().is_aggregate();
    if nonaggregate {
        match decision {
            ExecutableRefreshDecision::FirstRefresh => {
                return Ok(describe(
                    vec!["MV refresh: FullReplace".into()],
                    RefreshReason::ChangeWindowUnavailable,
                ));
            }
            ExecutableRefreshDecision::MetadataOnly => {
                return Ok(describe(
                    vec!["MV refresh: MetadataOnly".into()],
                    RefreshReason::NoLogicalChanges,
                ));
            }
            ExecutableRefreshDecision::NoChange | ExecutableRefreshDecision::Incremental => {}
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
    let rewrite = crate::domain::refresh::rewrite_context::freeze_refresh_rewrite_context_original(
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
    let mut reason = RefreshReason::OnlyApplicableStrategy;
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
        if decision.costs.len() > 1 {
            reason = RefreshReason::CostBased;
        }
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
                return Ok(describe(lines, RefreshReason::NoLogicalChanges));
            }
            RefreshStrategy::FullReplace => {
                lines.insert(0, "MV refresh: FullReplace".into());
                if decision.costs.is_empty() {
                    reason = RefreshReason::ChangeWindowUnavailable;
                }
                return Ok(describe(lines, reason));
            }
            RefreshStrategy::PartitionReplace => {
                let replacement =
                    replacement.ok_or("MV EXPLAIN lost its admitted replacement scope")?;
                lines.insert(0, "MV refresh: PartitionReplace".into());
                if let crate::domain::model::AffectedTargetPartitions::Known { partitions } =
                    replacement.affected
                {
                    lines.push(format!("Affected target partitions: {}", partitions.len()));
                }
                return Ok(describe(lines, reason));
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
    crate::domain::iceberg_refresh::async_preparation::validate_target_snapshot_original(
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
            control:
                novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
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
            crate::domain::application::MvApplicationError::from_compile(error),
        )
    };
    let explained = io
        .cancellation()
        .within_planning_limit(
            async {
                let _cpu = io.cancellation().charge_planning_cpu();
                compile_captured_refresh_explain(
                    ports,
                    &rewrite,
                    imv,
                    &captured.catalog,
                    input.level,
                    novarocks_query::preparation::planning::sql_compile_control_from_statement(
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
    Ok(describe(lines, reason))
}

fn aggregate_explain_lines(
    strategy: &str,
    write: crate::aggregate_refresh::AggregateStateWrite,
    publication: crate::aggregate_refresh::AggregateResultPublication,
) -> Vec<String> {
    vec![
        format!("MV refresh: {strategy}"),
        format!("Aggregate state write: {write:?}"),
        format!("Aggregate result publication: {publication:?}"),
    ]
}

#[cfg(test)]
mod tests;
