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

//! Coordinator-owned MV refresh-preparation coordinator.

//! Projection/filter materialized views backed by Iceberg target tables in the
//! current Iceberg catalog. Aggregate shapes are accepted at CREATE time for
//! target schema and contract persistence; refresh execution is gated later.

pub(crate) mod async_original;
pub mod catalog_reader;
pub(super) mod definition_access;
pub mod io_gate;
pub(crate) mod turn_custody;

use std::collections::BTreeMap;
use std::sync::Arc;

use self::async_facts::PreparationError;
use crate::domain::analysis::canonicalize_iceberg_mv_select_query;
use crate::domain::analysis::refresh_property::derive_fragment_property;
use crate::domain::application::MvRefreshRequest;
use crate::domain::iceberg_refresh::{IcebergMvCorePorts, join_base_refs_for_definition};
use crate::domain::refresh::capabilities::RefreshCapabilities;
use crate::domain::refresh::definition::{
    mv_definition_fingerprint, read_stored_mv_query, stored_mv_identity,
};
use crate::domain::refresh::non_join_incremental::{
    NonJoinBaseChange, NonJoinIncrementalChangePlan, not_incremental_reason_message,
    plan_non_join_incremental_changes,
};
use crate::domain::refresh::pin::{RefreshSnapshotPin, RefreshSnapshotPinOccurrence};
use crate::domain::refresh::planning::{
    RefreshPlanContract, RefreshStateBaseline, RefreshStateBaselineSource,
};
use crate::domain::refresh::repartition::select_repartition_shape;
use crate::domain::refresh::rewrite_context::{
    OccurrenceWindow, RefreshRewriteInputs, occurrence_window,
    project_prepared_change_window_for_table_original,
};
use crate::domain::refresh::schema_contract::validate_projection_target;
use crate::domain::refresh::snapshot::ExecutableRefreshDecision;
use crate::domain::refresh::strategy::{
    non_join_incremental_write_mode, select_join_incremental_execution_mode,
};
use crate::domain::refresh::target::IcebergMvTarget;
use crate::domain::staged_create::AdmittedMvDataPublication;
use crate::domain::storage_observation::MvSchemaValidationObservation;
use crate::execution::refresh_artifact::MvFirstRefreshWritePreparer;
use crate::execution::refresh_artifact::MvFirstRefreshWriteRequest;
use crate::execution::refresh_artifact::MvIncrementalExecutionArtifact;
use crate::execution::refresh_artifact::MvIncrementalWritePreparer;
use crate::execution::refresh_artifact::MvIncrementalWriteRequest;
use crate::execution::refresh_artifact::PreparedMvFirstRefreshWrite;
use crate::execution::refresh_artifact::PreparedMvIncrementalWrite;
use crate::execution::refresh_artifact::PreparedMvMetadataOnlyWrite;
use crate::execution::refresh_handoff::MvRefreshPreparationRequest;
use crate::execution::refresh_handoff::PreparedMvRefresh;
use crate::execution::refresh_handoff::PreparedMvRefreshWork;
use crate::execution::refresh_handoff::PreparedMvRefreshWrite;
use crate::persistence::exact_revision::persist_exact_connector_revision;
use crate::persistence::keyed_documents::MvKeyedDocumentProjection;
use crate::product::MvRefreshAttemptIdentity;
use crate::product::{MvIncrementalJoinMode, MvIncrementalRewriteEvidence, MvIncrementalWriteMode};
use crate::publication::{
    MvRefreshPublicationBase, MvRefreshPublicationIntent, MvRefreshPublicationTechnique,
};
use novarocks_connector_api::connector::ConnectorManagedPartitionSpecPreviewRequest;
use novarocks_connector_types::{CatalogName, ConnectorTableObjectId, LocalConnectorBindingKey};
use novarocks_sql::compiler::SqlMvRelationOccurrenceId;
use novarocks_sql::planning::mv::MvRefreshFinalizeFacts;
use novarocks_sql::planning::mv::{SqlMvAggregateLayoutScope, extract_aggregate_sql_calls};
/// One repartition target observation retained across transition and write
/// preparation. Both payloads were produced from the same exact lease and
/// metadata value; no downstream repartition step may resolve `latest` again.
struct RetainedRepartitionTarget {
    binding: crate::domain::refresh::target_binding::MvTargetBinding,
    schema_validation: MvSchemaValidationObservation,
}

pub(super) struct PreparedManagedRepartitionTransition {
    replacement: novarocks_connector_api::connector::ConnectorManagedPartitionSpecReplacement,
    preview: novarocks_connector_api::connector::ConnectorManagedPartitionSpecPreview,
}

pub(crate) fn validate_retained_target_identity(
    target: &IcebergMvTarget,
    binding: &crate::domain::refresh::target_binding::MvTargetBinding,
) -> Result<(), String> {
    let identity = &binding
        .require_public_view()
        .map_err(|error| error.to_string())?
        .identity;
    let expected_instance =
        CatalogName::parse(&target.catalog).map_err(|error| error.to_string())?;
    if identity.catalog_name != expected_instance
        || identity.namespace.as_ref() != target.namespace
        || identity.view.as_ref() != target.table
    {
        return Err(format!(
            "retained MV repartition target identity does not match {}.{}.{}",
            target.catalog, target.namespace, target.table
        ));
    }
    Ok(())
}

fn execution_binding_key_for_target(
    lease: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
) -> LocalConnectorBindingKey {
    LocalConnectorBindingKey {
        catalog_name: lease.binding().descriptor().catalog_name.clone(),
        incarnation: lease.binding().incarnation(),
    }
}

fn managed_partition_transform(
    transform: &crate::persistence::schema::MvPartitionTransformContract,
) -> novarocks_connector_api::connector::ConnectorManagedPartitionTransform {
    use crate::persistence::schema::MvPartitionTransformContract as Observed;
    use novarocks_connector_api::connector::ConnectorManagedPartitionTransform as Managed;
    match transform {
        Observed::Identity => Managed::Identity,
        Observed::Year => Managed::Year,
        Observed::Month => Managed::Month,
        Observed::Day => Managed::Day,
        Observed::Hour => Managed::Hour,
        Observed::Bucket { num_buckets } => Managed::Bucket {
            buckets: *num_buckets,
        },
        Observed::Truncate { width } => Managed::Truncate { width: *width },
        Observed::Void => Managed::Void,
    }
}

/// The exact target's physical field IDs are positionally aligned with the
/// same retained observation's Arrow schema.
fn retained_target_field_id_by_name(
    retained_target: &RetainedRepartitionTarget,
) -> Result<Vec<(String, i32)>, String> {
    let schema = retained_target.binding.physical_write_schema()?;
    let field_ids = retained_target.binding.observation().field_ids();
    if schema.fields().len() != field_ids.len() {
        return Err(
            "MV repartition target observation does not align field IDs with its schema"
                .to_string(),
        );
    }
    Ok(schema
        .fields()
        .iter()
        .zip(field_ids)
        .map(|(field, field_id)| (field.name().clone(), *field_id))
        .collect())
}

/// Reparse D's immutable effective SQL under its own frozen resolution context.
/// The session that happens to issue the statement never resolves these names.
pub(crate) fn canonical_mv_select_query(
    projection: &MvKeyedDocumentProjection,
) -> Result<novarocks_sql_parser::ast::Query, PreparationError> {
    let effective_sql = projection.definition().query.effective_sql.clone();
    canonical_mv_select_query_from_source(projection, &effective_sql)
}

/// Same canonical resolution, applied to the SQL an occurrence-aware rebind
/// produced for this attempt. The rebind never changes name resolution.
fn canonical_mv_select_query_from_source(
    projection: &MvKeyedDocumentProjection,
    effective_sql: &str,
) -> Result<novarocks_sql_parser::ast::Query, PreparationError> {
    let resolution = &projection.definition().query.resolution;
    Ok(canonicalize_iceberg_mv_select_query(
        &read_stored_mv_query(effective_sql, &stored_mv_identity(projection))
            .map_err(novarocks_sql::compiler::SqlCompileError::Analyze)?,
        Some(resolution.default_catalog.as_str()),
        &resolution.default_namespace,
    ))
}

/// D's relation shape decides whether one empty source may still refresh.
/// A two-relation join pair may; a fan-in of independent relations may not.
fn definition_has_join(query: &novarocks_sql_parser::ast::Query) -> bool {
    novarocks_sql::planning::mv::extract_join_aliases(query).is_ok()
}

fn expected_target_snapshot(contract: &RefreshPlanContract) -> Option<i64> {
    match &contract.state_baseline {
        RefreshStateBaseline::SnapshotBacked {
            target_snapshot_id, ..
        } => *target_snapshot_id,
    }
}

/// Ordered exact source revisions the published baseline pinned, if any.
/// What each occurrence was pinned at, for the provenance a publication
/// records. An unpinned base is a planning mistake, not an absent fact.
fn pinned_snapshots_by_occurrence(
    contract: &RefreshPlanContract,
    context: &str,
) -> Result<
    BTreeMap<SqlMvRelationOccurrenceId, (novarocks_catalog_types::naming::TableIdentity, i64)>,
    String,
> {
    contract
        .base_refs
        .iter()
        .map(|base| {
            contract
                .snapshot_pins
                .get(&base.occurrence_id)
                .copied()
                .flatten()
                .map(|snapshot| (base.occurrence_id, (base.table.clone(), snapshot)))
                .ok_or_else(|| format!("{context} has no pinned snapshot for {}", base.display()))
        })
        .collect()
}

/// The contract's base relations as a positional table list.
///
/// Some consumers still match each base against D's occurrence at the same
/// index rather than by occurrence id. The order is the contract's own, so
/// projecting away the ids here loses nothing those consumers use.
fn contract_base_tables(
    contract: &RefreshPlanContract,
) -> Vec<novarocks_catalog_types::naming::TableIdentity> {
    contract
        .base_refs
        .iter()
        .map(|base| base.table.clone())
        .collect()
}

fn baseline_previous_sources(baseline: &RefreshStateBaseline) -> &[RefreshStateBaselineSource] {
    match baseline {
        RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } => previous_sources,
    }
}

/// Prepare the value-only non-join incremental handoff.  This is deliberately
/// limited to change-stream shapes that already have one generic
/// writer contract.  Join branches and policy-driven full rebuilds retain
/// their explicit preparation boundary until their distinct physical artifacts
/// are extracted; treating either as an append would be incorrect.
enum PreparedIncrementalRefreshWork {
    MetadataOnly,
    ChangeStream(PreparedMvIncrementalWrite, AdmittedMvDataPublication),
    FullRebuild(PreparedMvFirstRefreshWrite, AdmittedMvDataPublication),
    PartitionReplace {
        write: PreparedMvFirstRefreshWrite,
        admitted: AdmittedMvDataPublication,
        overlays: super::partition_replace::PreparedPartitionReplacementReads,
    },
}

pub mod async_facts;
pub(crate) mod captured_sources;

pub(crate) mod pure_reader;
pub(crate) mod reset_io;
