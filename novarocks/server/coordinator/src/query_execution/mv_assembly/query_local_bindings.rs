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

//! Request-local IMV table bindings assembled from already captured facts.

use novarocks_sql::column_value_type::ColumnValueType;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::read_stack::{
    ConnectorMvPartitionValue, ConnectorMvTargetPartitionSelection, MAX_MV_TARGET_PARTITION_KEYS,
    MAX_MV_TARGET_PARTITION_VALUE_BYTES,
};
use novarocks_connector_api::connector::{
    ConnectorControlRegistry, ConnectorRequestContext, MvExactPartitionField,
    MvExactPartitionTransform,
};
use novarocks_connector_types::ConnectorReadSelector;
use novarocks_connector_types::ConnectorReadSourceProjection as Projection;

use crate::catalog_application::query_bindings::{
    MvTargetReadAdmission, QueryScanMaterialization, QueryTableBinding, QueryTableBindingKey,
    QueryTableBindingStore,
};
use crate::catalog_application::query_materializer::{
    QueryLocalTableOverlay, connector_query_binding_from_materialization,
};
use crate::mv::domain::model::{AffectedTargetPartitions, MvPartitionValue};
use crate::mv::domain::rewrite::context::{IcebergMvRewriteContext, MvRewriteSourceSnapshot};
use novarocks_mv::persistence::codec::TargetPartitionTransform;

struct SourceGroup {
    base: TableIdentity,
    current: Vec<MvRewriteSourceSnapshot>,
    previous: BTreeMap<novarocks_sql::compiler::SqlMvRelationOccurrenceId, MvRewriteSourceSnapshot>,
}

fn group_sources_by_locator(
    rewrite: &IcebergMvRewriteContext,
) -> Result<BTreeMap<String, SourceGroup>, String> {
    let definition = rewrite.binding();
    if definition.occurrences.len() != rewrite.pin.len() {
        return Err("MV query bindings do not cover every D occurrence".to_string());
    }
    let previous = rewrite
        .previous
        .iter()
        .map(|source| (source.occurrence_id, source))
        .collect::<BTreeMap<_, _>>();
    let mut matched_previous = BTreeSet::new();
    let mut groups = BTreeMap::new();
    for occurrence in &definition.occurrences {
        let occurrence_id =
            novarocks_sql::compiler::SqlMvRelationOccurrenceId::new(occurrence.occurrence_id);
        let source = rewrite.pin.get(&occurrence_id).ok_or_else(|| {
            format!(
                "MV query binding is missing D occurrence {}",
                occurrence.occurrence_id
            )
        })?;
        let base = TableIdentity {
            catalog: occurrence.catalog_at_binding.clone(),
            namespace: occurrence.namespace_at_binding.clone(),
            table: occurrence.relation_at_binding.clone(),
        };
        let key = base.fqn().to_ascii_lowercase();
        let group = groups.entry(key).or_insert_with(|| SourceGroup {
            base: base.clone(),
            current: Vec::new(),
            previous: BTreeMap::new(),
        });
        if group.base != base {
            return Err("MV query binding locator normalization is ambiguous".to_string());
        }
        group.current.push(source.clone());
        if let Some(previous) = previous.get(&occurrence_id) {
            matched_previous.insert(occurrence_id);
            group.previous.insert(occurrence_id, (*previous).clone());
        }
    }
    if matched_previous.len() != previous.len() {
        return Err("MV query bindings contain history for an unknown D occurrence".to_string());
    }
    Ok(groups)
}

/// Binding projection is pure over the original exact metadata value.
pub(crate) fn bind_imv_target_query_table_from_metadata(
    rewrite: &IcebergMvRewriteContext,
    store: &Arc<QueryTableBindingStore>,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
    affected_partitions: Option<&AffectedTargetPartitions>,
    retain_original_source: bool,
) -> Result<novarocks_sql::binding::SqlTableBindingId, String> {
    let selection = target_partition_selection(rewrite, affected_partitions, false)?;
    bind_target_query_read(
        &rewrite.target,
        store,
        planning_pin,
        metadata,
        rewrite.target_table_uuid.clone(),
        rewrite
            .mv_definition
            .facts
            .source_revision()
            .target_object_id
            .clone(),
        rewrite.target_snapshot_id,
        selection,
        retain_original_source,
    )
}

fn bind_target_query_read(
    target: &TableIdentity,
    store: &Arc<QueryTableBindingStore>,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
    target_table_uuid: String,
    target_object_id: novarocks_connector_types::ConnectorTableObjectId,
    frozen_snapshot_id: Option<i64>,
    selection: Option<ConnectorMvTargetPartitionSelection>,
    retain_original_source: bool,
) -> Result<novarocks_sql::binding::SqlTableBindingId, String> {
    let selector = frozen_snapshot_id
        .map(novarocks_connector_types::ConnectorReadSelector::SnapshotId)
        .unwrap_or(novarocks_connector_types::ConnectorReadSelector::Current);
    let target_read = QueryScanMaterialization {
        table: metadata.table.clone(),
        selector,
        mv_partition_selection: None,
        planning_pin: planning_pin.clone(),
    };
    let mut affected_read = target_read.clone();
    affected_read.mv_partition_selection = selection;
    let mv_target_read = MvTargetReadAdmission {
        full: target_read.clone(),
        affected_partitions: affected_read,
        target_table_uuid: target_table_uuid.clone(),
        target_object_id,
        frozen_snapshot_id,
        original_source: retain_original_source
            .then(|| {
                metadata
                    .source_read_facts()
                    .cloned()
                    .ok_or("MV RowDelta target lost its original provider access provenance")
            })
            .transpose()?,
    };
    let key = QueryTableBindingKey::mv_target(
        &target.catalog,
        &target.namespace,
        &target.table,
        &target_table_uuid,
        frozen_snapshot_id,
    );
    store.resolve_or_insert_with_id(key, |binding| {
        let resolved = novarocks_sql::planning::catalog::materialize_connector_read_table(
            novarocks_sql::planning::catalog::ConnectorReadTableFacts {
                catalog: target.catalog.clone(),
                namespace: target.namespace.clone(),
                table: target.table.clone(),
                columns: Vec::new(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                schema: Arc::new(metadata.format_schema().clone()),
                binding,
                selector: target_read.selector,
                planning_facts: metadata.planning_facts.clone(),
            },
        )?
        .into_resolved_table();
        // The direct state scan and the content writer both consume the
        // provider observation of the same fixed original target.
        let frozen_snapshot_materializations = frozen_snapshot_id
            .filter(|_| retain_original_source)
            .map(|snapshot| (snapshot, target_read))
            .into_iter()
            .collect();
        Ok(QueryTableBinding {
            resolved,
            statistics_pin: None,
            admission:
                crate::catalog_application::query_bindings::QueryTableBindingAdmission::Exact(
                    planning_pin,
                ),
            source_metadata: retain_original_source.then(|| metadata.clone()),
            scan_materialization: Some(mv_target_read.full.clone()),
            mv_target_read: Some(mv_target_read),
            write_target_admission: None,
            frozen_cohort_read: None,
            frozen_snapshot_materializations,
            prepared_source_reads: BTreeMap::new(),
        })
    })
}

/// Register the immutable S input of aggregate content application or prefix
/// verification under its original metadata handle and complete visible map.
pub(crate) fn bind_private_aggregate_content_target(
    store: &Arc<QueryTableBindingStore>,
    target: &crate::mv::domain::refresh::target_binding::MvTargetBinding,
    stored: &novarocks_mv::persistence::keyed_documents::StoredKeyedMvProjection,
    schema: &novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts,
) -> Result<novarocks_sql::compiler::SqlMvContentApplyTarget, String> {
    use novarocks_connector_types::{ConnectorTableColumnRole, ConnectorTableColumnVisibility};
    use novarocks_mv::persistence::codec::MappingPushdownClass;

    let identity = target.identity();
    let table = TableIdentity::new(
        identity.instance_id.as_str(),
        &identity.namespace,
        &identity.table,
    );
    let object = &stored.facts.source_revision().target_object_id;
    let snapshot = target
        .current_snapshot_id()
        .ok_or("Aggregate result content requires an exact S snapshot")?;
    if &schema.object_id != object || schema.metadata_version.snapshot_id() != Some(snapshot) {
        return Err(
            "Aggregate result read binding differs from the published storage object or snapshot"
                .into(),
        );
    }
    let uuid = target.observation().table_uuid().to_owned();
    let metadata = target.metadata();
    let exact = metadata.execution_schema();
    let outputs = &stored.facts.binding().outputs;
    let mapping = &stored.facts.mapping().columns;
    if outputs.len() != mapping.len() || stored.facts.interpretation().is_aggregate() {
        return Err("Aggregate result storage requires the complete visible mapping".into());
    }
    let mut demand = Vec::new();
    let columns = mapping
        .iter()
        .zip(outputs)
        .map(|(mapped, output)| {
            let physical = schema
                .fields
                .iter()
                .find(|field| field.field_id == mapped.storage_field_id)
                .ok_or("Aggregate result mapping has no signed field")?;
            let ordinal = physical.ordinal as usize;
            let declaration = exact
                .bindings()
                .get(ordinal)
                .ok_or("Aggregate result mapping has no signed value declaration")?;
            let field = exact
                .schema()
                .fields()
                .get(ordinal)
                .ok_or("Aggregate result mapping has no execution field")?;
            let fact = metadata
                .planning_facts
                .column_facts()
                .get(ordinal)
                .ok_or("Aggregate result mapping has no signed field role")?;
            if mapped.output_ordinal != output.ordinal
                || mapped.storage_type != physical.source_type
                || mapped.storage_nullable != physical.nullable
                || declaration.nullable() != physical.nullable
                || field.name() != &physical.name
                || fact.field_ordinal() != physical.ordinal
                || fact.role() == ConnectorTableColumnRole::RowLineageSystem
                || fact.visibility() != ConnectorTableColumnVisibility::Sql
            {
                return Err(
                    "Aggregate result mapping differs from its exact storage field".to_owned(),
                );
            }
            if matches!(
                mapped.pushdown,
                MappingPushdownClass::Identity | MappingPushdownClass::OrderPreservingInjective
            ) {
                demand.push(mapped.output_ordinal);
            }
            let column = novarocks_catalog_types::schema::ColumnDef::from_value_type(
                physical.name.clone(),
                declaration.clone(),
                None,
            )
            .map_err(|error| error.to_string())?;
            Ok((output.name.clone(), column))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let binding = bind_target_query_read(
        &table,
        store,
        target.planning_pin().clone(),
        metadata.clone(),
        uuid.clone(),
        object.clone(),
        Some(snapshot),
        None,
        true,
    )?;
    novarocks_sql::compiler::SqlMvContentApplyTarget::try_new(
        table,
        binding,
        uuid,
        snapshot,
        columns,
        super::iceberg_activation::target_file_metadata(metadata)?,
        demand,
    )
}

pub(crate) fn bind_private_aggregate_state_target(
    store: &Arc<QueryTableBindingStore>,
    target: &crate::mv::domain::refresh::target_binding::MvTargetBinding,
    object: &novarocks_connector_types::ConnectorTableObjectId,
    schema: &novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts,
    layout: &novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
) -> Result<novarocks_sql::compiler::SqlMvContentApplyTarget, String> {
    let identity = target.identity();
    let table = TableIdentity::new(
        identity.instance_id.as_str(),
        &identity.namespace,
        &identity.table,
    );
    let snapshot = target
        .current_snapshot_id()
        .ok_or("Aggregate state content requires an exact T snapshot")?;
    if &schema.object_id != object
        || schema.metadata_version.snapshot_id() != Some(snapshot)
        || schema.fields.len() != layout.state_columns.len()
    {
        return Err(
            "Aggregate state read differs from the bound storage object, snapshot, or layout"
                .into(),
        );
    }
    let metadata = target.metadata();
    let exact = metadata.execution_schema();
    let columns = schema
        .fields
        .iter()
        .zip(&layout.state_columns)
        .map(|(physical, expected)| {
            let ordinal = physical.ordinal as usize;
            let declaration = exact
                .bindings()
                .get(ordinal)
                .ok_or("Aggregate state lost its signed field declaration")?;
            let field = exact
                .schema()
                .fields()
                .get(ordinal)
                .ok_or("Aggregate state lost its signed field")?;
            if &physical.name != field.name()
                || physical.name != expected.ddl.name
                || physical.nullable != declaration.nullable()
                || declaration != &expected.value_type
            {
                return Err("Aggregate state physical read differs from its bound field".to_owned());
            }
            let column = novarocks_catalog_types::schema::ColumnDef::from_value_type(
                physical.name.clone(),
                declaration.clone(),
                None,
            )
            .map_err(|error| error.to_string())?;
            Ok((physical.name.clone(), column))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let uuid = target.observation().table_uuid().to_owned();
    let binding = bind_target_query_read(
        &table,
        store,
        target.planning_pin().clone(),
        metadata.clone(),
        uuid.clone(),
        object.clone(),
        Some(snapshot),
        None,
        true,
    )?;
    novarocks_sql::compiler::SqlMvContentApplyTarget::try_new(
        table,
        binding,
        uuid,
        snapshot,
        columns,
        super::iceberg_activation::target_file_metadata(metadata)?,
        Vec::new(),
    )
}

pub(crate) async fn bind_imv_target_query_table_in_store_from_rewrite_original(
    io: &crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo,
    rewrite: &IcebergMvRewriteContext,
    store: &Arc<QueryTableBindingStore>,
    planning_pin: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    connector_context: &ConnectorRequestContext,
    affected_partitions: Option<&AffectedTargetPartitions>,
) -> Result<
    novarocks_sql::binding::SqlTableBindingId,
    crate::query_execution::mv_assembly::refresh_preparation::async_facts::PreparationError,
> {
    let metadata = io
        .metadata(
            planning_pin,
            connector_context.clone(),
            &rewrite.target.namespace,
            &rewrite.target.table,
            novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
        )
        .await?;
    bind_imv_target_query_table_from_metadata(
        rewrite,
        store,
        planning_pin.clone(),
        metadata,
        affected_partitions,
        false,
    )
    .map_err(Into::into)
}

pub(crate) async fn freeze_imv_base_query_local_overlays_from_captured_inputs_original(
    io: &crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo,
    _connector_control: &dyn ConnectorControlRegistry,
    _connector_context: &ConnectorRequestContext,
    rewrite: &IcebergMvRewriteContext,
) -> Result<
    Vec<QueryLocalTableOverlay>,
    crate::query_execution::mv_assembly::refresh_preparation::async_facts::PreparationError,
> {
    let sources = io.captured_sources();
    for SourceGroup {
        base,
        current,
        previous,
    } in group_sources_by_locator(rewrite)?.into_values()
    {
        let source = sources.require(&base)?;
        let metadata = source.metadata()?;
        let materialization = crate::catalog_application::query_catalog::connector_table_materialization_from_metadata(
            metadata, source.planning_pin.clone())?;
        validate_source_revisions_original(&materialization, current.iter())?;
        // Validate the original revision only when the receipt authorizes a From read.
        for old in previous.values() {
            if let Some(receipt) = source.receipt(Some(&old.semantic_revision))
                && receipt
                    .window_facts()
                    .is_some_and(|facts| facts.permits(Projection::From))
            {
                validate_source_revisions_original(&materialization, std::iter::once(old))?;
            }
        }
    }
    freeze_captured_source_overlays(&sources)
}

pub(crate) fn target_partition_replacement_selection(
    rewrite: &IcebergMvRewriteContext,
    affected_partitions: &AffectedTargetPartitions,
) -> Result<Option<ConnectorMvTargetPartitionSelection>, String> {
    target_partition_selection(rewrite, Some(affected_partitions), true)
}

fn target_partition_selection(
    rewrite: &IcebergMvRewriteContext,
    affected_partitions: Option<&AffectedTargetPartitions>,
    exact_replacement: bool,
) -> Result<Option<ConnectorMvTargetPartitionSelection>, String> {
    affected_partitions
        .and_then(|affected| match affected {
            AffectedTargetPartitions::Known { partitions } => Some(partitions),
            AffectedTargetPartitions::Unpartitioned | AffectedTargetPartitions::NotDerived { .. } => None,
        })
        // A bounded carrier is an optimization. When the exact Known set is
        // too large to carry, read the whole pinned snapshot instead.
        .filter(|partitions| {
            exact_replacement || (partitions.len() <= MAX_MV_TARGET_PARTITION_KEYS
                && partitions.iter().flat_map(|key| &key.fields).all(|field| {
                    !matches!(&field.value, MvPartitionValue::String(value) if value.len() > MAX_MV_TARGET_PARTITION_VALUE_BYTES)
                }))
        })
        .zip(rewrite.target_snapshot_id)
        .map(|(partitions, snapshot_id)| {
            let target = &rewrite.interpretation().target;
            let fields = target.partition_fields.iter().map(|field| {
                let transform = match field.transform {
                    TargetPartitionTransform::Identity => MvExactPartitionTransform::Identity,
                    TargetPartitionTransform::Year => MvExactPartitionTransform::Year,
                    TargetPartitionTransform::Month => MvExactPartitionTransform::Month,
                    TargetPartitionTransform::Day => MvExactPartitionTransform::Day,
                    TargetPartitionTransform::Hour => MvExactPartitionTransform::Hour,
                    TargetPartitionTransform::Bucket { num_buckets } => MvExactPartitionTransform::Bucket { num_buckets },
                    TargetPartitionTransform::Truncate { width } => MvExactPartitionTransform::Truncate { width },
                    TargetPartitionTransform::Void => MvExactPartitionTransform::Void,
                };
                MvExactPartitionField::try_new(
                    bytes::Bytes::copy_from_slice(field.partition_field_id.as_bytes()),
                    bytes::Bytes::copy_from_slice(field.source_target_field_id.as_bytes()),
                    transform,
                ).map_err(|error| error.to_string())
            }).collect::<Result<Vec<_>, String>>()?;
            let keys = partitions.iter().map(|partition| {
                if partition.spec_version != target.partition_spec_version
                    || partition.fields.len() != target.partition_fields.len() {
                    return Err("MV affected partition key disagrees with canonical target spec".to_string());
                }
                partition.fields.iter().zip(&target.partition_fields).map(|(value, field)| {
                    if value.partition_field_id != field.partition_field_id {
                        return Err("MV affected partition field order disagrees with canonical target".to_string());
                    }
                    Ok(match &value.value {
                        MvPartitionValue::Null => ConnectorMvPartitionValue::Null,
                        MvPartitionValue::String(value) => ConnectorMvPartitionValue::String(value.as_str().into()),
                    })
                }).collect::<Result<Vec<_>, String>>()
            }).collect::<Result<Vec<_>, String>>()?;
            let seal = if exact_replacement {
                ConnectorMvTargetPartitionSelection::for_exact_replacement
            } else {
                ConnectorMvTargetPartitionSelection::try_new
            };
            seal(
                rewrite.mv_definition.facts.source_revision().target_object_id.clone(),
                bytes::Bytes::copy_from_slice(target.partition_spec_version.as_bytes()),
                fields,
                keys,
                snapshot_id,
            ).map_err(|error| error.to_string())
        }).transpose()
}

/// Used by early schema analysis, first SQL and final activation alike.
/// The materialization and read recipes come from the same original To author.
pub(crate) fn freeze_captured_source_overlays(
    sources: &super::refresh_preparation::captured_sources::CapturedRefreshSources,
) -> Result<
    Vec<QueryLocalTableOverlay>,
    crate::query_execution::mv_assembly::refresh_preparation::async_facts::PreparationError,
> {
    let mut overlays = Vec::new();
    for (base, captured) in sources.bindings() {
        let metadata = captured.sql_metadata()?;
        let mut materialization = crate::catalog_application::query_catalog::connector_table_materialization_from_metadata(
            metadata, captured.planning_pin.clone())?;
        if let Some(snapshot) = captured.snapshot {
            materialization.read_selector = ConnectorReadSelector::SnapshotId(snapshot);
        }
        let receipts = captured.receipts();
        let to = if captured.snapshot.is_some() {
            Some(captured.to_receipt()?)
        } else {
            None
        };
        let catalog = base.catalog.clone();
        let namespace = base.namespace.clone();
        let table = base.table.clone();
        let key = match captured.snapshot {
            Some(id) => QueryTableBindingKey::snapshot(&catalog, &namespace, &table, id),
            None => QueryTableBindingKey::strict_base(&catalog, &namespace, &table),
        };
        overlays.push(QueryLocalTableOverlay::for_catalog(
            catalog.clone(),
            namespace.clone(),
            table.clone(),
            key,
            move |binding| {
                let mut result = connector_query_binding_from_materialization(
                    materialization.clone(),
                    &catalog,
                    &namespace,
                    &table,
                    binding,
                )?;
                if let Some(to) = &to {
                    result.install_prepared_source_read(
                        to.clone(),
                        Projection::To,
                        materialization.planning_pin.clone(),
                    )?;
                }
                for receipt in &receipts {
                    if let Some(facts) = receipt.window_facts() {
                        for projection in [Projection::From, Projection::Delta] {
                            if facts.permits(projection) {
                                result.install_prepared_source_read(
                                    receipt.clone(),
                                    projection,
                                    materialization.planning_pin.clone(),
                                )?;
                            }
                        }
                    }
                }
                Ok(result)
            },
        ));
    }
    Ok(overlays)
}

fn validate_source_revisions_original<'a>(
    materialization: &crate::catalog_application::query_catalog::ConnectorQueryTableMaterialization,
    sources: impl Iterator<Item = &'a MvRewriteSourceSnapshot>,
) -> Result<
    (),
    crate::query_execution::mv_assembly::refresh_preparation::async_facts::PreparationError,
> {
    for source in sources {
        let observed = materialization
            .planning_pin
            .binding()
            .metadata()
            .exact_semantic_revision(
                &materialization.read_table,
                ConnectorReadSelector::SnapshotId(source.snapshot_id),
            )?;
        if observed != source.semantic_revision {
            return Err(format!(
                "MV source revision drifted for D occurrence {}",
                source.occurrence_id.get()
            )
            .into());
        }
    }
    Ok(())
}
