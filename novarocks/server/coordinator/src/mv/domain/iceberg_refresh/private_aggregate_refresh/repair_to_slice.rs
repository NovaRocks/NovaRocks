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

use super::{
    IcebergMvCorePorts, MvRefreshPreparationIo, PreparedPrivateAggregateSourceWindow,
    RefreshBindingCandidate, RefreshError,
};
use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::catalog_application::query_catalog::connector_table_materialization_from_metadata;
use crate::catalog_application::query_materializer::connector_query_binding_from_materialization;
use crate::mv::domain::storage_observation::observe_source_schema;
use crate::query_execution::mv_assembly::refresh_preparation::captured_sources::CapturedRefreshSource;
use arrow::datatypes::DataType;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPreparedSourceRead, ConnectorReadSourcePreparationRequest,
};
use novarocks_connector_api::connector::{
    ConnectorChangePartition, ConnectorChangeWindowFacts, ConnectorChangeWindowPartitionImpact,
    ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorChangePartitionTransform::Identity;
use novarocks_connector_types::ConnectorChangePartitionValue;
use novarocks_connector_types::{
    ConnectorExactPartitionSliceVolume, ConnectorExactSourcePartitionField,
    ConnectorExactSourcePartitionSlice, ConnectorReadSourceProjection,
    ConnectorReadSourceSelection,
};
use novarocks_connector_types::{
    ConnectorReadSelector, ConnectorSourceType, IcebergSourcePrimitive, IcebergSourceTypeNode,
};
use novarocks_mv::persistence::codec::SourceNodeKind;
use novarocks_query::preparation::bindings::{QueryFrozenReadInput, QueryTableBindingKey};
use novarocks_sql::planning::mv::first_refresh::{
    SqlMvPartitionSourceBinding, SqlMvPrivateAggregateSourceWindow,
};
use novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout;
use std::collections::BTreeSet;
use std::sync::Arc;

/// To's separate original-connector receipt. The signed Delta binding remains
/// on the unsliced original source even when this read wins the cost comparison.
pub(crate) struct PreparedAggregateRepairToSlice {
    window: SqlMvPrivateAggregateSourceWindow,
    source: Arc<CapturedRefreshSource>,
    receipt: ConnectorPreparedSourceRead,
    volume: ConnectorExactPartitionSliceVolume,
    partitions: usize,
}

impl PreparedAggregateRepairToSlice {
    pub(super) fn bytes(&self) -> u128 {
        self.volume.file_size_in_bytes
    }

    pub(super) fn partitions(&self) -> usize {
        self.partitions
    }

    pub(crate) fn register(
        &self,
        store: &QueryTableBindingStore,
        window: &SqlMvPrivateAggregateSourceWindow,
    ) -> Result<SqlMvPartitionSourceBinding, RefreshError> {
        let original = &self.window;
        if window.occurrence != original.occurrence
            || window.table != original.table
            || window.qualifier != original.qualifier
            || window.from_snapshot != original.from_snapshot
            || window.to_snapshot != original.to_snapshot
            || !window.has_delta
            || window.equivalent_context_from.is_some()
        {
            return Err("Aggregate repair To slice differs from its original source window".into());
        }
        let table = &window.table;
        let snapshot = window.to_snapshot;
        let key = QueryTableBindingKey::mv_aggregate_repair_to(
            &table.catalog,
            &table.namespace,
            &table.table,
            snapshot,
            window.occurrence.get(),
        );
        let pin = &self.source.planning_pin;
        let binding = store.resolve_or_insert_with_id(key, |id| {
            let mut materialization = connector_table_materialization_from_metadata(
                self.receipt.to_metadata().clone(),
                pin.clone(),
            )?;
            // The selector routes the frozen To read. Its columns and read
            // domain come from this Current receipt, without a history lookup.
            materialization.read_selector = ConnectorReadSelector::SnapshotId(snapshot);
            let mut binding = connector_query_binding_from_materialization(
                materialization,
                &table.catalog,
                &table.namespace,
                &table.table,
                id,
            )?;
            // Snapshot-wide row statistics do not describe this exact slice.
            binding.statistics_pin = None;
            binding.install_prepared_source_read(
                self.receipt.clone(),
                ConnectorReadSourceProjection::To,
                pin.clone(),
            )?;
            Ok(binding)
        })?;
        let installed = store
            .binding(binding)?
            .prepared_source_read(QueryFrozenReadInput::Snapshot(snapshot))?
            .ok_or("Aggregate repair lost its exact prepared To read")?;
        if !matches_snapshot_request(installed.receipt.request(), self.receipt.request())
            || installed.receipt.exact_partition_slice_volume() != Some(self.volume)
        {
            return Err("Aggregate repair binding was reused for another frozen To slice".into());
        }
        Ok(SqlMvPartitionSourceBinding::new(
            window.occurrence,
            table.clone(),
            window.qualifier.clone(),
            snapshot,
            binding,
        ))
    }
}

pub(super) async fn prepare(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    candidate: &RefreshBindingCandidate,
    layout: &SqlMvAggregateStateTableLayout,
    repair: &PreparedPrivateAggregateSourceWindow,
    context: &ConnectorRequestContext,
) -> Result<Option<Arc<PreparedAggregateRepairToSlice>>, RefreshError> {
    let Some(ConnectorChangeWindowFacts::Difference {
        partition_impact: ConnectorChangeWindowPartitionImpact::Exact(impact),
        ..
    }) = repair.difference_facts()
    else {
        return Ok(None);
    };
    // The connector currently supplies only a flag for changes to existing
    // row-delete closures. Added and removed files carry exact coordinates.
    if impact.has_row_deletes() {
        return Ok(None);
    }
    let Some(isolation) = candidate.aggregate_partition_isolation.as_ref() else {
        return Ok(None);
    };
    let ([relation], [key], [occurrence]) = (
        layout.relations.as_slice(),
        isolation.fields.as_slice(),
        candidate.observed.document.occurrences.as_slice(),
    ) else {
        return Ok(None);
    };
    let [state_key] = relation.group_keys.as_slice() else {
        return Ok(None);
    };
    let window = &repair.window;
    let group_type = key.value_type.data_type();
    let (column_type, primitive) = match group_type {
        DataType::Int32 => (IntegralGroup::Int32, IcebergSourcePrimitive::Int),
        DataType::Int64 => (IntegralGroup::Int64, IcebergSourcePrimitive::Long),
        _ => return Ok(None),
    };
    if isolation.occurrence_id != window.occurrence
        || key.field.occurrence_id() != window.occurrence
        || occurrence.occurrence_id != window.occurrence.get()
        || key.group_ordinal != 0
        || layout.state_columns[state_key.column]
            .value_type
            .data_type()
            != group_type
    {
        return Ok(None);
    }

    let source = io.captured_sources().require(&window.table)?;
    let original = repair.receipt.request();
    let to = repair.receipt.to_metadata();
    let schema = observe_source_schema(
        ports.storage_observation(),
        &source.planning_pin,
        to,
        context.clone(),
    )?;
    if schema.table() != &to.identity
        || schema.table_object_id() != original.object_id()
        || schema.selected_snapshot_id() != Some(window.to_snapshot)
        || to.version.as_ref() != Some(schema.schema_version())
    {
        return Err(
            "Aggregate repair To slice schema differs from its frozen source observation".into(),
        );
    }
    let Some(field) = schema
        .fields()
        .iter()
        .find(|field| field.ordinal == key.field.field_ordinal())
    else {
        return Ok(None);
    };
    if field.name != key.field.field_name()
        || !matches!(&field.source_type, ConnectorSourceType::Iceberg(iceberg)
            if iceberg.nodes() == [IcebergSourceTypeNode::Primitive(primitive)])
        || !occurrence.paths.iter().any(|path| {
            matches!(&path.nodes[..], [node] if node.kind == SourceNodeKind::Scalar
                && node.field_id == field.field_id)
                && path.leaf_type == field.source_type
        })
    {
        return Ok(None);
    }
    let Some(keys) = identity_partition_keys(
        impact.added().iter().chain(impact.removed()),
        field.field_id.as_bytes(),
        &field.name,
        field.nullable,
        column_type,
    ) else {
        return Ok(None);
    };
    let partitions = keys.len();
    let slice = ConnectorExactSourcePartitionSlice::try_new(
        vec![ConnectorExactSourcePartitionField {
            source_field_id: bytes::Bytes::copy_from_slice(field.field_id.as_bytes()),
            transform: Identity,
        }],
        keys.into(),
    )?;
    let request = ConnectorReadSourcePreparationRequest::current_at_snapshot(
        original.name().clone(),
        original.observed_table().clone(),
        original.observed_source_facts().clone(),
        original.object_id().clone(),
        window.to_snapshot,
        original.to_revision().clone(),
    )
    .with_exact_partition_slice(slice)?;
    let receipt = io
        .source_read(
            ports,
            &source.planning_pin,
            request.clone(),
            context.clone(),
        )
        .await?;
    if !matches_snapshot_request(receipt.request(), &request)
        || receipt.to_metadata().table != to.table
        || receipt.to_metadata().identity != to.identity
        || receipt.to_metadata().version != to.version
    {
        return Err(
            "Aggregate repair To slice differs from the original To connector facts".into(),
        );
    }
    Ok(receipt.exact_partition_slice_volume().map(|volume| {
        Arc::new(PreparedAggregateRepairToSlice {
            window: window.clone(),
            source,
            receipt,
            volume,
            partitions,
        })
    }))
}

fn matches_snapshot_request(
    candidate: &ConnectorReadSourcePreparationRequest,
    expected: &ConnectorReadSourcePreparationRequest,
) -> bool {
    matches!(
        candidate.selection(),
        ConnectorReadSourceSelection::CurrentAtSnapshot(_)
    ) && candidate.selection() == expected.selection()
        && candidate.name() == expected.name()
        && candidate.object_id() == expected.object_id()
        && candidate.observed_table() == expected.observed_table()
        && candidate.from_revision().is_none()
        && candidate.to_revision() == expected.to_revision()
        && candidate.exact_partition_slice().is_some()
        && candidate.exact_partition_slice() == expected.exact_partition_slice()
}

#[derive(Clone, Copy)]
enum IntegralGroup {
    Int32,
    Int64,
}

/// The Iceberg partition protocol carries canonical integral text in its
/// comparable value. Reject another transform, key type or source coordinate.
fn identity_partition_keys<'a>(
    changed: impl IntoIterator<Item = &'a ConnectorChangePartition>,
    connector_field: &[u8],
    column_name: &str,
    nullable: bool,
    domain: IntegralGroup,
) -> Option<Vec<Vec<ConnectorChangePartitionValue>>> {
    let mut keys = BTreeSet::new();
    for partition in changed {
        let [field] = partition.fields() else {
            return None;
        };
        if field.transform() != Identity
            || field.source_field_identity().as_ref() != connector_field
            || field.source_column() != column_name
        {
            return None;
        }
        let value = field.value();
        let admitted = match value {
            ConnectorChangePartitionValue::Null => nullable,
            ConnectorChangePartitionValue::String(value) => match domain {
                IntegralGroup::Int32 => value
                    .parse::<i32>()
                    .is_ok_and(|v| v.to_string() == value.as_ref()),
                IntegralGroup::Int64 => value
                    .parse::<i64>()
                    .is_ok_and(|v| v.to_string() == value.as_ref()),
            },
        };
        if !admitted {
            return None;
        }
        keys.insert(vec![value.clone()]);
    }
    (!keys.is_empty()).then(|| keys.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_connector_api::connector::ConnectorChangePartitionField;
    use novarocks_connector_types::ConnectorChangePartitionTransform;

    #[test]
    fn repair_to_slice_requires_the_current_projection_even_at_the_same_snapshot() {
        use novarocks_connector_api::connector::ConnectorProcessLocalPayload;
        use novarocks_connector_api::connector::read_stack::SchemaTableName;
        use novarocks_connector_types::{
            CatalogName, ConnectorExactSemanticRevision, ConnectorName, ConnectorTableHandle,
            ConnectorTableObjectId, LocalConnectorBindingKey,
        };
        let catalog = CatalogName::parse("ice").unwrap();
        let object = ConnectorTableObjectId::try_new(Bytes::from_static(b"object")).unwrap();
        let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorName::parse("iceberg").unwrap(),
            &object,
            Some(102),
        )
        .unwrap();
        let facts = ConnectorProcessLocalPayload::new(
            LocalConnectorBindingKey {
                catalog_name: catalog.clone(),
                incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
            },
            Arc::new(102_i64),
        );
        let request = |current: bool| {
            let prepare = if current {
                ConnectorReadSourcePreparationRequest::current_at_snapshot
            } else {
                ConnectorReadSourcePreparationRequest::snapshot
            };
            prepare(
                SchemaTableName::try_new("db", "t").unwrap(),
                ConnectorTableHandle::try_new(catalog.clone(), Bytes::from_static(b"pin")).unwrap(),
                facts.clone(),
                object.clone(),
                102,
                revision.clone(),
            )
            .with_exact_partition_slice(
                ConnectorExactSourcePartitionSlice::try_new(
                    vec![ConnectorExactSourcePartitionField {
                        source_field_id: Bytes::from_static(b"key"),
                        transform: Identity,
                    }],
                    vec![vec![ConnectorChangePartitionValue::String("1".into())]].into(),
                )
                .unwrap(),
            )
            .unwrap()
        };
        let current = request(true);
        let snapshot = request(false);
        assert!(matches_snapshot_request(&current, &current));
        assert!(!matches_snapshot_request(&snapshot, &snapshot));
        assert!(!matches_snapshot_request(&snapshot, &current));
    }

    #[test]
    fn impact_keys_keep_integral_null_and_reject_wrong_coordinates_or_carriers() {
        let string = |v: &str| ConnectorChangePartitionValue::String(Arc::from(v));
        let partition = |id: &'static [u8], transform, value| {
            ConnectorChangePartition::try_new(
                Bytes::from_static(b"spec"),
                vec![
                    ConnectorChangePartitionField::try_new(
                        Bytes::from_static(id),
                        "k",
                        transform,
                        value,
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
        };
        let key = |value| partition(b"key", Identity, value);
        let keys = [
            key(ConnectorChangePartitionValue::Null),
            key(string("-4")),
            key(string("-4")),
        ];
        assert_eq!(
            identity_partition_keys(&keys, b"key", "k", true, IntegralGroup::Int32),
            Some(vec![
                vec![ConnectorChangePartitionValue::Null],
                vec![string("-4")]
            ]),
        );
        let added = [key(string("4"))];
        let removed = [key(string("-4")), key(string("4"))];
        assert_eq!(
            identity_partition_keys(
                added.iter().chain(&removed),
                b"key",
                "k",
                true,
                IntegralGroup::Int32,
            ),
            Some(vec![vec![string("-4")], vec![string("4")]]),
        );
        assert!(identity_partition_keys(&keys, b"key", "k", false, IntegralGroup::Int32).is_none());
        let long = [key(string("2147483648"))];
        assert!(identity_partition_keys(&long, b"key", "k", false, IntegralGroup::Int32).is_none());
        assert!(identity_partition_keys(&long, b"key", "k", false, IntegralGroup::Int64).is_some());
        for invalid in [
            key(string("01")),
            partition(b"other", Identity, string("1")),
            partition(b"key", ConnectorChangePartitionTransform::Year, string("1")),
        ] {
            assert!(
                identity_partition_keys(&[invalid], b"key", "k", true, IntegralGroup::Int64)
                    .is_none()
            );
        }
    }
}
