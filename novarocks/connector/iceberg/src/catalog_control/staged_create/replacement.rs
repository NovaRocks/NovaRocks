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

//! Bind replacement files and the atomic REST update to one table version.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorReplacementTarget, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, InvalidTableProperty};

use crate::commit::staging::PreparedChange;
use crate::iceberg::spec::{
    FormatVersion, NestedFieldRef, Schema, SortOrder, StructType, TableMetadata, Type,
    UnboundPartitionSpec,
};
use crate::iceberg::{TableRequirement, TableUpdate, table::Table};
use crate::scalar_integer_domain::ScalarIntegerDomains;
use crate::schema_mapping::{evolution, nominal_declaration};

use super::{PreparedStagedTable, existing_layout, invalid};

/// The candidate schema has temporary IDs. Match exact full Iceberg names
/// and allocate all siblings before descending, as AssignFreshIds does.
struct FieldIds<'a> {
    original: &'a Schema,
    proposed: &'a Schema,
    original_domains: &'a ScalarIntegerDomains,
    proposed_domains: &'a ScalarIntegerDomains,
    last: i32,
    assigned: BTreeMap<i32, i32>,
}

impl FieldIds<'_> {
    fn assign(&mut self, field: &mut NestedFieldRef) -> Result<(), ConnectorError> {
        let provisional = field.id;
        let path = self
            .proposed
            .name_by_field_id(provisional)
            .ok_or_else(|| invalid(format!("No Iceberg name for proposed field {provisional}")))?;
        // A table-level narrow integer declaration applies to every retained
        // schema with the same ID. A different domain needs its own ID.
        let previous = self.original.field_by_name(path).filter(|old| {
            self.original_domains.get(&old.id) == self.proposed_domains.get(&provisional)
        });
        let assigned = if let Some(old) = previous {
            old.id
        } else {
            self.last = self
                .last
                .checked_add(1)
                .ok_or_else(|| invalid("Iceberg field ID space exhausted"))?;
            self.last
        };
        self.assigned.insert(provisional, assigned);
        Arc::make_mut(field).id = assigned;
        Ok(())
    }

    fn structure(&mut self, group: &StructType) -> Result<Vec<NestedFieldRef>, ConnectorError> {
        let mut fields = group.fields().to_vec();
        for field in &mut fields {
            self.assign(field)?;
        }
        for field in &mut fields {
            self.children(field)?;
        }
        Ok(fields)
    }

    fn children(&mut self, field: &mut NestedFieldRef) -> Result<(), ConnectorError> {
        match Arc::make_mut(field).field_type.as_mut() {
            Type::Struct(group) => *group = StructType::new(self.structure(group)?),
            Type::List(list) => {
                self.assign(&mut list.element_field)?;
                self.children(&mut list.element_field)?;
            }
            Type::Map(map) => {
                self.assign(&mut map.key_field)?;
                self.assign(&mut map.value_field)?;
                self.children(&mut map.key_field)?;
                self.children(&mut map.value_field)?;
            }
            Type::Primitive(_) | Type::Variant(_) => {}
        }
        Ok(())
    }

    fn bound(&self, id: i32) -> Result<i32, ConnectorError> {
        self.assigned
            .get(&id)
            .copied()
            .ok_or_else(|| invalid(format!("Missing replacement source field {id}")))
    }
}

fn layout(
    original: &TableMetadata,
    proposed: PreparedStagedTable,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    if original.format_version() == FormatVersion::V1 {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg table replacement requires format version 2 or later",
        ));
    }
    if let Some(location) = &proposed.requested_location
        && location.trim_end_matches('/') != original.location().trim_end_matches('/')
    {
        return Err(InvalidTableProperty::from_property_error(invalid(format!(
            "The provided location '{location}' does not match the existing table location '{}'",
            original.location()
        ))));
    }
    let mut properties = proposed.properties.into_iter().collect::<HashMap<_, _>>();
    let mut domains = nominal_declaration::from_metadata(original)?;
    let incoming =
        nominal_declaration::decode_properties(&properties, &|_| Ok::<_, ConnectorError>(()))?;
    let mut ids = FieldIds {
        original: original.current_schema(),
        proposed: &proposed.schema,
        original_domains: &domains,
        proposed_domains: &incoming,
        last: original.last_column_id(),
        assigned: BTreeMap::new(),
    };
    let fields = ids.structure(proposed.schema.as_struct())?;
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|error| invalid(format!("Iceberg replacement schema: {error}")))?;
    crate::schema_capability::admit_schema(&schema)?;

    let mut spec = UnboundPartitionSpec::builder();
    if let Some(requested) = proposed.partition_spec {
        for field in requested.fields() {
            let mut field = field.clone();
            field.source_id = ids.bound(field.source_id)?;
            field.field_id = None;
            spec = spec
                .add_partition_fields([field])
                .map_err(|error| invalid(error.to_string()))?;
        }
    }
    let mut sort = proposed
        .sort_order
        .unwrap_or_else(SortOrder::unsorted_order);
    for field in &mut sort.fields {
        field.source_id = ids.bound(field.source_id)?;
    }
    let assigned = ids.assigned;
    if !incoming.is_empty() {
        for (id, domain) in incoming {
            let rebound = assigned
                .get(&id)
                .copied()
                .ok_or_else(|| invalid(format!("Missing replacement integer field {id}")))?;
            domains.insert(rebound, domain);
        }
        properties.insert(
            nominal_declaration::PROPERTY.into(),
            nominal_declaration::encode(&domains)?,
        );
    }
    // Removing main is part of the prefix, not a separate catalog write.
    // The staged append sees no parent, while the request fences the old head.
    let detached = original
        .clone()
        .into_builder(None)
        .upgrade_format_version(proposed.format_version)
        .and_then(|builder| builder.remove_ref("main").set_properties(properties))
        .and_then(|builder| builder.build())
        .map_err(|error| invalid(format!("Iceberg replacement: {error}")))?;
    let (mut change, preview) =
        existing_layout::prepare_table_layout(&detached.metadata, schema, spec.build(), sort)?;
    change.requirements =
        existing_layout::layout_requirements(original, original.current_snapshot_id());
    change.updates.splice(0..0, detached.changes);
    Ok((change, preview))
}

pub(super) async fn prepare(
    original: &Table,
    proposed: PreparedStagedTable,
    context: &ConnectorRequestContext,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    let metadata = original.metadata();
    let (mut change, preview) = layout(metadata, proposed)?;
    let Some(raw) = metadata.properties().get(evolution::PROPERTY) else {
        return Ok((change, preview));
    };
    let before = crate::schema_mapping::parse_name_mapping(raw).map_err(invalid)?;
    let after = evolution::replace(&before, preview.current_schema()).map_err(|message| {
        ConnectorError::new(ConnectorErrorKind::Unsupported, message).with_public_failure_detail()
    })?;
    if before == after {
        return Ok((change, preview));
    }
    super::super::catalog_mutation::mapping::check_history(original, &before, &after, context)
        .await?;
    for (name, reference) in metadata.refs() {
        if name != "main" {
            change
                .requirements
                .push(TableRequirement::RefSnapshotIdMatch {
                    r#ref: name.to_owned(),
                    snapshot_id: Some(reference.snapshot_id),
                });
        }
    }
    let encoded = crate::schema_mapping::encode_name_mapping(&after).map_err(invalid)?;
    let update = TableUpdate::SetProperties {
        updates: HashMap::from([(evolution::PROPERTY.into(), encoded)]),
    };
    let next = update
        .clone()
        .apply(preview.into_builder(None))
        .and_then(|builder| builder.build())
        .map_err(|error| invalid(error.to_string()))?;
    change.updates.push(update);
    Ok((change, next.metadata))
}

pub(super) fn intent(
    identifier: &crate::iceberg::TableIdent,
    metadata: &TableMetadata,
    token: crate::commit::model::OperationToken,
    marker: String,
) -> crate::iceberg::Result<crate::commit::model::OperationIntent> {
    use crate::commit::model::{
        CommitProtocol, Dependency, FileChanges, OperationIntent, OperationIntentParts,
        RequestShape, StartSnapshot, TableTarget,
    };
    OperationIntent::new(OperationIntentParts {
        target: TableTarget {
            ident: identifier.clone(),
            uuid: Some(metadata.uuid()),
        },
        target_ref: "main".into(),
        start: metadata.current_snapshot().map(|snapshot| StartSnapshot {
            snapshot_id: snapshot.snapshot_id(),
            sequence_number: snapshot.sequence_number(),
        }),
        changes: FileChanges::default(),
        dependencies: vec![Dependency::RefUnchanged],
        protocol: CommitProtocol::ReplaceTable,
        shape: RequestShape::SnapshotProducing,
        summary: BTreeMap::from([(super::CTAS_OPERATION_MARKER.into(), marker)]),
        token,
    })
}

/// A read-only prepare. The table returned here has the final writer layout,
/// while the REST request still starts at the previously observed main.
pub(super) async fn stage(
    runtime: &super::IcebergMetadataContext,
    target: &novarocks_connector_types::ConnectorTableIdentity,
    context: &ConnectorRequestContext,
    proposed: PreparedStagedTable,
    original: &ConnectorReplacementTarget,
) -> Result<super::StagedTableCreate, super::ConnectorMutationFailure> {
    let loaded = runtime
        .observe_table_original_for_request_with_snapshots_async(
            &target.namespace,
            &target.table,
            context,
            crate::catalog::SnapshotLoading::All,
        )
        .await
        .map_err(|error| {
            if error.kind() == ConnectorErrorKind::NotFound {
                changed_target()
            } else {
                super::failure_from_connector(error)
            }
        })?;
    // Replacement writes belong to the observed target, including when
    // a CTAS source grants the same location under a different identity.
    let credential_set = loaded.credential_set_id();
    let table = loaded.into_table();
    let location = table.metadata_location().ok_or_else(|| {
        super::failure_from_connector(invalid("Missing replacement metadata location"))
    })?;
    validate_original(original, table.metadata())?;
    let (change, preview) = prepare(&table, proposed, context)
        .await
        .map_err(super::failure_from_connector)?;
    context
        .check_active()
        .map_err(super::failure_from_connector)?;
    let target = Table::builder()
        .runtime(
            runtime
                .resources()
                .catalog_runtime()
                .iceberg_runtime()
                .clone(),
        )
        .identifier(table.identifier().clone())
        .file_io(table.file_io().clone())
        .metadata(preview)
        .metadata_location(location)
        .build()
        .map_err(|error| super::failure_from_connector(invalid(error.to_string())))?;
    Ok(super::StagedTableCreate {
        credential_set,
        table: target,
        initialization_updates: Vec::new(),
        publication_updates: change.updates,
        base: super::CreateBase::Replace(super::ReplacementBase {
            metadata: Arc::new(table.metadata().clone()),
            metadata_location: location.to_owned(),
            requirements: change.requirements,
        }),
        location_refusal: None,
        final_metadata_path: None,
    })
}

fn changed_target() -> super::ConnectorMutationFailure {
    super::ConnectorMutationFailure::new(
        super::ConnectorMutationFailureKind::Conflict,
        "Iceberg table changed during CREATE OR REPLACE",
    )
}

fn validate_original(
    original: &ConnectorReplacementTarget,
    metadata: &TableMetadata,
) -> Result<(), super::ConnectorMutationFailure> {
    if let ConnectorReplacementTarget::Existing { uuid, snapshot_id } = original
        && *uuid == metadata.uuid()
        && *snapshot_id == metadata.current_snapshot_id()
    {
        return Ok(());
    }
    Err(changed_target())
}

#[cfg(test)]
mod tests;
