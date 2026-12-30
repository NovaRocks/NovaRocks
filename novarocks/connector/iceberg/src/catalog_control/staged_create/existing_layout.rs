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

use std::collections::{BTreeMap, HashMap, HashSet};

use novarocks_connector_api::connector::{
    ConnectorAggregateStateLayoutDefinition, ConnectorMvStorageResetBase,
    ConnectorMvStorageResetDefinition, ConnectorOperationControl, ConnectorPreparedMvStorageReset,
    ConnectorProcessLocalPayload, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorColumnDefinition;
use novarocks_connector_types::ConnectorError;
use novarocks_scalar_types::ValueTypeRef;

use crate::commit::staging::PreparedChange;
use crate::iceberg::spec::{
    FormatVersion, NestedField, Schema, SortOrder, TableMetadata, TableProperties, Type,
    UnboundPartitionSpec, UnboundPartitionSpecBuilder,
};
use crate::iceberg::{TableRequirement, TableUpdate};

use super::{
    bind_identity_sort, invalid, prepared_document_field_bindings, validate_staged_columns,
};

const DELETE_METADATA_AFTER_COMMIT: &str = "write.metadata.delete-after-commit.enabled";

pub(super) fn new_storage_metadata_policy(
    properties: &mut BTreeMap<String, String>,
    aggregate_state: bool,
) {
    if aggregate_state {
        // State storage is engine-owned, independent of the public MV properties.
        properties.remove(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX);
        properties.insert(DELETE_METADATA_AFTER_COMMIT.into(), "true".into());
    } else {
        properties
            .entry(DELETE_METADATA_AFTER_COMMIT.into())
            .or_insert_with(|| "true".into());
    }
}

/// Apply the exact same update to the preview and the replayable layout prefix.
/// Leave the state's own metadata-log length unchanged.
pub(crate) fn enable_state_metadata_cleanup(
    change: &mut PreparedChange,
    prospective: TableMetadata,
) -> Result<TableMetadata, ConnectorError> {
    let update = TableUpdate::SetProperties {
        updates: HashMap::from([(DELETE_METADATA_AFTER_COMMIT.into(), "true".into())]),
    };
    let next = update
        .clone()
        .apply(prospective.into_builder(None))
        .and_then(|builder| builder.build())
        .map_err(|error| invalid(format!("prepare Iceberg state metadata cleanup: {error}")))?;
    change.updates.push(update);
    Ok(next.metadata)
}

pub(crate) fn layout_requirements(
    metadata: &TableMetadata,
    expected_head: Option<i64>,
) -> Vec<TableRequirement> {
    vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".into(),
            snapshot_id: expected_head,
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: metadata.last_column_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
        TableRequirement::LastAssignedPartitionIdMatch {
            last_assigned_partition_id: metadata.last_partition_id(),
        },
        TableRequirement::DefaultSortOrderIdMatch {
            default_sort_order_id: metadata.default_sort_order_id(),
        },
    ]
}

pub(crate) fn prepare_mv_storage_reset(
    base: &ConnectorMvStorageResetBase,
    metadata: &TableMetadata,
    metadata_location: Option<&str>,
    definition: &ConnectorMvStorageResetDefinition,
    context: &ConnectorRequestContext,
) -> Result<ConnectorPreparedMvStorageReset, ConnectorError> {
    use novarocks_connector_api::connector::MV_RESULT_DOCUMENT_OWNER;

    let object = base
        .admission
        .expected_object_id()
        .ok_or_else(|| invalid("MV storage reset has no table object"))?;
    crate::document_storage::observation::validate_expected_object(object, metadata)?;
    if base.metadata
        != crate::document_storage::observation::committed_version_from_metadata(
            metadata,
            metadata_location,
        )?
    {
        return Err(invalid(
            "MV storage reset does not use the original committed metadata",
        ));
    }
    let observed = crate::document_storage::keyed::view::parse_properties(metadata.properties())
        .map_err(crate::document_storage::observation::keyed_read_error)?;
    if !observed
        .roots
        .get(MV_RESULT_DOCUMENT_OWNER)
        .is_some_and(|root| root.identity == base.root && !root.dangling)
        || !observed.versions.get(&base.root).is_some_and(|version| {
            version.owner() == MV_RESULT_DOCUMENT_OWNER
                && version.name() == "binding"
                && version.format().owner() == MV_RESULT_DOCUMENT_OWNER
                && version.format().name() == "binding"
        })
    {
        return Err(invalid(
            "MV storage reset lost its exact original result binding",
        ));
    }
    let target = base.admission.target();
    validate_staged_columns(target, &definition.columns)?;
    let control = context.original_operation_control();
    let storage = &definition.storage;
    let mut replacement_properties = None;
    let partitioning = if definition.replace_properties {
        let (facts, metadata_path) =
            crate::table_properties::prepare_mv_staged_storage(storage.properties(), &control)?;
        if facts.location.as_ref().is_some_and(|location| {
            location.trim_end_matches('/') != metadata.location().trim_end_matches('/')
        }) || metadata_path.as_deref().is_some_and(|path| {
            metadata
                .properties()
                .get(TableProperties::PROPERTY_WRITE_METADATA_PATH)
                .map(String::as_str)
                != Some(path)
        }) {
            return Err(invalid(
                "MV storage reset must retain the original table and metadata locations",
            ));
        }
        replacement_properties = Some(facts.raw_properties);
        facts.partitioning
    } else {
        use novarocks_connector_types::{ConnectorErrorKind, DdlPropertyValue};
        if metadata.format_version() != FormatVersion::V3 {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg materialized-view storage requires format_version = 3",
            ));
        }
        match crate::table_properties::current_partitioning_property(metadata, context)? {
            Some(DdlPropertyValue::ArrayVarchar(columns)) => columns,
            None => Vec::new(),
            Some(_) => unreachable!("native partitioning uses the declared array"),
        }
    };
    if !storage.application_properties().is_empty() {
        return Err(invalid(
            "MV storage reset expects application facts through keyed documents",
        ));
    }
    let visible_sources = storage
        .visible_partition_sources()
        .iter()
        .map(|name| {
            control.check_active()?;
            novarocks_catalog_types::naming::normalize_identifier(name).map_err(invalid)
        })
        .collect::<Result<HashSet<_>, _>>()?;
    let schema = replace_schema(
        metadata,
        &definition.columns,
        storage.stateless_output_declarations(),
        false,
        &control,
    )?;
    let spec = crate::table_properties::bind_mv_create_table_partitioning(
        schema.clone().into(),
        &partitioning,
        &visible_sources,
        &control,
    )
    .map_err(|error| incompatible_mv_property("partitioning", error))?
    .into_unbound();
    let sort = match &definition.sort_columns {
        Some(columns) => bind_identity_sort(&schema, columns, &control),
        None => rebind_current_sort(metadata, &schema, &control),
    }
    .map_err(|error| incompatible_mv_property("sorted_by", error))?;
    let (mut change, prospective) = prepare_layout(metadata, schema, spec, sort)?;
    if let Some(mut replacement) = replacement_properties {
        preserve_retention(metadata, &mut replacement);

        let retain = |key: &str| {
            key.starts_with("novarocks.doc.")
                || key.starts_with("history.expire.")
                || key == TableProperties::PROPERTY_WRITE_METADATA_PATH
                || key == DELETE_METADATA_AFTER_COMMIT
                || key == TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX
                || key == "novarocks.ctas.operation-id"
        };
        let mut removals = metadata
            .properties()
            .keys()
            .filter(|key| !retain(key) && !replacement.contains_key(*key))
            .cloned()
            .collect::<Vec<_>>();
        removals.sort_unstable();
        if !removals.is_empty() {
            change
                .updates
                .push(TableUpdate::RemoveProperties { removals });
        }
        let updates = replacement
            .into_iter()
            .filter(|(key, value)| metadata.properties().get(key) != Some(value))
            .collect::<HashMap<_, _>>();
        if !updates.is_empty() {
            change.updates.push(TableUpdate::SetProperties { updates });
        }
    }
    let mut builder = prospective.into_builder(None);
    for update in &change.updates {
        if matches!(
            update,
            TableUpdate::SetProperties { .. } | TableUpdate::RemoveProperties { .. }
        ) {
            builder = update.clone().apply(builder).map_err(|error| {
                invalid(format!("prepare Iceberg MV storage properties: {error}"))
            })?;
        }
    }
    let prospective = builder
        .build()
        .map_err(|error| invalid(format!("prepare Iceberg MV storage: {error}")))?
        .metadata;
    let partitioning =
        crate::commit::write_stack::repartition::committed_partitioning(&prospective)?;
    let fields = prepared_document_field_bindings(&prospective, context)?;
    ConnectorPreparedMvStorageReset::try_new(
        base.clone(),
        novarocks_connector_api::connector::ConnectorMvStorageResetSchema {
            schema_version: crate::storage_inspector::exact_schema_version(
                prospective.current_schema_id(),
            ),
            partition_spec_version: crate::storage_inspector::exact_partition_spec_version(
                prospective.default_partition_spec_id(),
            ),
            sort_order_version: crate::storage_inspector::exact_sort_order_version(
                prospective.default_sort_order_id(),
            ),
            partition_fields: crate::storage_inspector::prepared_create_partition_fields(
                &prospective,
                context,
            )?,
        },
        fields,
        partitioning,
        ConnectorProcessLocalPayload::new(
            base.admission.owner().clone(),
            std::sync::Arc::new(change),
        ),
    )
}

pub(crate) fn validate_mv_storage_properties(
    metadata: &TableMetadata,
    table: &novarocks_connector_types::ConnectorTableIdentity,
    columns: &[ConnectorColumnDefinition],
    output_types: &[ValueTypeRef],
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    use novarocks_connector_types::DdlPropertyValue;
    let control = context.original_operation_control();
    validate_staged_columns(table, columns)?;
    let schema = replace_schema(metadata, columns, Some(output_types), false, &control)?;
    if let Some(partitioning) =
        crate::table_properties::current_partitioning_property(metadata, context)?
    {
        let DdlPropertyValue::ArrayVarchar(fields) = partitioning else {
            unreachable!("native partitioning display uses the declared array")
        };
        let visible_sources = columns
            .iter()
            .map(|column| {
                control.check_active()?;
                novarocks_catalog_types::naming::normalize_identifier(&column.name).map_err(invalid)
            })
            .collect::<Result<HashSet<_>, ConnectorError>>()?;
        crate::table_properties::bind_mv_create_table_partitioning(
            schema.clone().into(),
            &fields,
            &visible_sources,
            &control,
        )
        .map_err(|error| incompatible_mv_property("partitioning", error))?;
    }
    rebind_current_sort(metadata, &schema, &control)
        .map_err(|error| incompatible_mv_property("sorted_by", error))?;
    Ok(())
}

fn incompatible_mv_property(property: &str, error: ConnectorError) -> ConnectorError {
    use novarocks_connector_types::{ConnectorErrorKind, InvalidTableProperty};
    if error.kind() != ConnectorErrorKind::InvalidRequest {
        return error;
    }
    InvalidTableProperty::from_property_error(error.map_message(|reason| {
        format!("Materialized view property '{property}' is incompatible with the current definition: {reason}")
    }))
}

fn rebind_current_sort(
    metadata: &TableMetadata,
    schema: &Schema,
    control: &dyn ConnectorOperationControl,
) -> Result<SortOrder, ConnectorError> {
    let mut sort = SortOrder::builder();
    for field in &metadata.default_sort_order().fields {
        control.check_active()?;
        let name = metadata
            .current_schema()
            .name_by_field_id(field.source_id)
            .ok_or_else(|| {
                invalid("Iceberg current sort source is absent from the current schema")
            })?;
        let target = schema.field_by_name(name).ok_or_else(|| {
            invalid(format!(
                "Iceberg sort source '{name}' is absent from the replacement output"
            ))
        })?;
        let mut field = field.clone();
        field.source_id = target.id;
        sort.with_sort_field(field);
    }
    sort.build(schema)
        .map_err(|error| invalid(format!("rebind Iceberg MV sort order: {error}")))
}

pub(crate) fn prepare_state_replacement_layout(
    metadata: &TableMetadata,
    definition: &ConnectorAggregateStateLayoutDefinition,
    control: &dyn ConnectorOperationControl,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    let schema = replace_schema(
        metadata,
        &definition.columns,
        Some(&definition.declarations),
        true,
        control,
    )?;
    let visible = definition
        .columns
        .iter()
        .map(|column| {
            control.check_active()?;
            novarocks_catalog_types::naming::normalize_identifier(&column.name).map_err(invalid)
        })
        .collect::<Result<HashSet<_>, _>>()?;
    let spec = crate::table_properties::bind_mv_create_table_partitioning(
        schema.clone().into(),
        &definition.partitioning,
        &visible,
        control,
    )?
    .into_unbound();
    let sort = bind_identity_sort(&schema, &definition.sort_columns, control)?;
    prepare_layout(metadata, schema, spec, sort)
}

fn preserve_retention(metadata: &TableMetadata, updates: &mut BTreeMap<String, String>) {
    for (key, value) in metadata.properties() {
        if key.starts_with("history.expire.") {
            updates.insert(key.clone(), value.clone());
        } else if key == DELETE_METADATA_AFTER_COMMIT
            || key == TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX
        {
            updates.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
}

fn prepare_layout(
    metadata: &TableMetadata,
    schema: Schema,
    spec: UnboundPartitionSpec,
    sort: SortOrder,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    if metadata.format_version() != FormatVersion::V3 {
        return Err(invalid(
            "Iceberg MV layout replacement requires format version 3",
        ));
    }
    prepare_table_layout(metadata, schema, spec, sort)
}

pub(super) fn prepare_table_layout(
    metadata: &TableMetadata,
    schema: Schema,
    spec: UnboundPartitionSpec,
    sort: SortOrder,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    // The old default spec or sort can reference a retired field. Validate the
    // new schema, spec and sort together before selecting any of them.
    let mut partitioning = UnboundPartitionSpecBuilder::new();
    for field in spec.fields() {
        let mut field = field.clone();
        field.field_id = None;
        partitioning = partitioning
            .add_partition_fields([field])
            .map_err(|error| invalid(format!("prepare Iceberg partition layout: {error}")))?;
    }
    let build = metadata
        .clone()
        .into_builder(None)
        .add_current_schema(schema)
        .and_then(|builder| builder.add_default_partition_spec(partitioning.build()))
        .and_then(|builder| builder.add_sort_order(sort))
        .and_then(|builder| builder.set_default_sort_order(-1))
        .and_then(|builder| builder.build())
        .map_err(|error| invalid(format!("prepare Iceberg layout: {error}")))?;
    let next = build.metadata;
    let updates = build
        .changes
        .into_iter()
        .filter_map(|update| match update {
            TableUpdate::AddSchema { ref schema }
                if metadata.schema_by_id(schema.schema_id()).is_some() =>
            {
                None
            }
            TableUpdate::SetCurrentSchema { .. } => Some(TableUpdate::SetCurrentSchema {
                schema_id: next.current_schema_id(),
            }),
            TableUpdate::AddSpec { .. } => (metadata
                .partition_spec_by_id(next.default_partition_spec_id())
                .is_none())
            .then(|| TableUpdate::AddSpec {
                spec: next
                    .default_partition_spec()
                    .as_ref()
                    .clone()
                    .into_unbound(),
            }),
            TableUpdate::SetDefaultSpec { .. } => Some(TableUpdate::SetDefaultSpec {
                spec_id: next.default_partition_spec_id(),
            }),
            TableUpdate::AddSortOrder { ref sort_order }
                if metadata.sort_order_by_id(sort_order.order_id).is_some() =>
            {
                None
            }
            TableUpdate::SetDefaultSortOrder { .. } => Some(TableUpdate::SetDefaultSortOrder {
                sort_order_id: next.default_sort_order_id(),
            }),
            other => Some(other),
        })
        .collect();
    Ok((
        PreparedChange {
            requirements: layout_requirements(metadata, metadata.current_snapshot_id()),
            updates,
        },
        next,
    ))
}

fn replace_schema(
    metadata: &TableMetadata,
    columns: &[ConnectorColumnDefinition],
    types: Option<&[ValueTypeRef]>,
    aggregate_state: bool,
    control: &dyn ConnectorOperationControl,
) -> Result<Schema, ConnectorError> {
    if types.is_some_and(|types| types.len() != columns.len()) {
        return Err(invalid(
            "MV output declarations differ from the replacement columns",
        ));
    }
    let original: HashMap<_, _> = metadata
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|field| (field.name.as_str(), field))
        .collect();
    let mut fields = Vec::with_capacity(columns.len());
    let mut last_id = metadata.last_column_id();
    for (index, column) in columns.iter().enumerate() {
        control.check_active()?;
        let declaration = types.map(|types| &types[index]);
        if declaration.is_some_and(|value| value.nullable() != column.nullable) {
            return Err(invalid(
                "MV output nullability differs from the replacement column",
            ));
        }
        let id = last_id
            .checked_add(1)
            .ok_or_else(|| invalid("Iceberg MV field ID space exhausted"))?;
        let mut next_id = id
            .checked_add(1)
            .ok_or_else(|| invalid("Iceberg MV field ID space exhausted"))?;
        let candidate = super::super::type_mapping::column_field_with_output(
            id,
            column,
            metadata.format_version(),
            &mut next_id,
            declaration,
            aggregate_state,
        )?;
        if let Some(existing) = original.get(column.name.as_ref())
            && same_field(existing, &candidate)
        {
            fields.push((*existing).clone());
        } else {
            fields.push(candidate.into());
            last_id = next_id - 1;
        }
    }
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|error| invalid(format!("build Iceberg MV replacement schema: {error}")))?;
    crate::schema_capability::admit_schema(&schema)?;
    Ok(schema)
}

fn same_field(a: &NestedField, b: &NestedField) -> bool {
    a.name == b.name
        && a.required == b.required
        && a.doc == b.doc
        && a.initial_default == b.initial_default
        && a.write_default == b.write_default
        && match (a.field_type.as_ref(), b.field_type.as_ref()) {
            (Type::Struct(a), Type::Struct(b)) => {
                a.fields().len() == b.fields().len()
                    && a.fields()
                        .iter()
                        .zip(b.fields())
                        .all(|(a, b)| same_field(a, b))
            }
            (Type::Map(a), Type::Map(b)) => {
                same_field(&a.key_field, &b.key_field) && same_field(&a.value_field, &b.value_field)
            }
            (Type::List(a), Type::List(b)) => same_field(&a.element_field, &b.element_field),
            (a, b) => a == b,
        }
}
