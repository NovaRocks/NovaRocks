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

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, ConnectorAggregateStateFieldReplacement,
    ConnectorAggregateStateLayoutDefinition, ConnectorDocumentPublicationDeclaration,
    ConnectorManagedPartitionSpecReplacement, ConnectorOperationControl,
    ConnectorPreparedAggregateStateLayout, ConnectorProcessLocalPayload, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorError;

use super::domain::invalid;
use super::repartition::{IcebergPreparedRepartition, prepare_managed_repartition};
use crate::commit::staging::PreparedChange;
use crate::iceberg::TableRequirement;
use crate::iceberg::spec::{Schema, SchemaRef, TableMetadata};

struct IcebergAggregateStateLayout {
    original_root: Option<novarocks_connector_api::connector::DocumentIdentity>,
    change: PreparedChange,
    schema: SchemaRef,
}

pub(crate) fn prepare(
    declaration: &ConnectorDocumentPublicationDeclaration,
    metadata: &TableMetadata,
    replacements: &[ConnectorAggregateStateFieldReplacement],
    partitioning: Option<&ConnectorManagedPartitionSpecReplacement>,
    context: &ConnectorRequestContext,
) -> Result<ConnectorPreparedAggregateStateLayout, ConnectorError> {
    prepare_layout(
        declaration,
        metadata,
        context,
        !replacements.is_empty() || partitioning.is_some(),
        |control| {
            prepare_component_layout(declaration, metadata, replacements, partitioning, control)
        },
        replacements
            .iter()
            .map(|replacement| (&replacement.column, &replacement.value_type)),
    )
}

pub(crate) fn prepare_replacement(
    declaration: &ConnectorDocumentPublicationDeclaration,
    metadata: &TableMetadata,
    definition: &ConnectorAggregateStateLayoutDefinition,
    context: &ConnectorRequestContext,
) -> Result<ConnectorPreparedAggregateStateLayout, ConnectorError> {
    prepare_layout(
        declaration,
        metadata,
        context,
        true,
        |control| {
            crate::catalog_control::staged_create::prepare_state_replacement_layout(
                metadata, definition, control,
            )
        },
        definition.columns.iter().zip(&definition.declarations),
    )
}

fn prepare_layout<'a>(
    declaration: &ConnectorDocumentPublicationDeclaration,
    metadata: &TableMetadata,
    context: &ConnectorRequestContext,
    replacing_layout: bool,
    prepare: impl FnOnce(
        &dyn ConnectorOperationControl,
    ) -> Result<(PreparedChange, TableMetadata), ConnectorError>,
    fields: impl Iterator<
        Item = (
            &'a novarocks_connector_types::ConnectorColumnDefinition,
            &'a novarocks_scalar_types::ValueTypeRef,
        ),
    >,
) -> Result<ConnectorPreparedAggregateStateLayout, ConnectorError> {
    let expected_head = declaration.aggregate_state_head().ok_or_else(|| {
        invalid("Iceberg aggregate state layout preparation requires the exact original main")
    })?;
    let storage = declaration.aggregate_state_storage().ok_or_else(|| {
        invalid("Iceberg aggregate state layout preparation requires private ownership")
    })?;
    let original_root = declaration
        .expected_root()
        .filter(|(owner, _)| *owner == AGGREGATE_STATE_DOCUMENT_OWNER)
        .map(|(_, root)| root);
    if original_root.is_some() != expected_head.is_some() {
        return Err(invalid(
            "Iceberg aggregate state layout requires the original head and binding root",
        ));
    }
    crate::document_storage::observation::validate_expected_object(
        declaration.target_object_id(),
        metadata,
    )?;
    let expected_base = crate::commit::write_shared::mv_aggregate_state_base(
        &metadata.uuid().to_string(),
        "main",
        expected_head,
    )?;
    if declaration.expected_base() != &expected_base {
        return Err(invalid(
            "Iceberg aggregate state layout preparation has a different write base",
        ));
    }
    let original_requirements =
        crate::catalog_control::staged_create::layout_requirements(metadata, expected_head);
    let properties = validate_original(metadata, &original_requirements, original_root)?;
    crate::document_storage::keyed::aggregate_state::validate_owner(
        metadata,
        &properties.slots,
        storage,
    )?;

    let (mut change, prospective) = prepare(&context.original_operation_control())?;
    change.requirements = original_requirements;
    let prospective = if replacing_layout {
        crate::catalog_control::staged_create::enable_state_metadata_cleanup(
            &mut change,
            prospective,
        )?
    } else {
        prospective
    };
    let prepared = IcebergPreparedRepartition::for_state_layout(change, prospective)?;
    let prospective = prepared.prospective_metadata();
    validate_state_component_types(prospective, fields, context)?;
    let fields = crate::catalog_control::staged_create::prepared_document_field_bindings(
        prospective,
        context,
    )?;
    let write_fields = crate::metadata::with_pure_schema_creation(context, |creation| {
        crate::commit::write_shared::canonical_data_write_fields(prospective, creation)
    })?;
    let committed = prepared.committed().clone();
    let payload = ConnectorProcessLocalPayload::new(
        declaration.admission().owner().clone(),
        Arc::new(IcebergAggregateStateLayout {
            original_root,
            change: prepared.prepared_change(),
            schema: Arc::clone(prepared.prospective_metadata().current_schema()),
        }),
    );
    ConnectorPreparedAggregateStateLayout::try_new(
        declaration,
        fields,
        write_fields.into(),
        committed,
        payload,
    )
}

fn prepare_component_layout(
    declaration: &ConnectorDocumentPublicationDeclaration,
    metadata: &TableMetadata,
    replacements: &[ConnectorAggregateStateFieldReplacement],
    partitioning: Option<&ConnectorManagedPartitionSpecReplacement>,
    control: &dyn ConnectorOperationControl,
) -> Result<(PreparedChange, TableMetadata), ConnectorError> {
    let mut change = PreparedChange::default();
    let mut prospective = if replacements.is_empty() {
        metadata.clone()
    } else {
        let schema = prepare_schema(metadata, replacements, control)?;
        let build = metadata
            .clone()
            .into_builder(None)
            .add_schema(schema)
            .and_then(|builder| builder.set_current_schema(-1))
            .and_then(|builder| builder.build())
            .map_err(|error| {
                invalid(format!("prepare Iceberg state schema transition: {error}"))
            })?;
        change.updates.extend(build.changes);
        build.metadata
    };
    if let Some(partitioning) = partitioning {
        if partitioning.operation_id() != declaration.publication_id().into()
            || partitioning.storage_properties().is_some()
        {
            return Err(invalid(
                "Iceberg state layout requires partitioning from the same operation without storage properties",
            ));
        }
        let partition_change = prepare_managed_repartition(&prospective, partitioning, control)?;
        change
            .updates
            .extend(partition_change.prepared_change().updates);
        prospective = partition_change.prospective_metadata().clone();
    }

    Ok((change, prospective))
}

fn validate_state_component_types<'a>(
    metadata: &TableMetadata,
    declarations: impl Iterator<
        Item = (
            &'a novarocks_connector_types::ConnectorColumnDefinition,
            &'a novarocks_scalar_types::ValueTypeRef,
        ),
    >,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    let mut declarations = declarations.peekable();
    if declarations.peek().is_none() {
        return Ok(());
    }
    // A layout names durable state. The ordinary SQL read projection exposes
    // a plain Fixed field as VARBINARY and does not carry its storage width.
    let storage = crate::metadata::with_pure_schema_creation(context, |creation| {
        crate::schema_mapping::catalog_value::table(
            metadata,
            metadata.current_schema(),
            &[],
            creation,
        )
        .map_err(crate::metadata::metadata_creation_error)
    })?;
    for (column, value_type) in declarations {
        let updated = storage
            .schema()
            .fields()
            .iter()
            .zip(storage.bindings())
            .find_map(|(field, binding)| (field.name() == column.name.as_ref()).then_some(binding));
        if !updated.is_some_and(|binding| binding.value_type() == value_type) {
            return Err(invalid(
                "Iceberg cannot preserve the exact requested state component type",
            ));
        }
    }
    Ok(())
}

pub(super) fn admit(
    declaration: &ConnectorDocumentPublicationDeclaration,
    metadata: &TableMetadata,
) -> Result<Option<IcebergPreparedRepartition>, ConnectorError> {
    let Some((binding, _)) = declaration.aggregate_state_layout() else {
        return Ok(None);
    };
    let owner = declaration.admission().owner();
    let payload = binding.payload();
    payload.validate_owner(owner)?;
    let preview = payload.value::<IcebergAggregateStateLayout>(owner.catalog_name())?;
    validate_original(
        metadata,
        &preview.change.requirements,
        preview.original_root,
    )?;
    // Use the fresh metadata for unrelated live facts such as statistics and
    // location settings. Replay the already prepared prefix without renaming
    // fields or rebuilding the logical state request.
    let mut builder = metadata.clone().into_builder(None);
    let change = preview.change.clone();
    for update in &change.updates {
        builder = update
            .clone()
            .apply(builder)
            .map_err(|error| invalid(format!("apply Iceberg state layout preview: {error}")))?;
    }
    let metadata = builder
        .build()
        .map_err(|error| invalid(format!("open Iceberg state layout preview: {error}")))?
        .metadata;
    let prepared = IcebergPreparedRepartition::for_state_layout(change, metadata)?;
    let current = prepared.prospective_metadata();
    if &preview.schema != current.current_schema() || prepared.committed() != binding.partitioning()
    {
        return Err(invalid(
            "Iceberg prospective state layout changed before writer admission",
        ));
    }
    Ok(Some(prepared))
}

fn validate_original(
    metadata: &TableMetadata,
    requirements: &[TableRequirement],
    root: Option<novarocks_connector_api::connector::DocumentIdentity>,
) -> Result<crate::document_storage::keyed::view::KeyedProperties, ConnectorError> {
    for requirement in requirements {
        requirement.check(Some(metadata)).map_err(|error| {
            if matches!(requirement, TableRequirement::RefSnapshotIdMatch { .. }) {
                ConnectorError::from_domain(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    crate::commit::commit_failure::validation_failure(
                        crate::commit::model::CommitOperation::RefreshMaterializedView,
                        crate::commit::model::AGGREGATE_STATE_MAIN_ADVANCED,
                    ),
                )
            } else {
                invalid(format!(
                    "Iceberg aggregate state layout base changed: {error}"
                ))
            }
        })?;
    }
    let properties = crate::document_storage::keyed::view::parse_properties(metadata.properties())
        .map_err(crate::document_storage::observation::keyed_read_error)?;
    let named = properties.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER);
    if named.is_some_and(|observed| observed.dangling)
        || named.map(|observed| observed.identity) != root
        || crate::document_storage::keyed::aggregate_state::latest_layout_binding(
            &properties.slots,
        )? != root
    {
        return Err(invalid(
            "Iceberg aggregate state layout no longer has its original root",
        ));
    }
    Ok(properties)
}

fn prepare_schema(
    metadata: &TableMetadata,
    replacements: &[ConnectorAggregateStateFieldReplacement],
    control: &dyn ConnectorOperationControl,
) -> Result<Schema, ConnectorError> {
    let current = metadata.current_schema();
    let by_id = replacements
        .iter()
        .map(|replacement| {
            let id =
                i32::from_be_bytes(replacement.original_field_id.as_ref().try_into().map_err(
                    |_| invalid("Iceberg state component field ID has the wrong width"),
                )?);
            Ok((id, replacement))
        })
        .collect::<Result<BTreeMap<_, _>, ConnectorError>>()?;
    if by_id.len() != replacements.len() {
        return Err(invalid(
            "Iceberg state layout names a component more than once",
        ));
    }
    let protected = metadata
        .partition_specs_iter()
        .flat_map(|spec| spec.fields().iter().map(|field| field.source_id))
        .chain(
            metadata
                .default_sort_order()
                .fields
                .iter()
                .map(|field| field.source_id),
        )
        .chain(current.identifier_field_ids())
        .filter_map(|id| current.name_by_field_id(id))
        .collect::<Vec<_>>();
    let mut fields = Vec::with_capacity(current.as_struct().fields().len());
    let mut used = 0;
    let mut next_id = metadata.last_column_id();
    for field in current.as_struct().fields() {
        control.check_active()?;
        let Some(replacement) = by_id.get(&field.id) else {
            fields.push(Arc::clone(field));
            continue;
        };
        let subtree = format!("{}.", field.name);
        if field.name != replacement.column.name.as_ref()
            || protected
                .iter()
                .any(|name| *name == field.name || name.starts_with(&subtree))
        {
            return Err(invalid(
                "Iceberg state layout cannot replace a different column or a partition, sort, or identifier source",
            ));
        }
        used += 1;
        let fresh_id = next_id
            .checked_add(1)
            .ok_or_else(|| invalid("Iceberg state layout exhausted the field ID space"))?;
        next_id = fresh_id
            .checked_add(1)
            .ok_or_else(|| invalid("Iceberg state layout exhausted the field ID space"))?;
        let component = crate::catalog_control::type_mapping::aggregate_state_component_field(
            fresh_id,
            &replacement.column,
            &replacement.value_type,
            &mut next_id,
        )?;
        // The type author advances the next available ID for nested fields.
        next_id -= 1;
        fields.push(Arc::new(component));
    }
    if used != replacements.len() {
        return Err(invalid(
            "Iceberg state layout names an absent or nested component",
        ));
    }
    let schema = Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids(current.identifier_field_ids())
        .build()
        .map_err(|error| invalid(format!("build Iceberg state layout schema: {error}")))?;
    crate::schema_capability::admit_schema(&schema)?;
    Ok(schema)
}
