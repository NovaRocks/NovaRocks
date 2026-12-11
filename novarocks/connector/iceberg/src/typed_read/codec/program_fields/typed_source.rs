// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Provider-authored complete public read facts, retaining exact creators.

use super::*;
use crate::iceberg::spec::{PrimitiveType, Type};
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorReadExecutionSchema, ConnectorSourceFieldFacts,
    ConnectorSourceInitialDefault, ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape,
    MAX_CONNECTOR_SOURCE_FIELD_PATH_DEPTH,
};
use novarocks_scalar_types::{TemporalType, ValueKind, ValueLayout, ValueTypeRef};
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use std::{alloc::Layout, collections::HashMap};

use crate::typed_read::schema_binding::mutation_partition;

type CreationFailure = PureProviderCompileError<ConnectorError>;
fn invalid_creation(message: &'static str) -> CreationFailure {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message).into()
}
fn resource_creation() -> CreationFailure {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "Iceberg public source construction exceeds its finite source bounds",
    )
    .into()
}

pub(super) fn publish(
    relation: &IcebergRuntimeRelation,
    columns: &[&IcebergColumnHandle],

    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadPublicSchema, CreationFailure> {
    creation.work(1)?;
    let (schema, nominal, table, source_bytes) = match relation {
        IcebergRuntimeRelation::Table(table) => {
            creation.work(table.table_schema_json().len())?;
            let schema = table.parse_table_schema()?;
            creation.work(1)?;
            (
                Some(schema),
                Some(table.nominal_declarations()),
                Some(table),
                table.table_schema_json().len(),
            )
        }
        IcebergRuntimeRelation::ChangeWindow(window) => {
            creation.work(window.table_schema_json().len())?;
            let schema = window.parse_table_schema()?;
            creation.work(1)?;
            (
                Some(schema),
                Some(window.nominal_declarations()),
                None,
                window.table_schema_json().len(),
            )
        }
        IcebergRuntimeRelation::TableFunction(function) => {
            creation.work(function.table_schema_json().len())?;
            let schema = function.parse_table_schema()?;
            creation.work(1)?;
            (
                Some(schema),
                Some(function.nominal_declarations()),
                None,
                function.table_schema_json().len(),
            )
        }
        _ => {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg relation needs its own complete source author",
            )
            .into());
        }
    };
    let storage = creation.storage();
    let mut source_fields = creation.reserve::<Arc<Field>>(columns.len())?;
    let mut execution_fields = creation.reserve::<Arc<Field>>(columns.len())?;
    let mut bindings = creation.reserve::<FunctionValueType>(columns.len())?;
    let mut facts_count = 0usize;
    for column in columns {
        let field = resolve(relation, schema.as_ref(), column, creation)?;
        let mutation_type = if mutation_partition::is_file_metadata(column.base_field_id()) {
            creation.work(column.type_json().len())?;
            Some(parse_type(column.type_json(), "type_json")?)
        } else {
            None
        };
        facts_count = facts_count
            .checked_add(count_fields(
                field
                    .map(|f| f.field_type.as_ref())
                    .or(mutation_type.as_ref()),
                1,
                creation,
            )?)
            .ok_or_else(resource_creation)?;
    }
    let mut facts = creation.reserve::<ConnectorSourceFieldFacts>(facts_count)?;
    let mut path = [0; MAX_CONNECTOR_SOURCE_FIELD_PATH_DEPTH];
    for (ordinal, column) in columns.iter().enumerate() {
        let source = resolve(relation, schema.as_ref(), column, creation)?;
        let owned;
        let source = match source {
            Some(source) => source,
            None => {
                creation.work(column.type_json().len())?;
                let ty = parse_type(column.type_json(), "type_json")?;
                creation.work(1)?;
                let name = creation.text(column.base_column_identity().name())?;
                creation.request(Layout::new::<Type>())?;
                creation.work(1)?;
                owned = NestedField {
                    id: column.base_field_id(),
                    name,
                    required: !column.nullable(),
                    field_type: Box::new(ty),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                };
                &owned
            }
        };
        validate_column_declaration(source, column, schema.as_ref(), table, relation, creation)?;
        let empty = Default::default();
        let column_nominals = if mutation_partition::is_file_metadata(source.id) {
            &empty
        } else {
            nominal.unwrap_or(&empty)
        };
        if let Some(table) = sql_table_name(relation)
            && let Some(field) = crate::schema_mapping::nominal_declaration::retired_largeint_field(
                source,
                column_nominals,
                &mut || creation.work(1),
            )?
        {
            return Err(
                crate::schema_mapping::nominal_declaration::retired_largeint_error(table, field)
                    .into(),
            );
        }
        let declared = match column
            .table_changes_role()
            .and_then(TableChangesColumnRole::temporal_type)
        {
            Some(temporal) => event_timestamp_declaration(temporal, creation)?,
            None => crate::schema_mapping::typed_value::from_field(
                source,
                column.nullable(),
                column_nominals,
                column.scalar_integer_domain(),
                relation
                    .read_projection()
                    .for_column(column.base_field_id()),
                creation,
            )?,
        };
        let source_name = creation.text(&source.name)?;
        source_fields.push(creation.arc(Field::new(
            source_name,
            declared.source_layout,
            column.nullable(),
        ))?);
        let execution_name = creation.text(&source.name)?;
        execution_fields.push(creation.arc(Field::new(
            execution_name,
            declared.binding.data_type().clone(),
            column.nullable(),
        ))?);
        bindings.push(declared.binding);
        path[0] = u32::try_from(ordinal).map_err(|_| resource_creation())?;
        let source_id = column.table_changes_role().is_none().then_some(source.id);
        append_facts(
            source,
            source_id,
            &mut path,
            1,
            &mut facts,
            source_bytes,
            creation,
        )?;
    }
    let source_fields = creation.arrow_fields(source_fields)?;
    let source_schema = creation.arc(arrow::datatypes::Schema::new(source_fields))?;
    let shape =
        ConnectorSourceSchemaShape::try_new_observed(source_schema, storage.clone(), |units| {
            creation.work(units)
        })?;
    let (request, work) = creation.observers();
    let source = ConnectorSourceSchemaFacts::try_new_observed(
        shape,
        HashMap::new(),
        facts.into_boxed_slice(),
        storage.clone(),
        |layout| request(layout).map_err(CreationFailure::Control),
        |units| work(units).map_err(CreationFailure::Control),
    )?;
    let fields = creation.arrow_fields(execution_fields)?;
    let schema = creation.arc(arrow::datatypes::Schema::new(fields))?;
    let (request, work) = creation.observers();
    let execution = ConnectorReadExecutionSchema::try_new_observed(
        schema,
        bindings.into_boxed_slice(),
        storage.clone(),
        |layout| request(layout).map_err(CreationFailure::Control),
        |units| work(units).map_err(CreationFailure::Control),
    )?;
    let (request, work) = creation.observers();
    ConnectorReadPublicSchema::try_new_typed_observed(
        &execution,
        &source,
        storage,
        |layout| request(layout).map_err(CreationFailure::Control),
        |units| work(units).map_err(CreationFailure::Control),
    )
}

fn event_timestamp_declaration(
    temporal: TemporalType,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<crate::schema_mapping::typed_value::DeclaredValue, CreationFailure> {
    creation
        .request(ValueTypeRef::storage_allocation_layout().map_err(|_| resource_creation())?)?;
    creation.work(1)?;
    let value = ValueTypeRef::try_new(ValueKind::Temporal(temporal), false, creation.storage())
        .map_err(|_| invalid_creation("invalid Iceberg event timestamp type"))?;
    creation.request(ValueLayout::storage_allocation_layout().map_err(|_| resource_creation())?)?;
    creation.work(1)?;
    let layout = ValueLayout::try_from_normalized_arrow(temporal.carrier(), creation.storage())
        .map_err(|_| invalid_creation("invalid Iceberg event timestamp layout"))?;
    creation.work(1)?;
    let binding = FunctionValueType::try_from_value(value, layout)
        .map_err(|_| invalid_creation("Iceberg event timestamp type and carrier differ"))?;
    Ok(crate::schema_mapping::typed_value::DeclaredValue {
        source_layout: event_timestamp_source_layout(),
        binding,
    })
}

fn resolve<'a>(
    relation: &IcebergRuntimeRelation,
    schema: Option<&'a Schema>,
    column: &IcebergColumnHandle,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<Option<&'a NestedField>, CreationFailure> {
    if column.table_changes_role().is_some() {
        creation.work(1)?;
        if !matches!(relation, IcebergRuntimeRelation::TableFunction(_)) {
            return Err(invalid_creation(
                "event column needs an Iceberg table_changes relation",
            ));
        }
        return Ok(None);
    }
    if IcebergMetadataColumn::from_field_id(column.base_field_id()).is_some()
        || column.base_field_id() == ICEBERG_CHANGE_OP_FIELD_ID
        || mutation_partition::is_file_metadata(column.base_field_id())
        || schema.is_none()
    {
        creation.work(1)?;
        return Ok(None);
    }
    let schema = schema.ok_or_else(|| invalid_creation("Iceberg source schema is absent"))?;
    let mut current = None;
    for field in schema.as_struct().fields() {
        creation.work(1)?;
        if field.id == column.base_field_id() {
            current = Some(field.as_ref());
            break;
        }
    }
    let mut field = current
        .ok_or_else(|| invalid_creation("Iceberg read ID is absent from its frozen schema"))?;
    for id in column.field_id_path() {
        let Type::Struct(children) = field.field_type.as_ref() else {
            return Err(invalid_creation(
                "Iceberg read dereference requires an authoritative struct",
            ));
        };
        let mut child = None;
        for candidate in children.fields() {
            creation.work(1)?;
            if candidate.id == *id {
                child = Some(candidate.as_ref());
                break;
            }
        }
        field = child.ok_or_else(|| {
            invalid_creation("Iceberg read dereference is absent from its frozen source")
        })?;
    }
    Ok(Some(field))
}

fn count_fields(
    ty: Option<&Type>,
    depth: usize,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<usize, CreationFailure> {
    creation.work(1)?;
    if depth > novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            novarocks_scalar_types::ValueTypeError::TooDeep.to_string(),
        )
        .into());
    }
    let mut count = 1usize;
    match ty {
        Some(Type::Struct(fields)) => {
            for field in fields.fields() {
                count = count
                    .checked_add(count_fields(Some(&field.field_type), depth + 1, creation)?)
                    .ok_or_else(resource_creation)?;
            }
        }
        Some(Type::List(list)) => {
            count = count
                .checked_add(count_fields(
                    Some(&list.element_field.field_type),
                    depth + 1,
                    creation,
                )?)
                .ok_or_else(resource_creation)?;
        }
        Some(Type::Map(map)) => {
            for field in [&map.key_field, &map.value_field] {
                count = count
                    .checked_add(count_fields(Some(&field.field_type), depth + 1, creation)?)
                    .ok_or_else(resource_creation)?;
            }
        }
        _ => {}
    }
    Ok(count)
}

fn validate_column_declaration(
    source: &NestedField,
    column: &IcebergColumnHandle,
    schema: Option<&Schema>,
    table: Option<&IcebergTableHandle>,
    relation: &IcebergRuntimeRelation,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<(), CreationFailure> {
    if let IcebergRuntimeRelation::TableFunction(function) = relation {
        creation.work(1)?;
        if let Some(role) = column.table_changes_role() {
            let expected = IcebergColumnHandle::table_changes_column(role)?;
            if &expected != column {
                return Err(invalid_creation(
                    "Iceberg event column differs from its declared role",
                ));
            }
        } else {
            if IcebergMetadataColumn::from_field_id(column.base_field_id()).is_some()
                || column.base_field_id() == ICEBERG_CHANGE_OP_FIELD_ID
                || mutation_partition::is_file_metadata(column.base_field_id())
            {
                return Err(invalid_creation(
                    "Iceberg table_changes does not expose table metadata columns",
                ));
            }
            let expected = function
                .scalar_integer_domains()
                .get(&column.base_field_id())
                .copied()
                .filter(|_| column.is_base_column());
            if column.scalar_integer_domain() != expected {
                return Err(invalid_creation(
                    "Iceberg table_changes integer domain differs from the end schema",
                ));
            }
        }
    }
    if let Some(metadata) = IcebergMetadataColumn::from_field_id(column.base_field_id()) {
        if !column.is_base_column()
            || metadata.column_name() != column.base_column_identity().name()
            || source.field_type.as_ref() != &Type::Primitive(metadata.declared_type())
            || metadata == IcebergMetadataColumn::IsDeleted
        {
            return Err(invalid_creation(
                "Iceberg metadata column differs from its real source author",
            ));
        }
    } else if mutation_partition::is_file_metadata(source.id) {
        let table = table
            .ok_or_else(|| invalid_creation("Iceberg mutation metadata needs a table source"))?;
        creation.work(table.mutation_partition_type_json().map_or(0, str::len))?;
        let schema = table.mutation_metadata()?.ok_or_else(|| {
            invalid_creation("Iceberg table did not declare mutation file metadata")
        })?;
        let expected = schema.read_field(source.id, !column.nullable());
        if !matches!(relation, IcebergRuntimeRelation::Table(_))
            || !column.is_base_column()
            || source.name != expected.name
            || source.required != expected.required
            || source.field_type != expected.field_type
        {
            return Err(invalid_creation(
                "Iceberg mutation metadata differs from its pinned declaration",
            ));
        }
    } else if source.id == ICEBERG_CHANGE_OP_FIELD_ID {
        if !matches!(relation, IcebergRuntimeRelation::ChangeWindow(_))
            || !column.is_base_column()
            || column.base_column_identity().name()
                != crate::typed_read::change_window::ICEBERG_CHANGE_OP_COLUMN
            || column.nullable()
            || source.field_type.as_ref() != &Type::Primitive(PrimitiveType::Int)
        {
            return Err(invalid_creation(
                "Iceberg change operation column differs from its explicit source",
            ));
        }
    } else if let Some(schema) = schema
        && column.table_changes_role().is_none()
    {
        let mut root = None;
        for field in schema.as_struct().fields() {
            creation.work(1)?;
            if field.id == column.base_field_id() {
                root = Some(field.as_ref());
                break;
            }
        }
        let mut field =
            root.ok_or_else(|| invalid_creation("Iceberg column has no root source identity"))?;
        let base_field = field;
        validate_identity(field, column.base_column_identity(), creation)?;
        let mut nullable = !field.required;
        for id in column.field_id_path() {
            let Type::Struct(fields) = field.field_type.as_ref() else {
                return Err(invalid_creation(
                    "Iceberg source projection has a non-struct ancestor",
                ));
            };
            let mut child = None;
            for candidate in fields.fields() {
                creation.work(1)?;
                if candidate.id == *id {
                    child = Some(candidate.as_ref());
                    break;
                }
            }
            field =
                child.ok_or_else(|| invalid_creation("Iceberg source projection ID is absent"))?;
            nullable |= !field.required;
        }
        creation.work(1)?;
        if column.nullable() != nullable {
            return Err(invalid_creation(
                "Iceberg column NULL contract differs from its full source path",
            ));
        }
        creation.work(column.base_type_json().len())?;
        let base = parse_type(column.base_type_json(), "base_type_json")?;
        creation.work(1)?;
        if &base != base_field.field_type.as_ref() {
            return Err(invalid_creation(
                "Iceberg base declaration differs from its authoritative source",
            ));
        }
    }
    if let IcebergRuntimeRelation::ChangeWindow(window) = relation {
        let mut found = source.id == ICEBERG_CHANGE_OP_FIELD_ID;
        for expected in window.columns() {
            creation.work(1)?;
            if expected == column {
                found = true;
                break;
            }
        }
        if !found {
            return Err(invalid_creation(
                "Iceberg column differs from its exact frozen change window",
            ));
        }
    }
    creation.work(column.type_json().len())?;
    let declared = parse_type(column.type_json(), "type_json")?;
    creation.work(1)?;
    if &declared != source.field_type.as_ref() {
        return Err(invalid_creation(
            "Iceberg private type differs from its authoritative source",
        ));
    }
    if let Some(table) = table {
        let expected = table
            .scalar_integer_domains()
            .get(&column.base_field_id())
            .copied();
        if column.scalar_integer_domain() != expected {
            return Err(invalid_creation(
                "Iceberg integer source declaration was not preserved",
            ));
        }
    }
    Ok(())
}

fn validate_identity(
    source: &NestedField,
    identity: &ColumnIdentity,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<(), CreationFailure> {
    creation.work(source.name.len())?;
    creation.work(1)?;
    let kind = match source.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => {
            crate::typed_read::ColumnIdentityCategory::Primitive
        }
        Type::Struct(_) => crate::typed_read::ColumnIdentityCategory::Struct,
        Type::List(_) => crate::typed_read::ColumnIdentityCategory::Array,
        Type::Map(_) => crate::typed_read::ColumnIdentityCategory::Map,
    };
    if identity.field_id() != source.id
        || identity.name() != source.name
        || identity.category() != kind
    {
        return Err(invalid_creation(
            "Iceberg column identity differs from its explicit source tree",
        ));
    }
    match source.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => {
            if !identity.children().is_empty() {
                return Err(invalid_creation(
                    "Iceberg primitive identity has source children",
                ));
            }
        }
        Type::Struct(fields) => {
            if identity.children().len() != fields.fields().len() {
                return Err(invalid_creation("Iceberg identity child counts differ"));
            }
            for (field, identity) in fields.fields().iter().zip(identity.children()) {
                validate_identity(field, identity, creation)?;
            }
        }
        Type::List(list) => {
            if identity.children().len() != 1 {
                return Err(invalid_creation(
                    "Iceberg list identity child count differs",
                ));
            }
            validate_identity(&list.element_field, &identity.children()[0], creation)?;
        }
        Type::Map(map) => {
            if identity.children().len() != 2 {
                return Err(invalid_creation("Iceberg map identity child counts differ"));
            }
            validate_identity(&map.key_field, &identity.children()[0], creation)?;
            validate_identity(&map.value_field, &identity.children()[1], creation)?;
        }
    }
    Ok(())
}

fn append_facts(
    source: &NestedField,
    source_id: Option<i32>,
    path: &mut [u32; MAX_CONNECTOR_SOURCE_FIELD_PATH_DEPTH],
    depth: usize,
    facts: &mut Vec<ConnectorSourceFieldFacts>,
    source_bytes: usize,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<(), CreationFailure> {
    creation.work(1)?;
    let storage = creation.storage();
    let mut owned_path = creation.reserve::<u32>(depth)?;
    creation.work(std::mem::size_of_val(&path[..depth]))?;
    owned_path.extend_from_slice(&path[..depth]);
    let initial_default = if let Some(default) = &source.initial_default {
        // The SDK literal codec is an original finite source operation. Caller
        // control observes its input bound before entry and its exit afterwards.
        creation.work(source_bytes)?;
        let value = default
            .clone()
            .try_into_json(&source.field_type)
            .map_err(|_| {
                invalid_creation("Iceberg authoritative initial default cannot be encoded")
            })?;
        let json = value.to_string();
        creation.work(1)?;
        let payload = Layout::array::<u8>(json.len()).map_err(|_| resource_creation())?;
        creation.request(
            novarocks_scalar_types::owned_resources::layout::arc_layout(payload)
                .map_err(|_| resource_creation())?,
        )?;
        creation.work(json.len())?;
        Some(ConnectorSourceInitialDefault::json(
            Arc::<str>::from(json.as_str()),
            storage.clone(),
        ))
    } else {
        None
    };
    let (attrs, attrs_retained) = source_attributes(source, creation)?;
    let (request, work) = creation.observers();
    let fact = ConnectorSourceFieldFacts::try_new_observed(
        owned_path.into_boxed_slice(),
        source_id,
        initial_default,
        attrs,
        &[PARQUET_FIELD_ID_META_KEY, ICEBERG_INITIAL_DEFAULT_META_KEY],
        storage,
        attrs_retained,
        |layout| request(layout).map_err(CreationFailure::Control),
        |units| work(units).map_err(CreationFailure::Control),
    )?;
    facts.push(fact);
    // The count pass admits logical D before this author writes any path.
    // Each Map adds one physical entries ordinal before its two children.
    match source.field_type.as_ref() {
        Type::Struct(fields) => {
            for (ordinal, field) in fields.fields().iter().enumerate() {
                path[depth] = u32::try_from(ordinal).map_err(|_| resource_creation())?;
                append_facts(
                    field,
                    Some(field.id),
                    path,
                    depth + 1,
                    facts,
                    source_bytes,
                    creation,
                )?;
            }
        }
        Type::List(list) => {
            path[depth] = 0;
            append_facts(
                &list.element_field,
                Some(list.element_field.id),
                path,
                depth + 1,
                facts,
                source_bytes,
                creation,
            )?;
        }
        Type::Map(map) => {
            path[depth] = 0;
            for (ordinal, field) in [&map.key_field, &map.value_field].into_iter().enumerate() {
                path[depth + 1] = ordinal as u32;
                append_facts(
                    field,
                    Some(field.id),
                    path,
                    depth + 2,
                    facts,
                    source_bytes,
                    creation,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn source_attributes(
    source: &NestedField,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<(HashMap<String, String>, usize), CreationFailure> {
    let mut input = [None, None, None];
    let mut count = 0;
    if let Some(doc) = &source.doc {
        input[count] = Some(("doc", doc.as_str()));
        count += 1;
    }
    if matches!(source.field_type.as_ref(), Type::Variant(_)) {
        input[count] = Some(("ARROW:extension:name", "arrow.parquet.variant"));
        count += 1;
        // The pinned Iceberg SDK's VariantExtensionType serializes no metadata.
        // Preserve that actual source absence instead of fabricating an empty key.
    }
    let mut attrs = HashMap::new();
    let layout = novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout::<
        String,
        String,
    >(count)
    .map_err(|_| resource_creation())?;
    let mut retained = layout.layout.map_or(0, |layout| layout.size());
    if let Some(layout) = layout.layout {
        creation.request(layout)?;
    }
    let key_bytes = input.iter().flatten().map(|(key, _)| key.len()).sum();
    let max_key = input
        .iter()
        .flatten()
        .map(|(key, _)| key.len())
        .max()
        .unwrap_or(0);
    creation.work(
        novarocks_scalar_types::owned_resources::hashmap::fresh_string_table_work_upper_bound(
            count, key_bytes, max_key,
        )
        .map_err(|_| resource_creation())?,
    )?;
    attrs.try_reserve(count).map_err(|_| resource_creation())?;
    for (key, value) in input.into_iter().flatten() {
        retained = retained
            .checked_add(key.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or_else(resource_creation)?;
        let key = creation.text(key)?;
        let value = creation.text(value)?;
        creation.work(1)?;
        attrs.insert(key, value);
    }
    Ok((attrs, retained))
}
