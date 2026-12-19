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

//! Complete values from explicit Iceberg declarations. Arrow annotations are
//! an outward format projection and supply none of these semantic decisions.

use crate::iceberg::spec::{PrimitiveType, Type};
use crate::typed_read::runtime::IcebergReadProjection;
use arrow::datatypes::{DataType, Field, TimeUnit};
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, PureConnectorCompileError};
use novarocks_scalar_types::{
    FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
};
use std::sync::Arc;

pub(crate) type Failure = PureConnectorCompileError<ConnectorError>;
#[derive(Clone, Copy)]
pub(crate) enum StoragePurpose {
    Catalog,
    Discovery,
}

#[derive(Clone, Copy)]
enum DeclarationPurpose {
    Read(IcebergReadProjection),
    Storage(StoragePurpose),
    CanonicalWriteInput,
}

impl DeclarationPurpose {
    fn invalid_source(self, message: impl Into<String>) -> Failure {
        let error = ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
        match self {
            Self::Storage(StoragePurpose::Discovery) => {
                crate::table_definition::column_definition_error(error)
            }
            _ => error,
        }
        .into()
    }
}

pub(crate) struct DeclaredValue {
    pub(crate) source_layout: DataType,
    pub(crate) binding: FunctionValueType,
}

/// A raw Fixed value is projected only when the formal Iceberg type and its
/// validated field-ID domain agree that it is plain storage.
pub(crate) fn plain_fixed_width(
    primitive: &PrimitiveType,
    domain: ValueLogicalType,
) -> Option<i32> {
    match (primitive, domain) {
        (PrimitiveType::Fixed(width), ValueLogicalType::Physical) => i32::try_from(*width).ok(),
        _ => None,
    }
}

pub(crate) fn contains_sql_read_projection(
    fields: &[Arc<crate::iceberg::spec::NestedField>],
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    projection: IcebergReadProjection,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<bool, Failure> {
    for field in fields {
        creation.work(1)?;
        let contains = match field.field_type.as_ref() {
            Type::Primitive(primitive) => {
                (matches!(primitive, PrimitiveType::String | PrimitiveType::Binary)
                    || (matches!(primitive, PrimitiveType::Fixed(_))
                        && projection.projects_fixed_as_binary()))
                    && !nominals.contains_key(&field.id)
            }
            Type::Struct(fields) => {
                contains_sql_read_projection(fields.fields(), nominals, projection, creation)?
            }
            Type::List(list) => contains_sql_read_projection(
                std::slice::from_ref(&list.element_field),
                nominals,
                projection,
                creation,
            )?,
            Type::Map(map) => {
                contains_sql_read_projection(
                    std::slice::from_ref(&map.key_field),
                    nominals,
                    projection,
                    creation,
                )? || contains_sql_read_projection(
                    std::slice::from_ref(&map.value_field),
                    nominals,
                    projection,
                    creation,
                )?
            }
            Type::Variant(_) => false,
        };
        if contains {
            return Ok(true);
        }
    }
    Ok(false)
}
fn invalid(message: &'static str) -> Failure {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message).into()
}
fn resource() -> Failure {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "Iceberg complete value construction exceeds its finite source bounds",
    )
    .into()
}

/// Source offset choices remain the existing SQL-read mapping: LIST uses
/// 32-bit offsets, ordinary BINARY is Binary, VARIANT is LargeBinary, and UTC
/// storage timestamps retain their source units. The SQL binding describes
/// the canonical temporal carrier independently.
pub(crate) fn from_declaration(
    declaration: &Type,
    nullable: bool,
    nominal: Option<ValueLogicalType>,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    from_declaration_with_nominals(
        declaration,
        nullable,
        nominal,
        integer,
        &Default::default(),
        DeclarationPurpose::Storage(StoragePurpose::Catalog),
        creation,
    )
}

pub(crate) fn from_system_read_declaration(
    declaration: &Type,
    nullable: bool,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    from_declaration_with_nominals(
        declaration,
        nullable,
        None,
        None,
        &Default::default(),
        DeclarationPurpose::Read(IcebergReadProjection::Sql),
        creation,
    )
}

pub(crate) fn from_field(
    field: &crate::iceberg::spec::NestedField,
    nullable: bool,
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    projection: IcebergReadProjection,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    from_declaration_with_nominals(
        &field.field_type,
        nullable,
        nominals.get(&field.id).map(|domain| domain.logical_type()),
        integer,
        nominals,
        DeclarationPurpose::Read(projection),
        creation,
    )
}

pub(crate) fn from_storage_field(
    field: &crate::iceberg::spec::NestedField,
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    purpose: StoragePurpose,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    from_declaration_with_nominals(
        &field.field_type,
        !field.required,
        nominals.get(&field.id).map(|domain| domain.logical_type()),
        integer,
        nominals,
        DeclarationPurpose::Storage(purpose),
        creation,
    )
}

/// The same declaration author, with explicit raw Fixed data leaves exposed
/// as byte strings for writing. Nominal carriers and required flags remain
/// authored by the original schema, not inferred from physical width.
pub(crate) fn from_write_field(
    field: &crate::iceberg::spec::NestedField,
    nullable: bool,
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    from_declaration_with_nominals(
        &field.field_type,
        nullable,
        nominals.get(&field.id).map(|domain| domain.logical_type()),
        integer,
        nominals,
        DeclarationPurpose::CanonicalWriteInput,
        creation,
    )
}

fn from_declaration_with_nominals(
    declaration: &Type,
    nullable: bool,
    nominal: Option<ValueLogicalType>,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    purpose: DeclarationPurpose,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<DeclaredValue, Failure> {
    let (source_layout, layout, semantic) = author(
        declaration,
        nullable,
        nominal,
        integer,
        nominals,
        purpose,
        1,
        creation,
    )?;
    creation.request(ValueLayout::storage_allocation_layout().map_err(|_| resource())?)?;
    let storage = creation.storage();
    let layout = ValueLayout::try_from_normalized_arrow_observed(layout, storage, |units| {
        creation.work(units).map_err(LayoutFailure::Caller)
    })
    .map_err(LayoutFailure::into_failure)?;
    creation.work(1)?;
    let binding = bind_layout(semantic, layout)?;
    Ok(DeclaredValue {
        source_layout,
        binding,
    })
}

fn bind_layout(semantic: ValueTypeRef, layout: ValueLayout) -> Result<FunctionValueType, Failure> {
    // Both values are already authored by this engine. A disagreement
    // between them is an internal failure, independent of the source.
    FunctionValueType::try_from_value(semantic, layout).map_err(|_| {
        invalid("Iceberg complete declaration differs from its exact execution layout")
    })
}

fn author(
    declaration: &Type,
    nullable: bool,
    nominal: Option<ValueLogicalType>,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    nominals: &super::nominal_declaration::NominalSourceDeclarations,
    purpose: DeclarationPurpose,
    depth: usize,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<(DataType, DataType, ValueTypeRef), Failure> {
    creation.work(1)?;
    if depth > novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        return Err(
            purpose.invalid_source(novarocks_scalar_types::ValueTypeError::TooDeep.to_string())
        );
    }
    let storage = creation.storage();
    let (source, layout, kind) = match declaration {
        Type::Primitive(primitive) if crate::temporal::declaration(primitive).is_some() => {
            if nominal.is_some() || integer.is_some() {
                return Err(invalid(
                    "Iceberg temporal field carries an unrelated domain",
                ));
            }
            let declaration = crate::temporal::declaration(primitive).unwrap();
            (
                primitive_layout(primitive, None)?,
                declaration.carrier(),
                ValueKind::Temporal(declaration),
            )
        }
        Type::Primitive(_) | Type::Variant(_) => {
            let (source, domain) = match declaration {
                Type::Primitive(primitive) => (
                    primitive_layout_for(primitive, integer, purpose)?,
                    nominal.unwrap_or(match primitive {
                        PrimitiveType::Uuid => ValueLogicalType::Uuid,
                        _ => ValueLogicalType::Physical,
                    }),
                ),
                Type::Variant(_) => {
                    if integer.is_some() {
                        return Err(invalid(
                            "Iceberg narrow integer domain targets non-INT storage",
                        ));
                    }
                    // This is the existing SQL declaration carrier, not an SDK
                    // physical Variant/shredding conversion or writer capability.
                    (
                        DataType::LargeBinary,
                        nominal.unwrap_or(ValueLogicalType::Variant),
                    )
                }
                _ => unreachable!("scalar declaration arm"),
            };
            domain.validate_carrier(&source).map_err(|_| {
                invalid("Iceberg source domain conflicts with its declared primitive carrier")
            })?;
            let raw_fixed = match declaration {
                Type::Primitive(primitive) => plain_fixed_width(primitive, domain).is_some(),
                _ => false,
            };
            let projects_fixed_as_binary = match purpose {
                DeclarationPurpose::Read(projection) => projection.projects_fixed_as_binary(),
                DeclarationPurpose::Storage(_) => false,
                DeclarationPurpose::CanonicalWriteInput => true,
            };
            let data_type = if raw_fixed && projects_fixed_as_binary {
                DataType::Binary
            } else {
                source.clone()
            };
            let kind = match domain {
                ValueLogicalType::Physical => match data_type {
                    DataType::Utf8 => ValueKind::String,
                    DataType::Binary => ValueKind::Binary,
                    _ => ValueKind::Scalar(data_type.clone()),
                },
                domain => ValueKind::Nominal(domain),
            };
            let layout = match purpose {
                DeclarationPurpose::Read(projection) => projection.byte_carrier(&data_type, domain),
                DeclarationPurpose::CanonicalWriteInput if !raw_fixed => kind
                    .ordinary_byte_execution_layout()
                    .unwrap_or_else(|| data_type.clone()),
                _ => data_type.clone(),
            };
            (source, layout, kind)
        }
        Type::Struct(fields) => {
            if nominal.is_some() || integer.is_some() {
                return Err(invalid("Iceberg scalar declaration targets a struct"));
            }
            let mut source = creation.reserve::<Arc<Field>>(fields.fields().len())?;
            let mut layouts = creation.reserve::<Arc<Field>>(fields.fields().len())?;
            let mut semantic = creation.reserve::<ValueField>(fields.fields().len())?;
            for field in fields.fields() {
                let (source_type, layout_type, child) = author(
                    &field.field_type,
                    !field.required,
                    nominals.get(&field.id).map(|domain| domain.logical_type()),
                    None,
                    nominals,
                    purpose,
                    depth + 1,
                    creation,
                )?;
                let source_name = creation.text(&field.name)?;
                source.push(creation.arc(Field::new(source_name, source_type, !field.required))?);
                let layout_name = creation.text(&field.name)?;
                layouts.push(creation.arc(Field::new(
                    layout_name,
                    layout_type,
                    !field.required,
                ))?);
                let name = creation.text(&field.name)?.into_boxed_str();
                creation
                    .request(ValueField::storage_allocation_layout().map_err(|_| resource())?)?;
                creation.work(1)?;
                semantic.push(ValueField::new(name, child, storage.clone()));
            }
            (
                DataType::Struct(creation.arrow_fields(source)?),
                DataType::Struct(creation.arrow_fields(layouts)?),
                ValueKind::Struct(semantic.into_boxed_slice()),
            )
        }
        Type::List(list) => {
            if nominal.is_some() || integer.is_some() {
                return Err(invalid("Iceberg scalar declaration targets a list"));
            }
            let item = &list.element_field;
            let (source_type, layout_type, child) = author(
                &item.field_type,
                !item.required,
                nominals.get(&item.id).map(|domain| domain.logical_type()),
                None,
                nominals,
                purpose,
                depth + 1,
                creation,
            )?;
            let source_name = creation.text(&item.name)?;
            let source_field =
                creation.arc(Field::new(source_name, source_type, !item.required))?;
            let layout_name = creation.text("item")?;
            let layout_field =
                creation.arc(Field::new(layout_name, layout_type, !item.required))?;
            (
                DataType::List(source_field),
                DataType::List(layout_field),
                ValueKind::List(child),
            )
        }
        Type::Map(map) => {
            if nominal.is_some() || integer.is_some() {
                return Err(invalid("Iceberg scalar declaration targets a map"));
            }
            let mut sources = creation.reserve::<Arc<Field>>(2)?;
            let mut layouts = creation.reserve::<Arc<Field>>(2)?;
            let (key_source, key_layout, key) = author(
                &map.key_field.field_type,
                !map.key_field.required,
                nominals
                    .get(&map.key_field.id)
                    .map(|domain| domain.logical_type()),
                None,
                nominals,
                purpose,
                depth + 1,
                creation,
            )?;
            let (value_source, value_layout, value) = author(
                &map.value_field.field_type,
                !map.value_field.required,
                nominals
                    .get(&map.value_field.id)
                    .map(|domain| domain.logical_type()),
                None,
                nominals,
                purpose,
                depth + 1,
                creation,
            )?;
            for (field, source_type, layout_type, role) in [
                (&map.key_field, key_source, key_layout, "key"),
                (&map.value_field, value_source, value_layout, "value"),
            ] {
                let source_name = creation.text(&field.name)?;
                sources.push(creation.arc(Field::new(
                    source_name,
                    source_type,
                    !field.required,
                ))?);
                let layout_name = creation.text(role)?;
                layouts.push(creation.arc(Field::new(
                    layout_name,
                    layout_type,
                    !field.required,
                ))?);
            }
            let source_entries = DataType::Struct(creation.arrow_fields(sources)?);
            let layout_entries = DataType::Struct(creation.arrow_fields(layouts)?);
            let source_name = creation.text("entries")?;
            let source_entries = creation.arc(Field::new(source_name, source_entries, false))?;
            let layout_name = creation.text("entries")?;
            let layout_entries = creation.arc(Field::new(layout_name, layout_entries, false))?;
            (
                DataType::Map(source_entries, false),
                DataType::Map(layout_entries, false),
                ValueKind::Map { key, value },
            )
        }
    };
    creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| resource())?)?;
    creation.work(1)?;
    let semantic = ValueTypeRef::try_new(kind, nullable, storage).map_err(|error| {
        const MESSAGE: &str = "Iceberg source has an invalid complete semantic declaration";
        // Decimal parameters and key nullability come from the table. Other
        // construction failures (including work overflow) stay with the engine.
        if matches!(
            error,
            novarocks_scalar_types::ExecutionValueTypeError::Invalid(_)
        ) && (matches!(declaration, Type::Primitive(PrimitiveType::Decimal { .. }))
            || matches!(declaration, Type::Map(map) if !map.key_field.required))
        {
            purpose.invalid_source(MESSAGE)
        } else {
            invalid(MESSAGE)
        }
    })?;
    Ok((source, layout, semantic))
}

pub(crate) fn primitive_layout(
    primitive: &PrimitiveType,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
) -> Result<DataType, Failure> {
    primitive_layout_for(
        primitive,
        integer,
        DeclarationPurpose::Storage(StoragePurpose::Catalog),
    )
}

fn primitive_layout_for(
    primitive: &PrimitiveType,
    integer: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    purpose: DeclarationPurpose,
) -> Result<DataType, Failure> {
    if let Some(integer) = integer {
        if primitive != &PrimitiveType::Int {
            return Err(invalid(
                "Iceberg narrow integer domain targets non-INT storage",
            ));
        }
        return Ok(integer.data_type());
    }
    Ok(match primitive {
        PrimitiveType::Boolean => DataType::Boolean,
        PrimitiveType::Int => DataType::Int32,
        PrimitiveType::Long => DataType::Int64,
        PrimitiveType::Float => DataType::Float32,
        PrimitiveType::Double => DataType::Float64,
        PrimitiveType::Decimal { precision, scale } => DataType::Decimal128(
            u8::try_from(*precision).map_err(|_| {
                purpose.invalid_source("Iceberg decimal precision exceeds its carrier")
            })?,
            i8::try_from(*scale)
                .map_err(|_| purpose.invalid_source("Iceberg decimal scale exceeds its carrier"))?,
        ),
        PrimitiveType::Date => DataType::Date32,
        PrimitiveType::Time => DataType::Time64(TimeUnit::Microsecond),
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        }
        PrimitiveType::String => DataType::Utf8,
        PrimitiveType::Uuid => DataType::FixedSizeBinary(16),
        PrimitiveType::Fixed(width) => {
            DataType::FixedSizeBinary(i32::try_from(*width).map_err(|_| {
                purpose.invalid_source("Iceberg fixed width exceeds its exact carrier")
            })?)
        }
        PrimitiveType::Binary => DataType::Binary,
    })
}

enum LayoutFailure {
    Caller(Failure),
    Source,
}
impl From<novarocks_scalar_types::ExecutionValueTypeError> for LayoutFailure {
    fn from(_: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
        Self::Source
    }
}
impl LayoutFailure {
    fn into_failure(self) -> Failure {
        match self {
            Self::Caller(cause) => cause,
            Self::Source => invalid("Iceberg normalized execution layout is invalid"),
        }
    }
}

#[cfg(test)]
mod tests;
