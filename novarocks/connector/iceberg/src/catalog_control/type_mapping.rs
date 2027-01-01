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

use std::sync::Arc;

use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorDataType, ConnectorDefaultValue, InvalidColumnDefault,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, connector_reason};
use novarocks_scalar_types::{TemporalType, ValueKind, ValueTypeRef};

use crate::iceberg::spec::{
    FormatVersion, ListType, Literal, MapType, NestedField, PrimitiveLiteral, PrimitiveType,
    StructType, Type,
};

pub(crate) fn schema_fields(
    columns: &[ConnectorColumnDefinition],
    format_version: FormatVersion,
) -> Result<Vec<Arc<NestedField>>, ConnectorError> {
    schema_fields_with_output_declarations(columns, format_version, None)
}

pub(super) fn schema_fields_with_output_declarations(
    columns: &[ConnectorColumnDefinition],
    format_version: FormatVersion,
    output_declarations: Option<&[ValueTypeRef]>,
) -> Result<Vec<Arc<NestedField>>, ConnectorError> {
    schema_fields_for_output(columns, format_version, output_declarations, false)
}

pub(super) fn aggregate_state_schema_fields(
    columns: &[ConnectorColumnDefinition],
    output_declarations: &[ValueTypeRef],
) -> Result<Vec<Arc<NestedField>>, ConnectorError> {
    schema_fields_for_output(columns, FormatVersion::V3, Some(output_declarations), true)
}

pub(crate) fn aggregate_state_component_field(
    id: i32,
    column: &ConnectorColumnDefinition,
    declaration: &ValueTypeRef,
    next_id: &mut i32,
) -> Result<NestedField, ConnectorError> {
    if column.nullable != declaration.nullable() || column.default.is_some() {
        return Err(invalid(
            "Iceberg state component requires exact nullability and no default",
        ));
    }
    column_field_with_output(
        id,
        column,
        FormatVersion::V3,
        next_id,
        Some(declaration),
        true,
    )
}

fn schema_fields_for_output(
    columns: &[ConnectorColumnDefinition],
    format_version: FormatVersion,
    output_declarations: Option<&[ValueTypeRef]>,
    preserve_fixed_binary: bool,
) -> Result<Vec<Arc<NestedField>>, ConnectorError> {
    if output_declarations.is_some_and(|outputs| outputs.len() != columns.len()) {
        return Err(invalid(
            "MV output declarations differ from the staged columns",
        ));
    }
    let mut next_id = i32::try_from(columns.len())
        .map_err(|_| invalid("too many Iceberg columns"))?
        .checked_add(1)
        .ok_or_else(|| invalid("too many Iceberg columns"))?;
    columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let id = i32::try_from(index + 1).map_err(|_| invalid("too many Iceberg columns"))?;
            let declaration = output_declarations.map(|outputs| &outputs[index]);
            if declaration.is_some_and(|value| value.nullable() != column.nullable) {
                return Err(invalid(
                    "MV output nullability differs from the staged column",
                ));
            }
            column_field_with_output(
                id,
                column,
                format_version,
                &mut next_id,
                declaration,
                preserve_fixed_binary,
            )
            .map(Arc::new)
        })
        .collect()
}

pub(crate) fn column_field(
    id: i32,
    column: &ConnectorColumnDefinition,
    format_version: FormatVersion,
    next_id: &mut i32,
) -> Result<NestedField, ConnectorError> {
    column_field_with_output(id, column, format_version, next_id, None, false)
}

pub(super) fn column_field_with_output(
    id: i32,
    column: &ConnectorColumnDefinition,
    format_version: FormatVersion,
    next_id: &mut i32,
    declaration: Option<&ValueTypeRef>,
    preserve_fixed_binary: bool,
) -> Result<NestedField, ConnectorError> {
    let field_type = iceberg_type_with_output(
        &column.data_type,
        format_version,
        next_id,
        declaration,
        preserve_fixed_binary,
    )?;
    let mut field = NestedField::new(
        id,
        column.name.as_ref(),
        field_type.clone(),
        !column.nullable,
    );
    if let Some(comment) = &column.comment {
        field = field.with_doc(comment.as_ref());
    }
    if let Some(default) = &column.default {
        let literal = if let ConnectorDefaultValue::Temporal { data_type, value } = default {
            let ConnectorDataType::Temporal(requested) = column.data_type else {
                return Err(invalid("temporal default requires a temporal column"));
            };
            Some(crate::default_value::temporal_default_literal(
                *data_type,
                *value,
                requested,
                &field_type,
            )?)
        } else {
            default_literal(default, &field_type)?
        };
        if let Some(literal) = literal {
            field = field
                .with_initial_default(literal.clone())
                .with_write_default(literal);
        }
    }
    Ok(field)
}

pub(crate) fn iceberg_type(
    data_type: &ConnectorDataType,
    format_version: FormatVersion,
    next_id: &mut i32,
) -> Result<Type, ConnectorError> {
    iceberg_type_with_output(data_type, format_version, next_id, None, false)
}

fn iceberg_type_with_output(
    data_type: &ConnectorDataType,
    format_version: FormatVersion,
    next_id: &mut i32,
    declaration: Option<&ValueTypeRef>,
    preserve_fixed_binary: bool,
) -> Result<Type, ConnectorError> {
    let wrong_shape = || invalid("MV output shape differs from the staged column");
    if declaration.is_some_and(|value| {
        value.child_count() != 0
            && !matches!(
                data_type,
                ConnectorDataType::Array(_)
                    | ConnectorDataType::Map(_, _)
                    | ConnectorDataType::Struct(_)
            )
    }) {
        return Err(wrong_shape());
    }
    let primitive = |value| Ok(Type::Primitive(value));
    match data_type {
        ConnectorDataType::Boolean => primitive(PrimitiveType::Boolean),
        ConnectorDataType::TinyInt | ConnectorDataType::SmallInt | ConnectorDataType::Int => {
            primitive(PrimitiveType::Int)
        }
        ConnectorDataType::BigInt => primitive(PrimitiveType::Long),
        ConnectorDataType::Float => primitive(PrimitiveType::Float),
        ConnectorDataType::Double => primitive(PrimitiveType::Double),
        ConnectorDataType::Decimal { precision, scale } => {
            if *scale < 0
                || u8::try_from(*scale)
                    .ok()
                    .is_some_and(|scale| scale > *precision)
            {
                return Err(invalid(format!("invalid DECIMAL({precision},{scale})")));
            }
            Type::decimal(
                u32::from(*precision),
                u32::try_from(*scale).unwrap_or_default(),
            )
            .map_err(|error| {
                invalid(format!(
                    "invalid Iceberg DECIMAL({precision},{scale}): {error}"
                ))
            })
        }
        ConnectorDataType::String | ConnectorDataType::BoundedCharacter(_) => {
            primitive(PrimitiveType::String)
        }
        ConnectorDataType::Json => Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg tables do not support JSON columns",
        )
        .with_public_failure_detail()),
        ConnectorDataType::Uuid => primitive(PrimitiveType::Uuid),
        ConnectorDataType::Binary => {
            if preserve_fixed_binary
                && let Some(ValueKind::Scalar(arrow::datatypes::DataType::FixedSizeBinary(width))) =
                    declaration.map(ValueTypeRef::kind)
            {
                let width = u64::try_from(*width)
                    .ok()
                    .filter(|width| *width > 0)
                    .ok_or_else(|| invalid("aggregate state Fixed has no positive width"))?;
                return primitive(PrimitiveType::Fixed(width));
            }
            primitive(PrimitiveType::Binary)
        }
        ConnectorDataType::Date => primitive(PrimitiveType::Date),
        ConnectorDataType::DateTime => primitive(PrimitiveType::Timestamp),
        ConnectorDataType::DateTimeNs => primitive(PrimitiveType::TimestampNs),
        ConnectorDataType::Time => primitive(PrimitiveType::Time),
        ConnectorDataType::Temporal(declaration) => {
            let nanos =
                format_version == FormatVersion::V3 && !declaration.precision().fits_microseconds();
            primitive(match declaration {
                TemporalType::Time(_) => PrimitiveType::Time,
                TemporalType::Timestamp(_) if nanos => PrimitiveType::TimestampNs,
                TemporalType::Timestamp(_) => PrimitiveType::Timestamp,
                TemporalType::TimestampWithTimeZone(_) if nanos => PrimitiveType::TimestamptzNs,
                TemporalType::TimestampWithTimeZone(_) => PrimitiveType::Timestamptz,
                TemporalType::TimeWithTimeZone(_) | TemporalType::Interval(_) => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "Iceberg tables do not support TIME WITH TIME ZONE or INTERVAL columns",
                    ));
                }
            })
        }
        ConnectorDataType::Variant if format_version != FormatVersion::V3 => {
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg VARIANT requires format-version 3",
            )
            .with_public_failure_detail())
        }
        ConnectorDataType::Variant => Ok(Type::Variant(crate::iceberg::spec::VariantType)),
        ConnectorDataType::Array(element) => {
            let item = match declaration.map(ValueTypeRef::kind) {
                None => None,
                Some(ValueKind::List(item) | ValueKind::FixedSizeList { item, .. }) => Some(item),
                Some(_) => return Err(wrong_shape()),
            };
            let element_id = allocate_id(next_id)?;
            let element_type = iceberg_type_with_output(
                element,
                format_version,
                next_id,
                item,
                preserve_fixed_binary,
            )?;
            Ok(Type::List(ListType::new(Arc::new(
                NestedField::list_element(
                    element_id,
                    element_type,
                    item.is_some_and(|item| !item.nullable()),
                ),
            ))))
        }
        ConnectorDataType::Map(key, value) => {
            let (key_declaration, value_declaration) = match declaration.map(ValueTypeRef::kind) {
                None => (None, None),
                Some(ValueKind::Map { key, value }) if !key.nullable() => (Some(key), Some(value)),
                Some(_) => return Err(wrong_shape()),
            };
            let key_id = allocate_id(next_id)?;
            let key_type = iceberg_type_with_output(
                key,
                format_version,
                next_id,
                key_declaration,
                preserve_fixed_binary,
            )?;
            let value_id = allocate_id(next_id)?;
            let value_type = iceberg_type_with_output(
                value,
                format_version,
                next_id,
                value_declaration,
                preserve_fixed_binary,
            )?;
            Ok(Type::Map(MapType::new(
                Arc::new(NestedField::map_key_element(key_id, key_type)),
                Arc::new(NestedField::map_value_element(
                    value_id,
                    value_type,
                    value_declaration.is_some_and(|value| !value.nullable()),
                )),
            )))
        }
        ConnectorDataType::Struct(fields) => {
            let output_fields = match declaration.map(ValueTypeRef::kind) {
                None => None,
                Some(ValueKind::Struct(children))
                    if children.len() == fields.len()
                        && children
                            .iter()
                            .zip(fields)
                            .all(|(child, field)| child.name() == field.name.as_ref()) =>
                {
                    Some(children)
                }
                Some(_) => return Err(wrong_shape()),
            };
            // Design: ADR-0265 (docs/adr/ADR-0265-row-declarations-and-canonical-map-keys.md)
            for (index, field) in fields.iter().enumerate() {
                if field.name.is_empty() {
                    return Err(anonymous_row_field());
                }
                if fields[..index]
                    .iter()
                    .any(|previous| equal_row_field_names(&previous.name, &field.name))
                {
                    return Err(duplicate_row_field_name());
                }
            }
            // New-table publication normalizes IDs with the pinned SDK: assign
            // all sibling IDs before descending into any sibling's children.
            let ids = fields
                .iter()
                .map(|_| allocate_id(next_id))
                .collect::<Result<Vec<_>, _>>()?;
            let fields = fields
                .iter()
                .zip(ids)
                .enumerate()
                .map(|(ordinal, (field, id))| {
                    let output = output_fields.map(|children| children[ordinal].value_type());
                    let field_type = iceberg_type_with_output(
                        &field.data_type,
                        format_version,
                        next_id,
                        output,
                        preserve_fixed_binary,
                    )?;
                    Ok(Arc::new(NestedField::new(
                        id,
                        field.name.as_ref(),
                        field_type,
                        !output.map_or(field.nullable, ValueTypeRef::nullable),
                    )))
                })
                .collect::<Result<Vec<_>, ConnectorError>>()?;
            Ok(Type::Struct(StructType::new(fields)))
        }
    }
}

pub(super) fn equal_row_field_names(left: &str, right: &str) -> bool {
    left.chars()
        .flat_map(char::to_lowercase)
        .eq(right.chars().flat_map(char::to_lowercase))
}

pub(super) fn anonymous_row_field() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Iceberg schema requires names for all ROW fields",
    )
    .with_public_failure_detail()
}

#[derive(Debug)]
struct DuplicateRowFieldName;

impl std::fmt::Display for DuplicateRowFieldName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Iceberg schema contains duplicate ROW field names")
    }
}

impl std::error::Error for DuplicateRowFieldName {}

impl FailureProjection for DuplicateRowFieldName {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            connector_reason::ICEBERG_DUPLICATE_ROW_FIELD_NAME,
        )
    }
}

pub(super) fn duplicate_row_field_name() -> ConnectorError {
    ConnectorError::from_domain(ConnectorErrorKind::InvalidRequest, DuplicateRowFieldName)
        .with_public_failure_detail()
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

fn allocate_id(next_id: &mut i32) -> Result<i32, ConnectorError> {
    let id = *next_id;
    *next_id = next_id
        .checked_add(1)
        .ok_or_else(|| invalid("Iceberg field ID space exhausted"))?;
    Ok(id)
}

/// CREATE TABLE LIKE carries a copied empty collection as text, because the
/// neutral default vocabulary has no collection variant. Only the empty
/// collection is admitted, matching what the read path can materialize.
fn empty_collection_default(
    text: &str,
    field_type: &Type,
) -> Result<Option<Literal>, ConnectorError> {
    match field_type {
        Type::List(_) if text == "[]" => Ok(Some(Literal::List(Vec::new()))),
        Type::Map(_) if text == "{}" => {
            Ok(Some(Literal::Map(crate::iceberg::spec::Map::default())))
        }
        _ => Err(invalid(format!(
            "only an empty collection default is supported for Iceberg type {field_type}"
        ))),
    }
}

pub(crate) fn default_literal(
    value: &ConnectorDefaultValue,
    field_type: &Type,
) -> Result<Option<Literal>, ConnectorError> {
    if let ConnectorDefaultValue::String(text) = value
        && matches!(field_type, Type::List(_) | Type::Map(_))
    {
        return empty_collection_default(text, field_type);
    }
    // Table metadata stores a default as JSON, which has no such numbers.
    let finite = |finite: bool| {
        if finite {
            Ok(())
        } else {
            Err(InvalidColumnDefault::Argument(format!(
                "DEFAULT of an Iceberg {field_type} column must be a finite number"
            ))
            .into_error())
        }
    };
    let primitive = match (value, field_type) {
        (ConnectorDefaultValue::Null, _) => return Ok(None),
        (ConnectorDefaultValue::Bool(value), Type::Primitive(PrimitiveType::Boolean)) => {
            PrimitiveLiteral::Boolean(*value)
        }
        (ConnectorDefaultValue::Int(value), Type::Primitive(PrimitiveType::Int)) => {
            PrimitiveLiteral::Int(
                i32::try_from(*value).map_err(|_| invalid("INT default is out of range"))?,
            )
        }
        (ConnectorDefaultValue::Int(value), Type::Primitive(PrimitiveType::Long)) => {
            PrimitiveLiteral::Long(*value)
        }
        (ConnectorDefaultValue::Float(value), Type::Primitive(PrimitiveType::Float)) => {
            let value = *value as f32;
            finite(value.is_finite())?;
            PrimitiveLiteral::Float(ordered_float::OrderedFloat(value))
        }
        (ConnectorDefaultValue::Float(value), Type::Primitive(PrimitiveType::Double)) => {
            finite(value.is_finite())?;
            PrimitiveLiteral::Double(ordered_float::OrderedFloat(*value))
        }
        (
            ConnectorDefaultValue::Decimal { unscaled, scale },
            Type::Primitive(PrimitiveType::Decimal {
                scale: expected_scale,
                ..
            }),
        ) if u32::try_from(*scale).ok() == Some(*expected_scale) => {
            PrimitiveLiteral::Int128(*unscaled)
        }
        (ConnectorDefaultValue::String(value), Type::Primitive(PrimitiveType::String)) => {
            PrimitiveLiteral::String(value.to_string())
        }
        (ConnectorDefaultValue::Uuid(bytes), Type::Primitive(PrimitiveType::Uuid)) => {
            PrimitiveLiteral::UInt128(u128::from_be_bytes(*bytes))
        }
        (ConnectorDefaultValue::Binary(value), Type::Primitive(PrimitiveType::Binary)) => {
            PrimitiveLiteral::Binary(value.to_vec())
        }
        (ConnectorDefaultValue::Binary(value), Type::Primitive(PrimitiveType::Fixed(width)))
            if usize::try_from(*width).ok() == Some(value.len()) =>
        {
            PrimitiveLiteral::Binary(value.to_vec())
        }
        (ConnectorDefaultValue::Date(value), Type::Primitive(PrimitiveType::Date)) => {
            PrimitiveLiteral::Int(*value)
        }
        (ConnectorDefaultValue::DateTime(value), Type::Primitive(PrimitiveType::Timestamp))
        | (ConnectorDefaultValue::DateTime(value), Type::Primitive(PrimitiveType::TimestampNs))
        | (ConnectorDefaultValue::DateTime(value), Type::Primitive(PrimitiveType::Time)) => {
            PrimitiveLiteral::Long(*value)
        }
        _ => {
            return Err(invalid(format!(
                "connector default does not match Iceberg type {field_type}"
            )));
        }
    };
    Ok(Some(Literal::Primitive(primitive)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_connector_types::ConnectorStructField;
    use novarocks_scalar_types::TemporalPrecision;

    #[test]
    fn defaults_are_refused_when_storage_cannot_record_them() {
        use novarocks_functions::temporal_value::{parse_time_literal, parse_timestamp_literal};
        let field = |data_type, default| {
            schema_fields(
                &[ConnectorColumnDefinition {
                    comment: None,
                    name: "v".into(),
                    data_type,
                    nullable: true,
                    default: Some(default),
                }],
                FormatVersion::V3,
            )
            .map(|fields| fields[0].clone())
        };
        let refusal = |error: ConnectorError| {
            std::error::Error::source(&error)
                .and_then(|source| {
                    source.downcast_ref::<novarocks_failure_types::SharedFailureCause>()
                })
                .and_then(|cause| cause.downcast_ref::<InvalidColumnDefault>())
                .cloned()
        };
        let time = |text| {
            let parsed = parse_time_literal(text).unwrap();
            field(
                ConnectorDataType::Temporal(TemporalType::Time(TemporalPrecision::MICROSECONDS)),
                ConnectorDefaultValue::Temporal {
                    data_type: parsed.ty,
                    value: parsed.value,
                },
            )
        };
        let timestamp = |text, precision: u8| {
            let parsed = parse_timestamp_literal(text).unwrap();
            let precision = TemporalPrecision::new(precision).unwrap();
            field(
                ConnectorDataType::Temporal(match parsed.ty {
                    TemporalType::TimestampWithTimeZone(_) => {
                        TemporalType::TimestampWithTimeZone(precision)
                    }
                    _ => TemporalType::Timestamp(precision),
                }),
                ConnectorDefaultValue::Temporal {
                    data_type: parsed.ty,
                    value: parsed.value,
                },
            )
        };

        // TIMESTAMP(3) is stored with six digits, so all of them are kept.
        let stored = timestamp("1970-01-01 00:00:00.123456", 3).unwrap();
        assert_eq!(stored.initial_default, Some(Literal::long(123_456)));
        assert_eq!(stored.write_default, stored.initial_default);
        assert_eq!(
            timestamp("1970-01-01 00:00:00.1234560", 6)
                .unwrap()
                .write_default,
            Some(Literal::long(123_456))
        );
        // Truncation keeps a TIME within its day.
        assert_eq!(
            time("23:59:59.9999999").unwrap().write_default,
            Some(Literal::long(86_399_999_999_i64))
        );

        for (text, precision) in [
            ("1970-01-01 00:00:00.1234567", 6),
            ("1970-01-01 00:00:00.1234567 UTC", 6),
            ("1970-01-01 00:00:00.0000000001 UTC", 12),
        ] {
            assert!(matches!(
                refusal(timestamp(text, precision).unwrap_err()),
                Some(InvalidColumnDefault::Value(_))
            ));
        }
        for text in ["1970-01-01 00:00:00.5", "1970-01-01 00:00:00.5 UTC"] {
            assert_eq!(
                timestamp(text, 9).unwrap_err().kind(),
                ConnectorErrorKind::Unsupported
            );
        }
        for (data_type, value) in [
            (ConnectorDataType::Float, 1e39),
            (ConnectorDataType::Float, f64::NAN),
            (ConnectorDataType::Double, f64::INFINITY),
        ] {
            assert!(matches!(
                refusal(field(data_type, ConnectorDefaultValue::Float(value)).unwrap_err()),
                Some(InvalidColumnDefault::Argument(_))
            ));
        }
        assert!(
            field(
                ConnectorDataType::Double,
                ConnectorDefaultValue::Float(1e39)
            )
            .is_ok()
        );
    }

    #[test]
    fn temporal_projection_uses_one_recursive_storage_version() {
        let columns = [ConnectorColumnDefinition {
            comment: None,
            name: "payload".into(),
            data_type: ConnectorDataType::Struct(vec![
                ConnectorStructField {
                    name: "clock".into(),
                    data_type: ConnectorDataType::Temporal(TemporalType::Time(
                        TemporalPrecision::PICOSECONDS,
                    )),
                    nullable: false,
                },
                ConnectorStructField {
                    name: "instant".into(),
                    data_type: ConnectorDataType::Temporal(TemporalType::TimestampWithTimeZone(
                        TemporalPrecision::PICOSECONDS,
                    )),
                    nullable: true,
                },
            ]),
            nullable: true,
            default: None,
        }];
        for (version, expected) in [
            (FormatVersion::V1, PrimitiveType::Timestamptz),
            (FormatVersion::V2, PrimitiveType::Timestamptz),
            (FormatVersion::V3, PrimitiveType::TimestamptzNs),
        ] {
            let fields = schema_fields(&columns, version).unwrap();
            let Type::Struct(payload) = fields[0].field_type.as_ref() else {
                panic!("struct");
            };
            assert_eq!(
                *payload.fields()[0].field_type,
                Type::Primitive(PrimitiveType::Time)
            );
            assert_eq!(*payload.fields()[1].field_type, Type::Primitive(expected));
            assert_eq!(payload.fields()[0].id, 2);
            assert!(payload.fields()[0].required);
            assert!(!payload.fields()[1].required);
        }
        let forbidden = ConnectorDataType::Temporal(TemporalType::TimeWithTimeZone(
            TemporalPrecision::MICROSECONDS,
        ));
        assert_eq!(
            iceberg_type(&forbidden, FormatVersion::V3, &mut 1)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::Unsupported,
        );
    }

    #[test]
    fn nested_row_schema_requires_present_and_unique_sibling_names() {
        let schema = |second: &str| {
            let field = |name: &str| ConnectorStructField {
                name: name.into(),
                data_type: ConnectorDataType::Int,
                nullable: true,
            };
            [ConnectorColumnDefinition {
                comment: None,
                name: "payload".into(),
                data_type: ConnectorDataType::Array(Box::new(ConnectorDataType::Struct(vec![
                    field("Item"),
                    field(second),
                ]))),
                nullable: true,
                default: None,
            }]
        };
        let anonymous = schema_fields(&schema(""), FormatVersion::V3).unwrap_err();
        assert_eq!(anonymous.kind(), ConnectorErrorKind::Unsupported);
        let duplicate = schema_fields(&schema("item"), FormatVersion::V3).unwrap_err();
        assert_eq!(
            duplicate.failure_fact(),
            FailureFact::new(
                FailureClass::Data,
                connector_reason::ICEBERG_DUPLICATE_ROW_FIELD_NAME,
            ),
        );
        assert!(schema_fields(&schema("detail"), FormatVersion::V3).is_ok());
    }

    #[test]
    fn connector_schema_mapping_preserves_nested_nullability_and_unique_ids() {
        let columns = vec![ConnectorColumnDefinition {
            comment: None,
            name: "payload".into(),
            data_type: ConnectorDataType::Struct(vec![ConnectorStructField {
                name: "items".into(),
                data_type: ConnectorDataType::Array(Box::new(ConnectorDataType::Binary)),
                nullable: false,
            }]),
            nullable: true,
            default: None,
        }];
        let fields = schema_fields(&columns, FormatVersion::V2).expect("schema fields");
        assert_eq!(fields[0].id, 1);
        assert!(!fields[0].required);
        let Type::Struct(struct_type) = fields[0].field_type.as_ref() else {
            panic!("expected struct");
        };
        assert!(struct_type.fields()[0].required);
        let Type::List(list_type) = struct_type.fields()[0].field_type.as_ref() else {
            panic!("expected list");
        };
        assert_ne!(struct_type.fields()[0].id, list_type.element_field.id);
        assert_eq!(
            list_type.element_field.field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Binary)
        );
    }

    #[test]
    fn iceberg_type_distinguishes_json_from_explicit_text_storage() {
        let mut next_id = 1;
        assert!(matches!(
            iceberg_type(&ConnectorDataType::String, FormatVersion::V3, &mut next_id).unwrap(),
            Type::Primitive(PrimitiveType::String)
        ));
        for data_type in [
            ConnectorDataType::Json,
            ConnectorDataType::Array(Box::new(ConnectorDataType::Json)),
        ] {
            let error = iceberg_type(&data_type, FormatVersion::V3, &mut next_id).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert_eq!(
                error.message(),
                "Iceberg tables do not support JSON columns"
            );
        }
    }

    #[test]
    fn connector_defaults_are_checked_against_the_authoritative_type() {
        let mismatch = default_literal(
            &ConnectorDefaultValue::Binary(Bytes::from_static(b"abc")),
            &Type::Primitive(PrimitiveType::Fixed(16)),
        )
        .expect_err("fixed default width mismatch");
        assert!(mismatch.message().contains("does not match"), "{mismatch}");

        let decimal = ConnectorDataType::Decimal {
            precision: 10,
            scale: -1,
        };
        assert!(iceberg_type(&decimal, FormatVersion::V2, &mut 1).is_err());
    }
}
