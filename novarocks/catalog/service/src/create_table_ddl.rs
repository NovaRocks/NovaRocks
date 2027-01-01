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

//! Render catalog definition facts through the Trino syntax tree.

use novarocks_catalog_types::schema::ColumnDefault;
use novarocks_connector_api::connector::ConnectorTableMetadata;
use novarocks_connector_types::{ConnectorTableDefinitionType, DdlPropertyValue};
use novarocks_sql::semantic::DefaultLiteral;
use novarocks_sql_parser::{
    SYNTHETIC,
    ast::{
        AstBox, DateTimeDataType, DateTimeType, Expr, GenericLiteral, LiteralKind,
        RowDataTypeField, StatementProperty, StatementSaveMode, TrinoColumnDefinition,
        TrinoCreateTable, TrinoTableElement, TypeKind, TypeName,
    },
    build,
    printer::print_create_table_definition,
};

/// Generate `CREATE TABLE` from one exact table observation.
pub fn build_iceberg_create_table_ddl(
    catalog: &str,
    namespace: &str,
    table: &str,
    loaded: &ConnectorTableMetadata,
    properties: Vec<(String, DdlPropertyValue)>,
) -> Result<String, String> {
    if loaded.definition_facts.is_empty() {
        return Err(
            "SHOW CREATE TABLE is unsupported because the connector returned no table definition facts"
                .to_string(),
        );
    }

    let name = build::object_name(
        [catalog, namespace, table]
            .into_iter()
            .map(build::ident_from_catalog)
            .collect(),
    )
    .map_err(|error| error.to_string())?;
    let elements = loaded
        .definition_facts
        .columns()
        .iter()
        .map(|column| {
            let ordinal = column.field_ordinal() as usize;
            let field = loaded.schema().field(ordinal);
            let name = build::object_name(vec![build::ident_from_catalog(field.name().as_str())])
                .map_err(|error| error.to_string())?;
            Ok(TrinoTableElement::Column(AstBox::new(
                TrinoColumnDefinition {
                    name,
                    data_type: definition_type_to_trino(column.data_type()),
                    default_value: crate::connector::connector_write_default_at(
                        &loaded.planning_facts,
                        ordinal,
                    )
                    .map(|value| declared_default(&value))
                    .transpose()?
                    .flatten(),
                    nullable: column.nullable(),
                    properties: Default::default(),
                    comment: column.comment().map(str::to_owned),
                    span: SYNTHETIC,
                },
            )))
        })
        .collect::<Result<_, String>>()?;
    let ddl = TrinoCreateTable {
        name,
        elements,
        save_mode: StatementSaveMode::Fail,
        properties: definition_properties(properties)?.into(),
        comment: loaded
            .definition_facts
            .table_comment()
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        span: SYNTHETIC,
    };
    print_create_table_definition(&ddl).map_err(|error| error.to_string())
}

/// The literal that declares a stored default again. SQL has none for the
/// collection defaults other engines write, so those columns show no default.
fn declared_default(default: &ColumnDefault) -> Result<Option<Expr>, String> {
    let typed = |type_name: &str, value: String| {
        build::literal(LiteralKind::Generic(GenericLiteral {
            type_name: type_name.to_owned(),
            value,
        }))
    };
    Ok(Some(match default {
        ColumnDefault::Array(_) | ColumnDefault::Map(_) | ColumnDefault::Struct(_) => {
            return Ok(None);
        }
        ColumnDefault::Null => build::null(),
        ColumnDefault::Boolean(value) => build::boolean(*value),
        ColumnDefault::Int32(value) => build::integer(i64::from(*value)),
        ColumnDefault::Int64(value) => build::integer(*value),
        ColumnDefault::Float32 { bits } => typed("REAL", format!("{:?}", f32::from_bits(*bits))),
        ColumnDefault::Float64 { bits } => typed("DOUBLE", format!("{:?}", f64::from_bits(*bits))),
        ColumnDefault::Decimal {
            unscaled, scale, ..
        } => build::literal(LiteralKind::Decimal(
            novarocks_functions::decimal_text::format_decimal_with_scale(*unscaled, *scale),
        )),
        ColumnDefault::String(value) => build::string(value.clone()),
        ColumnDefault::Uuid(bytes) => typed("UUID", uuid::Uuid::from_bytes(*bytes).to_string()),
        ColumnDefault::Binary(bytes) | ColumnDefault::Fixed { bytes, .. } => {
            build::binary_literal(bytes.clone())
        }
        ColumnDefault::Date { days_since_epoch } => typed(
            "DATE",
            arrow::temporal_conversions::date32_to_datetime(*days_since_epoch)
                .ok_or("Date default is out of range")?
                .date()
                .to_string(),
        ),
        ColumnDefault::TimeMicros { .. }
        | ColumnDefault::TimestampMicros { .. }
        | ColumnDefault::TimestamptzMicros { .. }
        | ColumnDefault::TimestampNanos { .. }
        | ColumnDefault::TimestamptzNanos { .. } => {
            use novarocks_functions::temporal_value::{TemporalTextFormat, format};
            let DefaultLiteral::Temporal { data_type, value } =
                crate::command::like_default(default)?
            else {
                return Err("Temporal default has no temporal value".into());
            };
            let mut text = String::new();
            format(&mut text, data_type, value, TemporalTextFormat::Cast)
                .map_err(|error| error.to_string())?;
            let type_name = if matches!(default, ColumnDefault::TimeMicros { .. }) {
                "TIME"
            } else {
                "TIMESTAMP"
            };
            typed(type_name, text)
        }
    }))
}

pub fn definition_properties(
    properties: Vec<(String, DdlPropertyValue)>,
) -> Result<Vec<StatementProperty>, String> {
    properties
        .into_iter()
        .map(|(name, value)| {
            let value = match value {
                DdlPropertyValue::Null => build::null(),
                DdlPropertyValue::Boolean(value) => build::boolean(value),
                DdlPropertyValue::Integer(value) => build::integer(i64::from(value)),
                DdlPropertyValue::Bigint(value) => build::integer(value),
                DdlPropertyValue::Varchar(value) => build::string(value),
                DdlPropertyValue::ArrayVarchar(values) => build::array(
                    values
                        .into_iter()
                        .map(|value| value.map_or_else(build::null, build::string))
                        .collect(),
                ),
                _ => return Err(format!("Unsupported displayed DDL property '{name}'")),
            };
            Ok(StatementProperty {
                name: build::ident_from_catalog(name),
                value: Some(value),
                span: SYNTHETIC,
            })
        })
        .collect()
}

fn definition_type_to_trino(ty: &ConnectorTableDefinitionType) -> TypeName {
    use ConnectorTableDefinitionType as Type;

    let name = match ty {
        Type::Boolean => "boolean",
        Type::Int => "integer",
        Type::BigInt => "bigint",
        Type::Float => "real",
        Type::Double => "double",
        Type::Date => "date",
        Type::String => "varchar",
        Type::Uuid => "uuid",
        Type::Binary { .. } => "varbinary",
        Type::Variant => "variant",
        Type::Decimal { precision, scale } => {
            return build::type_name(
                build::ident("decimal", false),
                vec![
                    build::numeric_parameter(i64::from(*precision)),
                    build::numeric_parameter(i64::from(*scale)),
                ],
            );
        }
        Type::Time => return datetime(DateTimeType::Time, 6, false),
        Type::Timestamp {
            precision,
            with_time_zone,
        } => {
            return datetime(DateTimeType::Timestamp, *precision, *with_time_zone);
        }
        Type::Array(element) => {
            return build::type_name(
                build::ident("array", false),
                vec![build::type_parameter(definition_type_to_trino(element))],
            );
        }
        Type::Map(key, value) => {
            return build::type_name(
                build::ident("map", false),
                vec![
                    build::type_parameter(definition_type_to_trino(key)),
                    build::type_parameter(definition_type_to_trino(value)),
                ],
            );
        }
        Type::Struct(fields) => {
            return build::row_type(
                fields
                    .iter()
                    .map(|field| RowDataTypeField {
                        name: Some(build::ident_from_catalog(field.name())),
                        data_type: definition_type_to_trino(field.data_type()),
                        span: SYNTHETIC,
                    })
                    .collect(),
            );
        }
    };
    build::simple_type(name)
}

fn datetime(kind: DateTimeType, precision: u32, with_time_zone: bool) -> TypeName {
    TypeName {
        kind: TypeKind::DateTime(DateTimeDataType {
            kind,
            with_time_zone,
            precision: Some(AstBox::new(build::numeric_parameter(i64::from(precision)))),
        }),
        span: SYNTHETIC,
    }
}
