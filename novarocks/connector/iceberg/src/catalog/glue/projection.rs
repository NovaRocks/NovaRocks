// SPDX-License-Identifier: Apache-2.0

//! GlueIcebergUtil's optional listing cache. The catalog pointer is the
//! authority for all business reads, regardless of cache validity.
use super::read::{invalid, metadata_location};
use crate::catalog::CatalogListedColumn;
use crate::iceberg::spec::{
    ListType, MapType, NestedField, PrimitiveType as P, StructType, TableMetadata, Type,
    VariantType,
};
use crate::scalar_integer_domain::ScalarIntegerDomain;
use crate::schema_mapping::{nominal_declaration, typed_value};
use aws_sdk_glue::types::{Column, StorageDescriptor, Table, TableInput};
use novarocks_connector_api::connector::{
    DiscoveredColumn, DiscoveryColumnProjection, read_stack::ConnectorReadSchemaCreation,
};
use novarocks_connector_types::{ConnectorError, PureConnectorCompileError};
use novarocks_sql_parser::ast::{DataTypeParameter, DateTimeType, TypeKind, TypeName};
use std::{collections::HashMap, sync::Arc};

const VALID_FOR: &str = "trino_table_metadata_info_valid_for";
const PREVENT_COMMENT: &str = "trino_table_comment_cache_prevented";
const TYPE_ID: &str = "trino_type_id";
const NOT_NULL: &str = "trino_not_null";

pub(super) fn cached_columns(table: &Table, enabled: bool) -> Option<Vec<CatalogListedColumn>> {
    if !enabled || metadata_location(table)? != table.parameters()?.get(VALID_FOR)? {
        return None;
    }
    let columns = table.storage_descriptor()?.columns();
    if !columns
        .iter()
        .any(|column| column.parameters().is_some_and(|p| p.contains_key(TYPE_ID)))
    {
        return None;
    }
    columns
        .iter()
        .map(|column| {
            let parameter = |key: &str| column.parameters()?.get(key).map(String::as_str);
            Some(CatalogListedColumn {
                name: column.name().to_owned(),
                type_id: parameter(TYPE_ID).or(column.r#type())?.to_owned(),
                not_null: parameter(NOT_NULL).is_some_and(|v| v.eq_ignore_ascii_case("true")),
                comment: column.comment().map(str::to_owned),
            })
        })
        .collect()
}

pub(crate) fn table_input(
    name: &str,
    owner: Option<&str>,
    metadata: &TableMetadata,
    pointer: &str,
    mut parameters: HashMap<String, String>,
    cache_metadata: bool,
) -> Result<TableInput, ConnectorError> {
    parameters.insert("table_type".into(), "ICEBERG".into());
    parameters.insert("metadata_location".into(), pointer.to_owned());
    parameters.remove(VALID_FOR);
    let mut storage = StorageDescriptor::builder().location(metadata.location());
    if cache_metadata {
        let columns = metadata.current_schema().as_struct().fields();
        let domains = nominal_declaration::from_metadata(metadata)?;
        let projected = columns
            .iter()
            .enumerate()
            .map(|(i, field)| column(field, i == 0, domains.get(&field.id).copied()))
            .collect::<Option<Vec<_>>>();
        storage = storage.set_columns(projected);
        parameters.remove("comment");
        parameters.remove(PREVENT_COMMENT);
        if let Some(comment) = metadata.properties().get("comment") {
            if comment.encode_utf16().count() <= 512000 {
                parameters.insert("comment".into(), comment.clone());
            } else {
                parameters.insert(PREVENT_COMMENT.into(), "true".into());
            }
        }
        parameters.insert(VALID_FOR.into(), pointer.to_owned());
    }
    TableInput::builder()
        .name(name)
        .set_owner(owner.map(str::to_owned))
        .table_type("EXTERNAL_TABLE")
        .storage_descriptor(storage.build())
        .set_parameters(Some(parameters))
        .build()
        .map_err(|_| invalid("Cannot project Iceberg metadata into Glue"))
}

fn column(
    field: &NestedField,
    first: bool,
    integer: Option<ScalarIntegerDomain>,
) -> Option<Column> {
    // Trino checks Java String.length (UTF-16 units) against the Glue limits.
    let comment = field.doc.as_deref().unwrap_or_default();
    let (glue, mut trino) = spellings(&field.field_type);
    if let Some(domain) = integer {
        trino = domain.name().to_owned();
    }
    if field.name.encode_utf16().count() > 255
        || comment.encode_utf16().count() > 255
        || comment
            .chars()
            .any(|c| (c < ' ' && c != '\t') || matches!(c, '\u{fffe}' | '\u{ffff}'))
        || glue.encode_utf16().count() > 131072
        || trino.encode_utf16().count() > 512000
    {
        return None;
    }
    let mut column = Column::builder()
        .name(&field.name)
        .set_comment(field.doc.clone());
    if field.required {
        column = column.parameters(NOT_NULL, "true");
    }
    if first || glue != trino {
        column = column.parameters(TYPE_ID, trino);
    }
    column.r#type(glue).build().ok()
}

fn spellings(ty: &Type) -> (String, String) {
    let pair = match ty {
        Type::Primitive(p) => match p {
            P::Boolean => ("boolean", "boolean"),
            P::Int => ("int", "integer"),
            P::Long => ("bigint", "bigint"),
            P::Float => ("float", "real"),
            P::Double => ("double", "double"),
            P::Date => ("date", "date"),
            P::Time => ("string", "time(6)"),
            P::String => ("string", "varchar"),
            P::Uuid => ("string", "uuid"),
            P::Timestamp => ("timestamp", "timestamp(6)"),
            P::TimestampNs => ("timestamp", "timestamp(9)"),
            P::Timestamptz => ("timestamp", "timestamp(6) with time zone"),
            P::TimestamptzNs => ("timestamp", "timestamp(9) with time zone"),
            P::Binary | P::Fixed(_) => ("binary", "varbinary"),
            P::Decimal { precision, scale } => {
                let ty = format!("decimal({precision},{scale})");
                return (ty.clone(), ty);
            }
        },
        Type::Variant(_) => ("variant", "variant"),
        Type::List(list) => {
            let (g, t) = spellings(&list.element_field.field_type);
            return (format!("array<{g}>"), format!("array({t})"));
        }
        Type::Map(map) => {
            let (kg, kt) = spellings(&map.key_field.field_type);
            let (vg, vt) = spellings(&map.value_field.field_type);
            return (format!("map<{kg},{vg}>"), format!("map({kt},{vt})"));
        }
        Type::Struct(row) => {
            let (glue, trino): (Vec<_>, Vec<_>) = row
                .fields()
                .iter()
                .map(|field| {
                    let (g, t) = spellings(&field.field_type);
                    (
                        format!("{}:{g}", field.name),
                        format!("\"{}\" {t}", field.name.replace('"', "\"\"")),
                    )
                })
                .unzip();
            return (
                format!("struct<{}>", glue.join(",")),
                format!("row({})", trino.join(",")),
            );
        }
    };
    (pair.0.to_owned(), pair.1.to_owned())
}

// Type IDs are persisted Trino SQL, not Glue type strings. Use the same SQL
// grammar and storage type author as an Iceberg schema observation. Field IDs
// here are local ordinals only and never become read or write capabilities.
fn storage_type(ty: &TypeName) -> Option<Type> {
    use DataTypeParameter::{Numeric, Type as Arg};
    let primitive = match &ty.kind {
        TypeKind::Generic(t) => match (
            t.name.value.to_ascii_lowercase().as_str(),
            t.arguments.as_slice(),
        ) {
            ("boolean", []) => P::Boolean,
            ("integer" | "int", []) => P::Int,
            ("bigint", []) => P::Long,
            ("real", []) => P::Float,
            ("double", []) => P::Double,
            ("date", []) => P::Date,
            ("varchar", []) => P::String,
            ("varbinary", []) => P::Binary,
            ("uuid", []) => P::Uuid,
            ("variant", []) => return Some(Type::Variant(VariantType)),
            ("decimal", [Numeric(p), Numeric(s)]) => {
                let precision = u32::try_from(p.parsed_value).ok()?;
                let scale = u32::try_from(s.parsed_value).ok()?;
                if scale > precision || precision == 0 {
                    return None;
                }
                return Type::decimal(precision, scale).ok();
            }
            ("array", [Arg(t)]) => {
                return Some(Type::List(ListType::new(Arc::new(
                    NestedField::list_element(1, storage_type(&t.data_type)?, false),
                ))));
            }
            ("map", [Arg(k), Arg(v)]) => {
                return Some(Type::Map(MapType::optional(
                    1,
                    storage_type(&k.data_type)?,
                    2,
                    storage_type(&v.data_type)?,
                )));
            }
            _ => return None,
        },
        TypeKind::DateTime(t) => {
            let Numeric(precision) = t.precision.as_deref()? else {
                return None;
            };
            match (t.kind, precision.parsed_value, t.with_time_zone) {
                (DateTimeType::Time, 6, false) => P::Time,
                (DateTimeType::Timestamp, 6, false) => P::Timestamp,
                (DateTimeType::Timestamp, 9, false) => P::TimestampNs,
                (DateTimeType::Timestamp, 6, true) => P::Timestamptz,
                (DateTimeType::Timestamp, 9, true) => P::TimestamptzNs,
                _ => return None,
            }
        }
        TypeKind::Row(row) => {
            let fields = row
                .fields
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    Some(Arc::new(NestedField::optional(
                        i32::try_from(i + 1).ok()?,
                        &field.name.as_ref()?.value,
                        storage_type(&field.data_type)?,
                    )))
                })
                .collect::<Option<Vec<_>>>()?;
            return Some(Type::Struct(StructType::new(fields)));
        }
        _ => return None,
    };
    Some(Type::Primitive(primitive))
}

pub(crate) fn discover_columns(
    columns: &[CatalogListedColumn],
    projection: DiscoveryColumnProjection,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<Vec<DiscoveredColumn>, PureConnectorCompileError<ConnectorError>> {
    let mut result = creation.reserve(columns.len())?;
    for column in columns {
        creation.work(column.type_id.len())?;
        let integer = ScalarIntegerDomain::parse(&column.type_id).ok();
        let ty = if integer.is_some() {
            Type::Primitive(P::Int)
        } else {
            novarocks_sql_parser::parser::parse_type(&column.type_id)
                .ok()
                .and_then(|ty| storage_type(&ty))
                .ok_or_else(|| {
                    crate::table_definition::column_definition_error(invalid(
                        "Invalid Trino type in Glue column projection",
                    ))
                })?
        };
        let field = NestedField::new(1, &column.name, ty, column.not_null);
        let data_type = typed_value::from_storage_field(
            &field,
            integer,
            typed_value::StoragePurpose::Discovery,
            creation,
        )?
        .binding;
        let comment = if projection.comment {
            column
                .comment
                .as_deref()
                .map(|c| DiscoveredColumn::copy_text(c, creation))
                .transpose()?
        } else {
            None
        };
        result.push(DiscoveredColumn {
            extra_info: None,
            name: DiscoveredColumn::copy_text(&column.name, creation)?,
            data_type: projection.data_type.then_some(data_type),
            nullable: !column.not_null,
            comment,
            default_expression: None,
        })
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
