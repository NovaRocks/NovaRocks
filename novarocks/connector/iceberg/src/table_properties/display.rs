// SPDX-License-Identifier: Apache-2.0

use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, DdlPropertyType, DdlPropertyValue,
};

use crate::iceberg::spec::{
    DataFileFormat, NullOrder, SortDirection, TableMetadata, TableProperties, Transform,
};

use super::projection::raw_key;

/// Project declared properties from the current, already selected metadata.
pub(crate) fn table_definition_properties(
    metadata: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<Vec<(String, DdlPropertyValue)>, ConnectorError> {
    use DdlPropertyValue as Value;

    let declarations = super::table_property_declarations()
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error.to_string()))?;
    let raw = metadata.properties();
    let mut visible = Vec::new();
    for declaration in declarations
        .iter()
        .filter(|declaration| !declaration.hidden())
    {
        context.check_active()?;
        let name = declaration.name();
        let value = match name {
            "format" => {
                let format = raw
                    .get(TableProperties::PROPERTY_DEFAULT_FILE_FORMAT)
                    .map_or(
                        TableProperties::PROPERTY_DEFAULT_FILE_FORMAT_DEFAULT,
                        String::as_str,
                    )
                    .parse::<DataFileFormat>()
                    .map_err(|_| corrupt_property(name))?;
                if format == DataFileFormat::Puffin {
                    return Err(corrupt_property(name));
                }
                Some(Value::Varchar(format.to_string().to_ascii_uppercase()))
            }
            "format_version" => Some(Value::Integer(metadata.format_version() as i32)),
            "location" => (!metadata.location().is_empty())
                .then(|| Value::Varchar(metadata.location().to_owned())),
            "partitioning" => partitioning(metadata, context)?,
            "sorted_by" => super::layout::display_sort(metadata)?,
            "object_store_layout_enabled" => raw
                .get(super::layout::OBJECT_LAYOUT)
                .filter(|v| v.eq_ignore_ascii_case("true"))
                .map(|_| Value::Boolean(true)),
            "compression_codec" => {
                raw.get(super::layout::CODEC)
                    .filter(|v| !v.is_empty())
                    .map(|v| {
                        Value::Varchar(if v.eq_ignore_ascii_case("uncompressed") {
                            "NONE".into()
                        } else {
                            v.to_ascii_uppercase()
                        })
                    })
            }
            "parquet_bloom_filter_columns" => {
                let mut names = raw
                    .iter()
                    .filter(|(_, v)| v.eq_ignore_ascii_case("true"))
                    .filter_map(|(k, _)| k.strip_prefix(super::layout::BLOOM))
                    .map(|n| Some(n.to_string()))
                    .collect::<Vec<_>>();
                names.sort();
                (!names.is_empty()).then_some(Value::ArrayVarchar(names))
            }
            _ => raw_key(name)
                .and_then(|key| raw.get(key))
                .map(|raw| raw_value(name, declaration.value_type(), raw))
                .transpose()?,
        };
        if let Some(value) = value {
            visible.push((name.to_owned(), value));
        }
    }
    visible.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    context.check_active()?;
    Ok(visible)
}

fn raw_value(
    name: &str,
    declared: DdlPropertyType,
    raw: &str,
) -> Result<DdlPropertyValue, ConnectorError> {
    use DdlPropertyValue as Value;

    match declared {
        // Writers accept any text here and read all but `true` as disabled.
        DdlPropertyType::Boolean if name == "delete_after_commit_enabled" => {
            Ok(Value::Boolean(raw.eq_ignore_ascii_case("true")))
        }
        DdlPropertyType::Boolean => raw
            .to_ascii_lowercase()
            .parse()
            .map(Value::Boolean)
            .map_err(|_| corrupt_property(name)),
        DdlPropertyType::Integer => raw
            .parse::<i32>()
            .ok()
            .filter(|value| *value >= 0 || name == "max_previous_versions")
            .map(Value::Integer)
            .ok_or_else(|| corrupt_property(name)),
        DdlPropertyType::Varchar
            if matches!(
                name,
                "parquet_writer_row_group_size" | "target_max_file_size"
            ) =>
        {
            let bytes = raw.parse::<u64>().map_err(|_| corrupt_property(name))?;
            Ok(Value::Varchar(format!("{bytes}B")))
        }
        DdlPropertyType::Varchar => Ok(Value::Varchar(raw.to_owned())),
        _ => Err(corrupt_property(name)),
    }
}

pub(crate) fn partitioning(
    metadata: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<Option<DdlPropertyValue>, ConnectorError> {
    let spec = metadata.default_partition_spec();
    if spec.is_unpartitioned() {
        return Ok(None);
    }
    let schema = metadata.current_schema();
    let mut fields = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        context.check_active()?;
        let column = schema
            .name_by_field_id(field.source_id)
            .ok_or_else(|| corrupt_property("partitioning"))?;
        let mut bytes = column.bytes();
        let unquoted = bytes
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first == b'_')
            && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
        let column = if unquoted {
            column.to_owned()
        } else {
            format!("\"{}\"", column.replace('"', "\"\""))
        };
        let declaration = match field.transform {
            Transform::Identity => column,
            Transform::Bucket(width) => format!("bucket({column}, {width})"),
            Transform::Truncate(width) => format!("truncate({column}, {width})"),
            Transform::Year
            | Transform::Month
            | Transform::Day
            | Transform::Hour
            | Transform::Void => {
                format!("{}({column})", field.transform)
            }
            Transform::Unknown => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Iceberg partition transform cannot be displayed",
                ));
            }
        };
        fields.push(Some(declaration));
    }
    Ok(Some(DdlPropertyValue::ArrayVarchar(fields)))
}

pub(crate) fn mv_storage_definition_properties(
    metadata: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<Vec<(String, DdlPropertyValue)>, ConnectorError> {
    let mut properties = table_definition_properties(metadata, context)?;
    properties.retain(|(name, _)| {
        !matches!(
            name.as_str(),
            "sorted_by"
                | "compression_codec"
                | "object_store_layout_enabled"
                | "parquet_bloom_filter_columns"
        )
    });
    let order = metadata.default_sort_order();
    if order.fields.is_empty() {
        return Ok(properties);
    }
    let schema = metadata.current_schema();
    let mut seen = std::collections::HashSet::new();
    let mut fields = Vec::with_capacity(order.fields.len());
    for field in &order.fields {
        context.check_active()?;
        let name = schema
            .name_by_field_id(field.source_id)
            .ok_or_else(|| corrupt_property("sorted_by"))?;
        if field.transform != Transform::Identity
            || field.direction != SortDirection::Ascending
            || field.null_order != NullOrder::Last
            || !schema
                .as_struct()
                .fields()
                .iter()
                .any(|column| column.id == field.source_id)
            || !seen.insert(field.source_id)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!(
                    "Iceberg MV property 'sorted_by' cannot express source '{name}' with transform {}, direction {:?}, and null order {:?}",
                    field.transform, field.direction, field.null_order,
                ),
            ));
        }
        fields.push(Some(name.to_owned()));
    }
    properties.push(("sorted_by".into(), DdlPropertyValue::ArrayVarchar(fields)));
    Ok(properties)
}

fn corrupt_property(name: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        format!("Iceberg metadata contains an invalid definition property '{name}'"),
    )
}
