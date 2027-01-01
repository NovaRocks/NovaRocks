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

//! SQL layout declarations and their Iceberg metadata representation.
use std::collections::{BTreeSet, HashSet};

use super::invalid;
use crate::iceberg::spec::{
    NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder, TableMetadata,
    Transform, Type,
};
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorDataType, ConnectorError, ConnectorErrorKind,
    DdlPropertyValue,
};

pub(crate) const CODEC: &str = "write.parquet.compression-codec";
pub(crate) const BLOOM: &str = "write.parquet.bloom-filter-enabled.column.";
pub(crate) const OBJECT_LAYOUT: &str = "write.object-storage.enabled";

pub(crate) fn codec(text: &str) -> Result<&'static str, ConnectorError> {
    match text.to_ascii_uppercase().as_str() {
        "ZSTD" => Ok("zstd"),
        "NONE" => Ok("uncompressed"),
        "GZIP" => Ok("gzip"),
        "SNAPPY" => Ok("snappy"),
        "LZ4" => Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Compression codec LZ4 not supported for Parquet",
        )),
        _ => Err(invalid(format!(
            "Invalid Iceberg compression codec: {text}"
        ))),
    }
}

/// Codec names that a table may store. `none` is the spelling that Trino keeps
/// for a raw property, so tables from other writers can contain it.
pub(crate) fn file_compression(name: &str) -> Option<parquet::basic::Compression> {
    use parquet::basic::Compression;
    Some(match name.to_ascii_lowercase().as_str() {
        "snappy" => Compression::SNAPPY,
        "none" | "uncompressed" => Compression::UNCOMPRESSED,
        "gzip" => Compression::GZIP(Default::default()),
        "zstd" => Compression::ZSTD(Default::default()),
        _ => return None,
    })
}

pub(crate) fn string_list(
    value: &DdlPropertyValue,
    name: &str,
) -> Result<Vec<String>, ConnectorError> {
    let DdlPropertyValue::ArrayVarchar(items) = value else {
        return Err(invalid(format!("{name} requires an array(varchar)")));
    };
    items
        .iter()
        .map(|item| {
            item.clone()
                .ok_or_else(|| invalid(format!("{name} cannot contain NULL")))
        })
        .collect()
}

pub(crate) fn bloom_names(value: &DdlPropertyValue) -> Result<BTreeSet<String>, ConnectorError> {
    Ok(string_list(value, "parquet_bloom_filter_columns")?
        .into_iter()
        .map(|s| s.to_lowercase())
        .collect())
}

fn bloom_type(data_type: &Type) -> bool {
    use PrimitiveType as P;
    matches!(
        data_type,
        Type::Primitive(P::Int | P::Long | P::Float | P::Double | P::Uuid | P::Binary | P::String)
    )
}

/// Top-level columns that the stored settings select. A raw key can name a
/// column that is absent or has no Bloom filter, which writers skip.
pub(crate) fn stored_bloom_columns(
    metadata: &TableMetadata,
) -> Result<Vec<String>, ConnectorError> {
    let domains = crate::schema_mapping::nominal_declaration::from_metadata(metadata)?;
    let mut columns = metadata
        .properties()
        .iter()
        .filter(|(_, value)| value.eq_ignore_ascii_case("true"))
        .filter_map(|(key, _)| key.strip_prefix(BLOOM))
        .filter(|name| {
            metadata
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .any(|field| {
                    field.name == *name
                        && bloom_type(&field.field_type)
                        && !domains.contains_key(&field.id)
                })
        })
        .map(str::to_owned)
        .collect::<Vec<_>>();
    columns.sort_unstable();
    Ok(columns)
}

pub(crate) fn validate_bloom(
    names: &BTreeSet<String>,
    schema: &Schema,
    columns: Option<&[ConnectorColumnDefinition]>,
    metadata: Option<&TableMetadata>,
) -> Result<(), ConnectorError> {
    use ConnectorDataType as C;
    if names.is_empty() {
        return Ok(());
    }
    let domains = metadata
        .map(crate::schema_mapping::nominal_declaration::from_metadata)
        .transpose()?;
    for name in names {
        let (pos, field) = schema
            .as_struct()
            .fields()
            .iter()
            .enumerate()
            .find(|(_, f)| f.name == *name)
            .ok_or_else(|| {
                invalid(format!(
                    "Parquet Bloom filter column {name} not present in schema"
                ))
            })?;
        let supported = match columns {
            Some(columns) => matches!(
                &columns[pos].data_type,
                C::Int | C::BigInt | C::Float | C::Double | C::Uuid | C::Binary | C::String
            ),
            None => {
                bloom_type(&field.field_type)
                    && !domains.as_ref().is_some_and(|d| d.contains_key(&field.id))
            }
        };
        if !supported {
            return Err(invalid(format!(
                "Parquet Bloom filter column {name} has unsupported type"
            )));
        }
    }
    Ok(())
}

// The identifier is one token, including a quoted dotted ROW path. Doubled
// quotes stay inside that token. Only unquoted identifiers fold to lower case.
fn sort_term(text: &str) -> Option<(String, SortDirection, NullOrder)> {
    let text = text.trim();
    let (name, suffix) = if let Some(rest) = text.strip_prefix('"') {
        let mut rest = rest;
        let mut name = String::new();
        loop {
            let (part, tail) = rest.split_once('"')?;
            name.push_str(part);
            if let Some(next) = tail.strip_prefix('"') {
                name.push('"');
                rest = next;
            } else {
                break (name, tail);
            }
        }
    } else {
        let stop = text.find(char::is_whitespace).unwrap_or(text.len());
        let name = &text[..stop];
        if !bare(name) {
            return None;
        }
        (name.to_ascii_lowercase(), &text[stop..])
    };
    if !suffix.is_empty() && !suffix.starts_with(char::is_whitespace) {
        return None;
    }
    let suffix = suffix.to_ascii_uppercase();
    let mut tokens = suffix.split_ascii_whitespace().peekable();
    let desc = match tokens.peek() {
        Some(&"DESC") => {
            tokens.next();
            true
        }
        Some(&"ASC") => {
            tokens.next();
            false
        }
        _ => false,
    };
    let nulls = match tokens.next() {
        Some("NULLS") => match tokens.next()? {
            "FIRST" => NullOrder::First,
            "LAST" => NullOrder::Last,
            _ => return None,
        },
        Some(_) => return None,
        None if desc => NullOrder::Last,
        None => NullOrder::First,
    };
    if tokens.next().is_some() {
        return None;
    }
    Some((
        name,
        if desc {
            SortDirection::Descending
        } else {
            SortDirection::Ascending
        },
        nulls,
    ))
}
fn bare(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Only struct fields can be addressed once per input row.
pub(crate) fn row_path(schema: &Schema, id: i32) -> Option<Vec<usize>> {
    fn visit(row: &crate::iceberg::spec::StructType, id: i32, path: &mut Vec<usize>) -> bool {
        for (index, field) in row.fields().iter().enumerate() {
            path.push(index);
            if field.id == id {
                return matches!(&*field.field_type, Type::Primitive(_));
            }
            if let Type::Struct(child) = field.field_type.as_ref()
                && visit(child, id, path)
            {
                return true;
            }
            path.pop();
        }
        false
    }
    let mut path = Vec::new();
    visit(schema.as_struct(), id, &mut path).then_some(path)
}

pub(crate) fn bind_sort(
    schema: &Schema,
    items: &[String],
    control: &dyn ConnectorOperationControl,
) -> Result<SortOrder, ConnectorError> {
    let mut builder = SortOrder::builder();
    let mut seen = HashSet::new();
    for text in items {
        control.check_active()?;
        let (name, direction, null_order) = sort_term(text)
            .ok_or_else(|| invalid(format!("Unable to parse sort field: [{text}]")))?;
        let field = schema
            .field_by_name(&name)
            .ok_or_else(|| invalid(format!("Cannot find source column: {name}")))?;
        if row_path(schema, field.id).is_none() {
            return Err(invalid(format!("Column not found: {name}")));
        }
        if !seen.insert(field.id) {
            return Err(invalid(format!("Duplicate sort field: {name}")));
        }
        builder.with_sort_field(SortField {
            source_id: field.id,
            transform: Transform::Identity,
            direction,
            null_order,
        });
    }
    builder
        .build(schema)
        .map_err(|err| invalid(format!("Invalid sorted_by definition: {err}")))
}

pub(super) fn display_sort(
    metadata: &TableMetadata,
) -> Result<Option<DdlPropertyValue>, ConnectorError> {
    let order = metadata.default_sort_order();
    if order.fields.is_empty()
        || order
            .fields
            .iter()
            .any(|f| f.transform != Transform::Identity)
    {
        return Ok(None);
    }
    let fields = order
        .fields
        .iter()
        .map(|f| {
            let name = metadata
                .current_schema()
                .name_by_field_id(f.source_id)
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::CorruptData,
                        "Missing Iceberg sort source",
                    )
                })?;
            let name = if bare(name) && !name.bytes().any(|b| b.is_ascii_uppercase()) {
                name.to_owned()
            } else {
                format!("\"{}\"", name.replace('"', "\"\""))
            };
            let dir = match f.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            };
            let nulls = match f.null_order {
                NullOrder::First => "FIRST",
                NullOrder::Last => "LAST",
            };
            Ok(Some(format!("{name} {dir} NULLS {nulls}")))
        })
        .collect::<Result<_, ConnectorError>>()?;
    Ok(Some(DdlPropertyValue::ArrayVarchar(fields)))
}
