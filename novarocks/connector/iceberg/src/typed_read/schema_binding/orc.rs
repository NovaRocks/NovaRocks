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

//! Interpret Iceberg attributes on the original ORC type tree. The SDK's
//! Arrow schema does not retain these attributes or identify Variant children.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_connector_types::ConnectorError;
use novarocks_fs::{OrcFileFacts, OrcType};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::{
    FileFieldIdCoverage, IcebergColumnHandle, IcebergMetadataColumn, NameMapping, PrimitiveType,
    Type, corrupt, field_id_for_arrow_field, parse_type, unsupported,
};
use crate::schema_mapping::apply_name_mapping_with;

// Type.Kind numbers on the ORC wire. Keep unknown kinds distinct from BOOLEAN.
const BOOLEAN: i32 = 0;
const BYTE: i32 = 1;
const SHORT: i32 = 2;
const INT: i32 = 3;
const LONG: i32 = 4;
const FLOAT: i32 = 5;
const DOUBLE: i32 = 6;
const STRING: i32 = 7;
const BINARY: i32 = 8;
const TIMESTAMP: i32 = 9;
const LIST: i32 = 10;
const MAP: i32 = 11;
const STRUCT: i32 = 12;
const DATE: i32 = 15;
const VARCHAR: i32 = 16;
const CHAR: i32 = 17;
const TIMESTAMP_INSTANT: i32 = 18;

/// Apply the same declaration rules before a partition-only shortcut and
/// before opening a file. Never bind a missing nested path as a root default.
pub(in crate::typed_read) fn admit_orc_columns(
    columns: &[IcebergColumnHandle],
) -> Result<(), ConnectorError> {
    for column in columns {
        let id = column.base_field_id();
        if let Some(metadata) = IcebergMetadataColumn::from_field_id(id) {
            if !metadata.is_externally_visible() {
                return Err(unsupported(
                    "internal Iceberg metadata requested in an ORC scan",
                ));
            }
            continue;
        }
        let base = parse_type(column.base_type_json(), "base_type_json")?;
        // The handle constructor already resolved the field-ID path against
        // the base and matched the projected type. The decoder reads the root.
        if !supported_type(&base) {
            return Err(unsupported(format!(
                "unsupported Iceberg ORC column {id} of type {} at path {:?}",
                column.base_type_json(),
                column.field_id_path()
            )));
        }
    }
    Ok(())
}

fn supported_type(ty: &Type) -> bool {
    match ty {
        Type::Struct(fields) => fields
            .fields()
            .iter()
            .all(|f| supported_type(&f.field_type)),
        Type::List(list) => supported_type(&list.element_field.field_type),
        Type::Map(map) => {
            supported_type(&map.key_field.field_type) && supported_type(&map.value_field.field_type)
        }
        Type::Primitive(
            PrimitiveType::Boolean
            | PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::String
            | PrimitiveType::Date
            | PrimitiveType::Time
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs
            | PrimitiveType::Binary
            | PrimitiveType::Fixed(_)
            | PrimitiveType::Uuid
            | PrimitiveType::Decimal { .. },
        ) => true,
        _ => false,
    }
}

pub(in crate::typed_read) fn orc_file_schema(
    facts: &OrcFileFacts,
) -> Result<SchemaRef, ConnectorError> {
    let mut builder = FileSchema {
        types: &facts.types,
        ids: HashSet::new(),
        fields: 0,
    };
    let root = facts
        .types
        .first()
        .ok_or_else(|| corrupt("missing ORC root"))?;
    let fields = builder.members(root, false)?;
    if !builder.ids.is_empty() && builder.ids.len() != builder.fields {
        return Err(corrupt(
            "Iceberg ORC file mixes fields with and without field IDs",
        ));
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

struct FileSchema<'a> {
    types: &'a [OrcType],
    ids: HashSet<i32>,
    fields: usize,
}

impl FileSchema<'_> {
    fn members(&mut self, node: &OrcType, variant: bool) -> Result<Fields, ConnectorError> {
        if node.field_names.len() != node.subtypes.len() {
            return Err(corrupt(
                "ORC struct has a different number of names and children",
            ));
        }
        let fields = node
            .field_names
            .iter()
            .zip(&node.subtypes)
            .map(|(name, &id)| self.field(name, id, variant))
            .collect::<Result<Vec<_>, _>>()?;
        if variant
            && !matches!(fields.as_slice(), [metadata, value]
            if metadata.name() == "metadata" && value.name() == "value" &&
               metadata.data_type() == &DataType::Binary && value.data_type() == &DataType::Binary)
        {
            return Err(corrupt("invalid Iceberg ORC Variant encoding"));
        }
        Ok(fields.into())
    }

    fn field(
        &mut self,
        name: &str,
        id: u32,
        encoding_child: bool,
    ) -> Result<FieldRef, ConnectorError> {
        let node = self
            .types
            .get(id as usize)
            .ok_or_else(|| corrupt(format!("missing ORC type {id}")))?;
        let mut metadata = attributes(node, id)?;
        let required = boolean(&metadata, "iceberg.required")?.unwrap_or(false);
        if !encoding_child {
            self.fields += 1;
            if let Some(raw) = metadata.get("iceberg.id") {
                let field_id = raw.parse::<i32>().ok().filter(|n| *n > 0).ok_or_else(|| {
                    corrupt(format!("invalid iceberg.id {raw:?} on ORC type {id}"))
                })?;
                if !self.ids.insert(field_id) {
                    return Err(corrupt(format!(
                        "duplicate Iceberg ORC field ID {field_id}"
                    )));
                }
                metadata.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), field_id.to_string());
            }
        }
        let data_type = match node.kind {
            BOOLEAN => DataType::Boolean,
            BYTE => DataType::Int8,
            SHORT => DataType::Int16,
            INT => DataType::Int32,
            LONG => DataType::Int64,
            FLOAT => DataType::Float32,
            DOUBLE => DataType::Float64,
            STRING | VARCHAR | CHAR => DataType::Utf8,
            DATE => DataType::Date32,
            TIMESTAMP | TIMESTAMP_INSTANT => {
                metadata.insert("orc.kind".to_owned(), node.kind.to_string());
                DataType::Decimal128(38, 9)
            }
            BINARY => DataType::Binary,
            STRUCT => DataType::Struct(self.members(
                node,
                is_variant(
                    metadata.get("iceberg.struct-type"),
                    metadata.get("iceberg.variant-type"),
                ),
            )?),
            LIST => {
                let [element] = node.subtypes.as_slice() else {
                    return Err(corrupt("invalid ORC list child count"));
                };
                DataType::List(self.field("element", *element, false)?)
            }
            MAP => {
                let [key, value] = node.subtypes.as_slice() else {
                    return Err(corrupt("invalid ORC map child count"));
                };
                let entries = vec![
                    self.field("key", *key, false)?,
                    self.field("value", *value, false)?,
                ];
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(entries.into()),
                        false,
                    )),
                    false,
                )
            }
            // Opaque nodes still participate in field identity. There is no
            // value carrier for them, and projection must reject them.
            kind => {
                for &child in &node.subtypes {
                    self.field("", child, false)?;
                }
                metadata.insert("orc.kind".to_owned(), kind.to_string());
                DataType::Null
            }
        };
        Ok(Arc::new(
            Field::new(name, data_type, !required).with_metadata(metadata),
        ))
    }
}

fn boolean(metadata: &HashMap<String, String>, key: &str) -> Result<Option<bool>, ConnectorError> {
    metadata
        .get(key)
        .map(|value| {
            value
                .parse::<bool>()
                .map_err(|_| corrupt(format!("invalid ORC {key} value {value:?}")))
        })
        .transpose()
}

fn is_variant(kind: Option<&String>, flag: Option<&String>) -> bool {
    kind.is_some_and(|s| s == "VARIANT") || flag.is_some_and(|s| s == "true")
}

fn attributes(node: &OrcType, id: u32) -> Result<HashMap<String, String>, ConnectorError> {
    let mut metadata = HashMap::new();
    for (key, value) in &node.attributes {
        let Some(key) = key.as_deref() else { continue };
        let valid = match key {
            "iceberg.id" | "iceberg.required" => true,
            "iceberg.long-type" => node.kind == LONG,
            "iceberg.binary-type" | "iceberg.length" => node.kind == BINARY,
            "iceberg.timestamp-unit" => matches!(node.kind, TIMESTAMP | TIMESTAMP_INSTANT),
            "iceberg.struct-type" | "iceberg.variant-type" => node.kind == STRUCT,
            _ => continue,
        };
        if !valid {
            return Err(corrupt(format!("ORC type {id} cannot carry {key}")));
        }
        let value = value
            .as_ref()
            .ok_or_else(|| corrupt(format!("missing ORC {key} value")))?;
        if metadata.insert(key.to_owned(), value.clone()).is_some() {
            return Err(corrupt(format!("duplicate {key} on ORC type {id}")));
        }
    }
    if let Some(flag) = boolean(&metadata, "iceberg.variant-type")?
        && let Some(kind) = metadata.get("iceberg.struct-type")
        && flag != (kind == "VARIANT")
    {
        return Err(corrupt(format!(
            "conflicting Variant markers on ORC type {id}"
        )));
    }
    Ok(metadata)
}

pub(super) fn resolve(
    schema: &SchemaRef,
    mapping: Option<&NameMapping>,
) -> Result<(FileFieldIdCoverage, SchemaRef), ConnectorError> {
    // The original type walk has already rejected mixed and duplicate IDs.
    let Some(first) = schema.fields().first() else {
        return Ok((FileFieldIdCoverage::Complete, Arc::clone(schema)));
    };
    if field_id_for_arrow_field(first).map_err(corrupt)?.is_some() {
        return Ok((FileFieldIdCoverage::Complete, Arc::clone(schema)));
    }
    let mapped = match mapping {
        Some(mapping) => apply_name_mapping_with(
            schema,
            mapping,
            |_, _| {},
            |field| {
                is_variant(
                    field.metadata().get("iceberg.struct-type"),
                    field.metadata().get("iceberg.variant-type"),
                )
            },
            |alias, name| alias == name,
        )
        .map_err(|e| corrupt(format!("Iceberg ORC name mapping: {e}")))?,
        None => Arc::clone(schema),
    };
    Ok((FileFieldIdCoverage::None, mapped))
}

fn admit_field(field: &Field) -> Result<(), ConnectorError> {
    match field.data_type() {
        DataType::Struct(children)
            if !children.is_empty()
                && !is_variant(
                    field.metadata().get("iceberg.struct-type"),
                    field.metadata().get("iceberg.variant-type"),
                ) =>
        {
            children.iter().try_for_each(|child| admit_field(child))
        }
        DataType::List(child) | DataType::Map(child, _) => admit_field(child),
        // DECIMAL, UNION and unknown kinds have no physical carrier.
        DataType::Null | DataType::Struct(_) => Err(unsupported(format!(
            "unsupported physical Iceberg ORC column {}",
            field.name()
        ))),
        _ => Ok(()),
    }
}

pub(super) fn admit_projection(schema: &SchemaRef) -> Result<(), ConnectorError> {
    for field in schema.fields() {
        admit_field(field)?;
        if field_id_for_arrow_field(field)
            .map_err(corrupt)?
            .and_then(IcebergMetadataColumn::from_field_id)
            .and_then(IcebergMetadataColumn::row_lineage_column)
            .is_some()
            && (field.data_type() != &DataType::Int64
                || field
                    .metadata()
                    .get("iceberg.long-type")
                    .is_some_and(|ty| ty != "LONG"))
        {
            return Err(corrupt(format!(
                "Iceberg ORC stored row lineage column {} is not LONG",
                field.name()
            )));
        }
    }
    Ok(())
}

/// Restore the projected file identities stripped by the ORC decoder. The
/// columns retain their physical storage; the common binder adapts them once.
pub(super) fn annotate_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch, ConnectorError> {
    // Only root IDs are needed for lineage. Child slots were bound against
    // the footer, while the decoder uses its own names and nullability.
    let fields = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, values)| {
            if field.data_type().is_nested() {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(values.data_type().clone()),
                )
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Fields>();
    RecordBatch::try_new_with_options(
        Arc::new(ArrowSchema::new(fields)),
        batch.columns().to_vec(),
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| corrupt(format!("Iceberg ORC reader projection: {e}")))
}
