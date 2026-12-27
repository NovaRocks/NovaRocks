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

//! Resolution-time manifest walk that materialises `$files` / `$manifests` /
//! `$entries` metadata-table rows as a JSON payload. Runs on the server thread
//! (async); the sync pipeline scan op cannot perform manifest I/O.
//!
//! The JSON row field names emitted here MUST match the analyzer column names
//! for these metadata tables so that the downstream scan-op builders can read
//! them back by name.

use std::collections::HashMap;

use crate::iceberg::io::FileIO;
use crate::iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, Literal, ManifestContentType, ManifestStatus,
    PrimitiveLiteral, TableMetadata,
};
use crate::iceberg::table::Table;
use serde_json::{Value, json};

/// Metadata table flavors for which the connector materializes manifest rows.
///
/// The planner-facing metadata enum remains in Core because it also describes
/// SQL-only table variants. This narrower connector contract carries only the
/// manifest walk formats that need external Iceberg I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataTableType {
    Files,
    Manifests,
    LogicalIcebergMetadata,
}

fn literal_to_partition_json(literal: &Literal) -> Value {
    match literal {
        Literal::Primitive(PrimitiveLiteral::Boolean(v)) => json!(v),
        Literal::Primitive(PrimitiveLiteral::Int(v)) => json!(v),
        Literal::Primitive(PrimitiveLiteral::Long(v)) => json!(v),
        Literal::Primitive(PrimitiveLiteral::Float(v)) => json!(v.0),
        Literal::Primitive(PrimitiveLiteral::Double(v)) => json!(v.0),
        Literal::Primitive(PrimitiveLiteral::String(v)) => json!(v),
        Literal::Primitive(PrimitiveLiteral::Binary(v)) => json!(v),
        Literal::Primitive(PrimitiveLiteral::Int128(v)) => json!(v.to_string()),
        Literal::Primitive(PrimitiveLiteral::UInt128(v)) => json!(v.to_string()),
        Literal::Primitive(PrimitiveLiteral::AboveMax) => Value::Null,
        Literal::Primitive(PrimitiveLiteral::BelowMin) => Value::Null,
        other => json!(format!("{other:?}")),
    }
}

fn partition_value(metadata: &TableMetadata, df: &DataFile, spec_id: i32) -> Result<Value, String> {
    let spec = metadata
        .partition_spec_by_id(spec_id)
        .ok_or_else(|| format!("data file references unknown partition spec id {spec_id}"))?;
    let values = df.partition().fields();
    let mut out = serde_json::Map::new();
    for (idx, field) in spec.fields().iter().enumerate() {
        let value = values
            .get(idx)
            .and_then(|value| value.as_ref())
            .map(literal_to_partition_json)
            .unwrap_or(Value::Null);
        out.insert(field.name.clone(), value);
    }
    Ok(Value::Object(out))
}

fn content_code(df: &DataFile) -> i32 {
    match df.content_type() {
        DataContentType::Data => 0,
        DataContentType::PositionDeletes => 1,
        DataContentType::EqualityDeletes => 2,
    }
}

fn file_format_str(fmt: DataFileFormat) -> &'static str {
    match fmt {
        DataFileFormat::Parquet => "PARQUET",
        DataFileFormat::Orc => "ORC",
        DataFileFormat::Avro => "AVRO",
        DataFileFormat::Puffin => "PUFFIN",
    }
}

fn int_map(m: &HashMap<i32, u64>) -> Value {
    let mut pairs: Vec<(i32, u64)> = m.iter().map(|(k, v)| (*k, *v)).collect();
    pairs.sort_by_key(|(k, _)| *k);
    json!(pairs.iter().map(|(k, v)| json!([k, v])).collect::<Vec<_>>())
}

fn bytes_map(m: &HashMap<i32, Vec<u8>>) -> Value {
    let mut pairs: Vec<(i32, Vec<u8>)> = m.iter().map(|(k, v)| (*k, v.clone())).collect();
    pairs.sort_by_key(|(k, _)| *k);
    json!(pairs.iter().map(|(k, v)| json!([k, v])).collect::<Vec<_>>())
}

// `spec_id` is sourced from the enclosing `ManifestFile.partition_spec_id`:
// the iceberg-rust `DataFile::partition_spec_id` is crate-private with no
// public accessor, and every data file in a manifest shares the manifest's
// partition spec.
fn file_row(
    metadata: &TableMetadata,
    df: &DataFile,
    spec_id: i32,
    entry_cols: Option<Value>,
) -> Result<Value, String> {
    let mut lower = HashMap::new();
    for (k, datum) in df.lower_bounds() {
        if let Ok(b) = datum.to_bytes() {
            lower.insert(*k, b.to_vec());
        }
    }
    let mut upper = HashMap::new();
    for (k, datum) in df.upper_bounds() {
        if let Ok(b) = datum.to_bytes() {
            upper.insert(*k, b.to_vec());
        }
    }
    let base = json!({
        "content": content_code(df),
        "file_path": df.file_path(),
        "file_format": file_format_str(df.file_format()),
        "spec_id": spec_id,
        "record_count": df.record_count(),
        "file_size_in_bytes": df.file_size_in_bytes(),
        "column_sizes": int_map(df.column_sizes()),
        "value_counts": int_map(df.value_counts()),
        "null_value_counts": int_map(df.null_value_counts()),
        "nan_value_counts": int_map(df.nan_value_counts()),
        "lower_bounds": bytes_map(&lower),
        "upper_bounds": bytes_map(&upper),
        "split_offsets": df.split_offsets(),
        "equality_ids": df.equality_ids(),
        "sort_order_id": df.sort_order_id(),
        "key_metadata": df.key_metadata().map(|b| b.to_vec()),
        "first_row_id": df.first_row_id(),
        "partition": partition_value(metadata, df, spec_id)?,
    });
    match entry_cols {
        None => Ok(base),
        Some(Value::Object(mut entry)) => {
            if let Value::Object(b) = base {
                entry.extend(b);
            }
            Ok(Value::Object(entry))
        }
        Some(_) => Err("entry columns must be a JSON object".to_string()),
    }
}

pub async fn read_metadata_table_rows(
    table: &Table,
    file_io: &FileIO,
    ty: MetadataTableType,
) -> Result<String, String> {
    read_metadata_table_rows_with_control(table, file_io, ty, None).await
}

pub(crate) async fn read_metadata_table_rows_with_control(
    table: &Table,
    file_io: &FileIO,
    ty: MetadataTableType,
    control: Option<&dyn novarocks_connector_api::connector::ConnectorOperationControl>,
) -> Result<String, String> {
    let check_active = || -> Result<(), String> {
        if let Some(control) = control {
            control.check_active().map_err(|error| error.to_string())?;
        }
        Ok(())
    };
    check_active()?;
    let metadata = table.metadata();
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(json!({ "version": 1, "rows": [] }).to_string());
    };
    let manifest_list = crate::manifest::load_manifest_list(snapshot, file_io, metadata)
        .await
        .map_err(|e| format!("load manifest list: {e}"))?;
    check_active()?;
    let mut rows: Vec<Value> = Vec::new();
    for mf in manifest_list.entries() {
        check_active()?;
        if ty == MetadataTableType::Manifests {
            let partition_summaries = mf
                .partitions
                .iter()
                .flatten()
                .map(|p| {
                    json!({
                        "contains_null": p.contains_null,
                        "contains_nan": p.contains_nan,
                        "lower_bound": p.lower_bound.as_ref().map(|b| format!("{b:?}")),
                        "upper_bound": p.upper_bound.as_ref().map(|b| format!("{b:?}")),
                    })
                })
                .collect::<Vec<_>>();
            rows.push(json!({
                "content": match mf.content {
                    ManifestContentType::Data => 0,
                    ManifestContentType::Deletes => 1,
                },
                "path": mf.manifest_path,
                "length": mf.manifest_length,
                "partition_spec_id": mf.partition_spec_id,
                "added_snapshot_id": mf.added_snapshot_id,
                "added_data_files_count": mf.added_files_count,
                "existing_data_files_count": mf.existing_files_count,
                "deleted_data_files_count": mf.deleted_files_count,
                "added_rows_count": mf.added_rows_count,
                "existing_rows_count": mf.existing_rows_count,
                "deleted_rows_count": mf.deleted_rows_count,
                "partition_summaries": partition_summaries,
            }));
            continue;
        }
        let manifest = crate::manifest::load_manifest(mf, file_io)
            .await
            .map_err(|e| {
                crate::manifest::with_variant_statistics_hint(
                    format!("load manifest {}: {e}", mf.manifest_path),
                    metadata,
                )
            })?;
        check_active()?;
        for entry in manifest.entries() {
            check_active()?;
            let df = entry.data_file();
            match ty {
                MetadataTableType::Files => {
                    if entry.status() == ManifestStatus::Deleted {
                        continue;
                    }
                    rows.push(file_row(metadata, df, mf.partition_spec_id, None)?);
                }
                MetadataTableType::LogicalIcebergMetadata => {
                    let status = match entry.status() {
                        ManifestStatus::Existing => 0,
                        ManifestStatus::Added => 1,
                        ManifestStatus::Deleted => 2,
                    };
                    // `first_row_id` is omitted here on purpose: the `base`
                    // object produced by `file_row` already carries it as a
                    // file property. Emitting it again would duplicate the key.
                    let entry_cols = json!({
                        "status": status,
                        "snapshot_id": entry.snapshot_id(),
                        "sequence_number": entry.sequence_number(),
                        "file_sequence_number": entry.file_sequence_number,
                    });
                    rows.push(file_row(
                        metadata,
                        df,
                        mf.partition_spec_id,
                        Some(entry_cols),
                    )?);
                }
                MetadataTableType::Manifests => unreachable!("manifests handled above"),
            }
        }
    }
    check_active()?;
    Ok(json!({ "version": 1, "rows": rows }).to_string())
}
