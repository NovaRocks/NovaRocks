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

use super::*;
use crate::iceberg::spec::{NullOrder, SortDirection, Transform};

pub(super) fn properties(
    metadata: &TableMetadata,
) -> Result<Vec<(String, String)>, ConnectorError> {
    let properties = metadata.properties();
    let format = properties
        .get("write.format.default")
        .map_or("parquet", String::as_str);
    let mut rows = vec![
        ("format".to_string(), format!("iceberg/{format}")),
        ("provider".into(), "iceberg".into()),
        (
            "current-snapshot-id".into(),
            metadata
                .current_snapshot_id()
                .map_or_else(|| "none".into(), |id| id.to_string()),
        ),
        ("location".into(), metadata.location().to_owned()),
        (
            "format-version".into(),
            (metadata.format_version() as u8).to_string(),
        ),
    ];
    let fields = &metadata.default_sort_order().fields;
    if !fields.is_empty()
        && fields
            .iter()
            .all(|field| field.transform == Transform::Identity)
    {
        let mut keys = Vec::with_capacity(fields.len());
        for field in fields {
            let name = metadata
                .current_schema()
                .name_by_field_id(field.source_id)
                .ok_or_else(|| corrupt("Missing Iceberg sort column"))?;
            let identifier = if matches!(name.as_bytes().first(), Some(b'a'..=b'z' | b'_'))
                && name
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            {
                name.to_owned()
            } else {
                format!("\"{}\"", name.replace('"', "\"\""))
            };
            let direction = match field.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            };
            let nulls = match field.null_order {
                NullOrder::First => "FIRST",
                NullOrder::Last => "LAST",
            };
            keys.push(format!("{identifier} {direction} NULLS {nulls}"));
        }
        rows.push(("sort-order".into(), keys.join(", ")));
    }
    let reserved = rows.len();
    for (key, value) in properties {
        if !rows[..reserved].iter().any(|(name, _)| name == key) {
            rows.push((key.clone(), value.clone()));
        }
    }
    Ok(rows)
}
pub(super) fn properties_columns(
    schema: &SchemaRef,
    rows: &[(String, String)],
) -> Result<Vec<ArrayRef>, ConnectorError> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let values = match field.name().as_str() {
                "key" => StringViewArray::from_iter_values(rows.iter().map(|row| row.0.as_str())),
                "value" => StringViewArray::from_iter_values(rows.iter().map(|row| row.1.as_str())),
                name => {
                    return Err(internal(format!(
                        "Unexpected Iceberg property column {name}"
                    )));
                }
            };
            Ok(Arc::new(values) as ArrayRef)
        })
        .collect()
}
struct SnapshotFacts {
    schema: Option<i32>,
    sequence: i64,
}
pub(super) struct LogEntry {
    micros: i64,
    pub(super) file: String,
    id: Option<i64>,
    facts: Option<SnapshotFacts>,
}
pub(super) fn log_entries(
    metadata: &TableMetadata,
    location: &str,
) -> Result<Vec<LogEntry>, ConnectorError> {
    let history = metadata.history();
    metadata
        .metadata_log()
        .iter()
        .map(|entry| (entry.timestamp_ms, entry.metadata_file.as_str()))
        .chain(std::iter::once((metadata.last_updated_ms(), location)))
        .map(|(ms, file)| {
            // Match the log of current snapshots, including rollbacks, not the
            // creation times of snapshots still reachable through other refs.
            let id = history
                .partition_point(|change| change.timestamp_ms <= ms)
                .checked_sub(1)
                .map(|index| history[index].snapshot_id);
            let facts = id
                .and_then(|id| metadata.snapshot_by_id(id))
                .map(|snapshot| SnapshotFacts {
                    schema: snapshot.schema_id(),
                    sequence: snapshot.sequence_number(),
                });
            Ok(LogEntry {
                micros: ms
                    .checked_mul(1000)
                    .ok_or_else(|| corrupt("Iceberg metadata timestamp out of range"))?,
                file: file.to_owned(),
                id,
                facts,
            })
        })
        .collect()
}
pub(super) fn log_columns(
    schema: &SchemaRef,
    rows: &[LogEntry],
) -> Result<Vec<ArrayRef>, ConnectorError> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let array: ArrayRef = match field.name().as_str() {
                "timestamp" => Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.micros))
                        .with_timezone(UTC_TIME_ZONE),
                ),
                "file" => Arc::new(StringViewArray::from_iter_values(
                    rows.iter().map(|row| row.file.as_str()),
                )),
                "latest_snapshot_id" => {
                    Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.id)))
                }
                "latest_schema_id" => Arc::new(Int32Array::from_iter(
                    rows.iter()
                        .map(|row| row.facts.as_ref().and_then(|facts| facts.schema)),
                )),
                "latest_sequence_number" => Arc::new(Int64Array::from_iter(
                    rows.iter()
                        .map(|row| row.facts.as_ref().map(|facts| facts.sequence)),
                )),
                name => {
                    return Err(internal(format!(
                        "Unexpected Iceberg metadata log column {name}"
                    )));
                }
            };
            Ok(array)
        })
        .collect()
}
