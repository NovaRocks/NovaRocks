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

//! Frozen Trino-aligned schemas for the Iceberg metadata relations.
//!
//! Every column name, ordinal, and type below is a user-visible contract. It
//! mirrors Trino's `FilesTable` / `EntriesTable` / `SnapshotsTable` /
//! `HistoryTable` / `RefsTable` / `ManifestsTable` / `PartitionsView` exactly
//! so a query written against Trino keeps its meaning here. The closed worker
//! set is the same one the wire carries (`IcebergSystemTableType`): FILES,
//! ENTRIES, SNAPSHOTS, HISTORY, REFS, MANIFESTS. `$partitions` is not a worker
//! type; it is a view over the same pinned `$files` snapshot.
//!
//! There is no alias, no `ALL_*` variant, and no unknown variant: an
//! unrecognized `$suffix` is refused by
//! [`SqlMetadataTableKind::parse`](crate::planner::table::SqlMetadataTableKind).

use arrow::datatypes::{DataType, Field, Fields};
use novarocks_catalog_types::schema::SqlType;
use novarocks_scalar_types::{TemporalPrecision, TemporalType};
use std::sync::Arc;

use crate::planner::table::SqlMetadataTableKind;

#[derive(Clone, Debug)]
pub struct MetadataColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    /// Complete SQL declaration when the Arrow carrier alone is ambiguous.
    pub logical_type: Option<SqlType>,
}

impl MetadataColumn {
    fn new(name: &str, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.to_string(),
            data_type,
            nullable,
            logical_type: None,
        }
    }

    fn timestamp_with_time_zone(name: &str) -> Self {
        let declaration = TemporalType::TimestampWithTimeZone(TemporalPrecision::MICROSECONDS);
        Self {
            name: name.to_string(),
            data_type: declaration.carrier(),
            nullable: false,
            logical_type: Some(SqlType::Temporal(declaration)),
        }
    }

    /// Trino `JSON` retains its nominal declaration over JSON value bytes.
    fn json(name: &str) -> Self {
        Self {
            name: name.to_string(),
            data_type: DataType::LargeBinary,
            nullable: true,
            logical_type: Some(SqlType::Json),
        }
    }
}

// ---------------------------------------------------------------------------
// Trino type spellings
// ---------------------------------------------------------------------------

/// Trino `INTEGER`.
fn integer() -> DataType {
    DataType::Int32
}

/// Trino `BIGINT`.
fn bigint() -> DataType {
    DataType::Int64
}

/// Trino `VARCHAR`.
fn varchar() -> DataType {
    DataType::Utf8View
}

/// Trino `VARBINARY`.
fn varbinary() -> DataType {
    DataType::BinaryView
}

/// Trino `BOOLEAN`.
fn boolean() -> DataType {
    DataType::Boolean
}

/// Trino `MAP(key, value)`.
///
/// Field names (`entries` / `key` / `value`) MUST mirror the Iceberg metadata
/// reader's `MapFieldNames`: the scan-op builders produce their `Map` columns
/// through that naming, and `RecordBatch::try_new` compares `Field` names
/// structurally, so any divergence here fails the column-type check at
/// execution time rather than at compile time.
fn map_of(key: DataType, value: DataType) -> DataType {
    let entries = DataType::Struct(
        vec![
            Arc::new(Field::new("key", key, false)),
            Arc::new(Field::new("value", value, true)),
        ]
        .into(),
    );
    DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
}

/// Trino `ARRAY(item)`. `item` is Arrow's default list-child field name.
fn array_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, true)))
}

/// Trino `ROW(...)`.
fn row_of(fields: Vec<Field>) -> DataType {
    DataType::Struct(fields.into_iter().map(Arc::new).collect::<Fields>())
}

fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

// ---------------------------------------------------------------------------
// Schema-derived types
// ---------------------------------------------------------------------------

/// The metadata-relation types that the frozen contract cannot know on its
/// own because they come from the Iceberg table's schema and partition specs.
///
/// Each one is genuinely optional in Trino: a table with no partition field
/// has no `partition` column at all, and a table with no boundable column has
/// no `lower_bounds`/`upper_bounds`. Absent means *the column is omitted*, not
/// "substitute a placeholder type" — a guessed type would be a silent
/// downgrade of a user-visible contract.
#[derive(Clone, Debug, Default)]
pub struct IcebergMetadataDerivedTypes {
    partition: Option<DataType>,
    bounds: Option<DataType>,
}

impl IcebergMetadataDerivedTypes {
    /// The derivation for a table with no partition field, no boundable
    /// column, and no metric column. Every optional column is omitted.
    pub fn none() -> Self {
        Self::try_new(None, None).expect("an empty derivation is always valid")
    }

    /// Build the derivation from the caller's already-resolved Iceberg facts.
    ///
    /// * `partition` — ROW of the unified partition struct across every
    ///   partition spec the table has ever had. Drives `$files.partition`,
    ///   `$entries.data_file.partition`, and `$partitions.partition`.
    /// * `bounds` — ROW whose field *names* are Iceberg field ids and whose
    ///   field types are the target column types. Drives `$files.lower_bounds`
    ///   and `$files.upper_bounds`. `$entries` deliberately does not use it:
    ///   its nested bounds stay `MAP(INTEGER, VARCHAR)`, matching Trino.
    ///
    /// Every supplied type must be a ROW; anything else is a caller bug and is
    /// rejected rather than coerced.
    pub fn try_new(partition: Option<DataType>, bounds: Option<DataType>) -> Result<Self, String> {
        for (label, candidate) in [("partition", &partition), ("bounds", &bounds)] {
            if let Some(data_type) = candidate
                && !matches!(data_type, DataType::Struct(_))
            {
                return Err(format!(
                    "iceberg metadata derived type `{label}` must be a ROW, got {data_type:?}"
                ));
            }
        }
        Ok(Self { partition, bounds })
    }

    pub fn partition(&self) -> Option<&DataType> {
        self.partition.as_ref()
    }

    pub fn bounds(&self) -> Option<&DataType> {
        self.bounds.as_ref()
    }
}

// ---------------------------------------------------------------------------
// Frozen relation schemas
// ---------------------------------------------------------------------------

/// Frozen column schema for one Iceberg metadata relation, for a table that
/// contributes no schema-derived column.
///
/// Use [`metadata_table_schema_with`] whenever the caller has already resolved
/// the table's partition struct or bounds ROW: this entry point cannot know
/// them and therefore omits `partition`, `lower_bounds`, and `upper_bounds`.
pub fn metadata_table_schema(kind: SqlMetadataTableKind) -> Vec<MetadataColumn> {
    metadata_table_schema_with(kind, &IcebergMetadataDerivedTypes::none())
}

/// Frozen column schema for one Iceberg metadata relation, including the
/// schema-derived columns the caller was able to resolve.
///
/// The match is exhaustive on purpose: adding a metadata relation must be a
/// compile error here, never a silently missing schema.
pub fn metadata_table_schema_with(
    kind: SqlMetadataTableKind,
    derived: &IcebergMetadataDerivedTypes,
) -> Vec<MetadataColumn> {
    match kind {
        SqlMetadataTableKind::Files => files_columns(derived),
        SqlMetadataTableKind::Entries | SqlMetadataTableKind::AllEntries => {
            entries_columns(derived)
        }
        SqlMetadataTableKind::Properties => vec![
            MetadataColumn::new("key", varchar(), false),
            MetadataColumn::new("value", varchar(), false),
        ],
        SqlMetadataTableKind::MetadataLogEntries => vec![
            MetadataColumn::timestamp_with_time_zone("timestamp"),
            MetadataColumn::new("file", varchar(), false),
            MetadataColumn::new("latest_snapshot_id", bigint(), true),
            MetadataColumn::new("latest_schema_id", integer(), true),
            MetadataColumn::new("latest_sequence_number", bigint(), true),
        ],
        SqlMetadataTableKind::AllManifests => manifests_columns(true),
        SqlMetadataTableKind::Snapshots => snapshots_columns(),
        SqlMetadataTableKind::History => history_columns(),
        SqlMetadataTableKind::Refs => refs_columns(),
        SqlMetadataTableKind::Manifests => manifests_columns(false),
        SqlMetadataTableKind::Partitions => partitions_columns(derived),
    }
}

/// Trino `$files`: 27 ordered columns.
///
/// Nullability follows Iceberg's own manifest schema: only the fields Iceberg
/// declares required on `data_file` are non-nullable. `manifest_location` is
/// non-nullable because a `$files` row only exists while some manifest is
/// being scanned, so its location is always known.
fn files_columns(derived: &IcebergMetadataDerivedTypes) -> Vec<MetadataColumn> {
    let mut columns = vec![
        MetadataColumn::new("content", integer(), false),
        MetadataColumn::new("file_path", varchar(), false),
        MetadataColumn::new("file_format", varchar(), false),
        MetadataColumn::new("spec_id", integer(), false),
    ];
    if let Some(partition) = derived.partition() {
        columns.push(MetadataColumn::new("partition", partition.clone(), true));
    }
    columns.extend([
        MetadataColumn::new("record_count", bigint(), false),
        MetadataColumn::new("file_size_in_bytes", bigint(), false),
        MetadataColumn::new("column_sizes", map_of(integer(), bigint()), true),
        MetadataColumn::new("value_counts", map_of(integer(), bigint()), true),
        MetadataColumn::new("null_value_counts", map_of(integer(), bigint()), true),
        MetadataColumn::new("nan_value_counts", map_of(integer(), bigint()), true),
    ]);
    // `lower_bounds`/`upper_bounds` decode to a typed ROW keyed by Iceberg
    // field id. They must never fall back to a binary or UTF-8 map: a user
    // comparing `lower_bounds."3" > DATE '2026-01-01'` needs the target type,
    // and a byte-array or string carrier would compare in the wrong domain
    // while still returning rows.
    if let Some(bounds) = derived.bounds() {
        columns.push(MetadataColumn::new("lower_bounds", bounds.clone(), true));
        columns.push(MetadataColumn::new("upper_bounds", bounds.clone(), true));
    }
    columns.extend([
        MetadataColumn::new("key_metadata", varbinary(), true),
        MetadataColumn::new("split_offsets", array_of(bigint()), true),
        MetadataColumn::new("equality_ids", array_of(integer()), true),
        MetadataColumn::new("sort_order_id", integer(), true),
        MetadataColumn::json("readable_metrics"),
        MetadataColumn::new("added_snapshot_id", bigint(), true),
        MetadataColumn::new("file_sequence_number", bigint(), true),
        MetadataColumn::new("data_sequence_number", bigint(), true),
        MetadataColumn::new("referenced_data_file", varchar(), true),
        MetadataColumn::new("pos", bigint(), true),
        MetadataColumn::new("manifest_location", varchar(), false),
        MetadataColumn::new("first_row_id", bigint(), true),
        MetadataColumn::new("content_offset", bigint(), true),
        MetadataColumn::new("content_size_in_bytes", bigint(), true),
    ]);
    columns
}

/// Trino `$entries`: four manifest-entry columns, the nested `data_file` ROW,
/// and `readable_metrics`.
///
/// The legacy NovaRocks shape flattened `data_file` into the top level (a
/// `$files` superset). That is forbidden now: `$entries` and `$files` are
/// different relations in Trino, and flattening makes
/// `SELECT data_file.file_path FROM t$entries` — the query every Trino user
/// writes — fail with an unknown column.
fn entries_columns(derived: &IcebergMetadataDerivedTypes) -> Vec<MetadataColumn> {
    vec![
        MetadataColumn::new("status", integer(), false),
        MetadataColumn::new("snapshot_id", bigint(), true),
        MetadataColumn::new("sequence_number", bigint(), true),
        MetadataColumn::new("file_sequence_number", bigint(), true),
        MetadataColumn::new("data_file", entries_data_file_row(derived), false),
        MetadataColumn::json("readable_metrics"),
    ]
}

/// The `$entries.data_file` ROW.
///
/// Its `lower_bounds`/`upper_bounds` are `MAP(INTEGER, VARCHAR)`, not the
/// typed ROW `$files` uses. That asymmetry is Trino's, and it is deliberate:
/// `$entries` reproduces the raw manifest entry, where bounds are still
/// undecoded per-field byte buffers rendered as text.
fn entries_data_file_row(derived: &IcebergMetadataDerivedTypes) -> DataType {
    let mut fields = vec![
        field("content", integer(), false),
        field("file_path", varchar(), false),
        field("file_format", varchar(), false),
        field("spec_id", integer(), false),
    ];
    if let Some(partition) = derived.partition() {
        fields.push(field("partition", partition.clone(), true));
    }
    fields.extend([
        field("record_count", bigint(), false),
        field("file_size_in_bytes", bigint(), false),
        field("column_sizes", map_of(integer(), bigint()), true),
        field("value_counts", map_of(integer(), bigint()), true),
        field("null_value_counts", map_of(integer(), bigint()), true),
        field("nan_value_counts", map_of(integer(), bigint()), true),
        field("lower_bounds", map_of(integer(), varchar()), true),
        field("upper_bounds", map_of(integer(), varchar()), true),
        field("key_metadata", varbinary(), true),
        field("split_offsets", array_of(bigint()), true),
        field("equality_ids", array_of(integer()), true),
        field("sort_order_id", integer(), true),
    ]);
    row_of(fields)
}

/// Trino `$snapshots`.
fn snapshots_columns() -> Vec<MetadataColumn> {
    vec![
        MetadataColumn::timestamp_with_time_zone("committed_at"),
        MetadataColumn::new("snapshot_id", bigint(), false),
        MetadataColumn::new("parent_id", bigint(), true),
        MetadataColumn::new("operation", varchar(), true),
        MetadataColumn::new("manifest_list", varchar(), false),
        // A real MAP, not a rendered string. The whole point of this column is
        // `summary['total-records']`; a VARCHAR forces users to string-parse
        // the map back out. Nullable because the Iceberg spec only requires a
        // summary from v2 onward.
        MetadataColumn::new("summary", map_of(varchar(), varchar()), true),
    ]
}

/// Trino `$history`.
fn history_columns() -> Vec<MetadataColumn> {
    vec![
        MetadataColumn::timestamp_with_time_zone("made_current_at"),
        MetadataColumn::new("snapshot_id", bigint(), false),
        MetadataColumn::new("parent_id", bigint(), true),
        MetadataColumn::new("is_current_ancestor", boolean(), false),
    ]
}

/// Trino `$refs`.
fn refs_columns() -> Vec<MetadataColumn> {
    vec![
        MetadataColumn::new("name", varchar(), false),
        MetadataColumn::new("type", varchar(), false),
        MetadataColumn::new("snapshot_id", bigint(), false),
        MetadataColumn::new("max_reference_age_in_ms", bigint(), true),
        MetadataColumn::new("min_snapshots_to_keep", integer(), true),
        MetadataColumn::new("max_snapshot_age_in_ms", bigint(), true),
    ]
}

/// Trino `$manifests`.
///
/// The count columns interleave file counts with row counts
/// (`added_data_files_count`, `added_rows_count`, `existing_...`) rather than
/// grouping all file counts before all row counts. That is Trino's order and
/// therefore the order a ported `SELECT *` expects.
fn manifests_columns(all: bool) -> Vec<MetadataColumn> {
    let mut columns = vec![
        MetadataColumn::new("content", integer(), false),
        MetadataColumn::new("path", varchar(), false),
        MetadataColumn::new("length", bigint(), false),
        MetadataColumn::new("partition_spec_id", integer(), false),
        MetadataColumn::new("added_snapshot_id", bigint(), true),
    ];
    if all {
        for name in [
            "added_data_files_count",
            "existing_data_files_count",
            "deleted_data_files_count",
            "added_delete_files_count",
            "existing_delete_files_count",
            "deleted_delete_files_count",
        ] {
            columns.push(MetadataColumn::new(name, integer(), true));
        }
    } else {
        for (files, rows) in [
            ("added_data_files_count", "added_rows_count"),
            ("existing_data_files_count", "existing_rows_count"),
            ("deleted_data_files_count", "deleted_rows_count"),
        ] {
            columns.push(MetadataColumn::new(files, integer(), true));
            columns.push(MetadataColumn::new(rows, bigint(), true));
        }
    }
    columns.push(MetadataColumn::new(
        "partition_summaries",
        array_of(row_of(vec![
            field("contains_null", boolean(), true),
            field("contains_nan", boolean(), true),
            field("lower_bound", varchar(), true),
            field("upper_bound", varchar(), true),
        ])),
        true,
    ));
    if all {
        columns.push(MetadataColumn::new(
            "reference_snapshot_id",
            bigint(),
            false,
        ));
    }
    columns
}

/// SQL partition aggregation over data-file rows; per-column metrics are not exposed.
///
/// SQL COMPATIBILITY CHANGE: the previous NovaRocks shape carried
/// `position_delete_file_count` and `equality_delete_file_count`. Both are
/// removed. They were a NovaRocks invention with no Trino counterpart, and
/// keeping them would have made `$partitions` the one relation where a ported
/// Trino query silently sees a different row shape. The information is not
/// lost: delete-file content is a per-file fact, so it belongs to `$files`,
/// where `content` distinguishes data (0), position deletes (1), and equality
/// deletes (2). The replacement for
/// `SELECT position_delete_file_count FROM t$partitions` is
/// `SELECT count(*) FROM t$files WHERE content = 1` grouped by `partition`.
fn partitions_columns(derived: &IcebergMetadataDerivedTypes) -> Vec<MetadataColumn> {
    let mut columns = Vec::with_capacity(5);
    if let Some(partition) = derived.partition() {
        columns.push(MetadataColumn::new("partition", partition.clone(), true));
    }
    columns.extend([
        MetadataColumn::new("record_count", bigint(), true),
        MetadataColumn::new("file_count", bigint(), false),
        MetadataColumn::new("total_size", bigint(), true),
    ]);
    columns
}

// ---------------------------------------------------------------------------
// Refusals
#[cfg(test)]
mod tests;
