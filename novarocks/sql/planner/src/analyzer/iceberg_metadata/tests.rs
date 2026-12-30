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

//! Exercise derived Iceberg field types and private metadata table resolution.

use super::*;

/// SQL name of a relation, for assertion messages.
fn metadata_relation_suffix(kind: SqlMetadataTableKind) -> &'static str {
    match kind {
        SqlMetadataTableKind::Files => "$files",
        SqlMetadataTableKind::Entries => "$entries",
        SqlMetadataTableKind::Snapshots => "$snapshots",
        SqlMetadataTableKind::History => "$history",
        SqlMetadataTableKind::Refs => "$refs",
        SqlMetadataTableKind::Manifests => "$manifests",
        SqlMetadataTableKind::AllEntries => "$all_entries",
        SqlMetadataTableKind::AllManifests => "$all_manifests",
        SqlMetadataTableKind::Properties => "$properties",
        SqlMetadataTableKind::MetadataLogEntries => "$metadata_log_entries",
        SqlMetadataTableKind::Partitions => "$partitions",
    }
}

fn names(columns: &[MetadataColumn]) -> Vec<&str> {
    columns.iter().map(|c| c.name.as_str()).collect()
}

fn column<'a>(columns: &'a [MetadataColumn], name: &str) -> &'a MetadataColumn {
    columns
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("missing column {name}"))
}

/// A partition ROW as a real caller would derive it from a partition spec.
fn partition_row() -> DataType {
    row_of(vec![
        field("bucket_id", integer(), true),
        field("event_day", DataType::Date32, true),
    ])
}

/// A bounds ROW keyed by Iceberg field id, values typed as the target
/// columns. Field *names* are the ids.
fn bounds_row() -> DataType {
    row_of(vec![
        field("1", bigint(), true),
        field("2", varchar(), true),
        field("3", DataType::Date32, true),
    ])
}

fn full_derivation() -> IcebergMetadataDerivedTypes {
    IcebergMetadataDerivedTypes::try_new(Some(partition_row()), Some(bounds_row()))
        .expect("ROW derivations")
}

const ALL_RELATIONS: [SqlMetadataTableKind; 11] = [
    SqlMetadataTableKind::Files,
    SqlMetadataTableKind::Entries,
    SqlMetadataTableKind::Snapshots,
    SqlMetadataTableKind::History,
    SqlMetadataTableKind::Refs,
    SqlMetadataTableKind::Manifests,
    SqlMetadataTableKind::AllEntries,
    SqlMetadataTableKind::AllManifests,
    SqlMetadataTableKind::Properties,
    SqlMetadataTableKind::MetadataLogEntries,
    SqlMetadataTableKind::Partitions,
];

// -----------------------------------------------------------------
// $files
// -----------------------------------------------------------------

#[test]
fn files_schema_freezes_the_twenty_seven_trino_columns_in_order() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Files, &full_derivation());
    assert_eq!(
        names(&columns),
        vec![
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
            "readable_metrics",
            "added_snapshot_id",
            "file_sequence_number",
            "data_sequence_number",
            "referenced_data_file",
            "pos",
            "manifest_location",
            "first_row_id",
            "content_offset",
            "content_size_in_bytes",
        ]
    );
    assert_eq!(columns.len(), 27);
}

#[test]
fn files_schema_freezes_column_types() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Files, &full_derivation());
    let expected: Vec<(&str, DataType)> = vec![
        ("content", integer()),
        ("file_path", varchar()),
        ("file_format", varchar()),
        ("spec_id", integer()),
        ("partition", partition_row()),
        ("record_count", bigint()),
        ("file_size_in_bytes", bigint()),
        ("column_sizes", map_of(integer(), bigint())),
        ("value_counts", map_of(integer(), bigint())),
        ("null_value_counts", map_of(integer(), bigint())),
        ("nan_value_counts", map_of(integer(), bigint())),
        ("lower_bounds", bounds_row()),
        ("upper_bounds", bounds_row()),
        ("key_metadata", varbinary()),
        ("split_offsets", array_of(bigint())),
        ("equality_ids", array_of(integer())),
        ("sort_order_id", integer()),
        ("readable_metrics", DataType::LargeBinary),
        ("added_snapshot_id", bigint()),
        ("file_sequence_number", bigint()),
        ("data_sequence_number", bigint()),
        ("referenced_data_file", varchar()),
        ("pos", bigint()),
        ("manifest_location", varchar()),
        ("first_row_id", bigint()),
        ("content_offset", bigint()),
        ("content_size_in_bytes", bigint()),
    ];
    for (name, data_type) in expected {
        assert_eq!(column(&columns, name).data_type, data_type, "{name}");
    }
}

#[test]
fn files_schema_freezes_nullability() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Files, &full_derivation());
    let required = [
        "content",
        "file_path",
        "file_format",
        "spec_id",
        "record_count",
        "file_size_in_bytes",
        "manifest_location",
    ];
    for candidate in &columns {
        let expected_nullable = !required.contains(&candidate.name.as_str());
        assert_eq!(
            candidate.nullable, expected_nullable,
            "{} nullability",
            candidate.name
        );
    }
}

#[test]
fn files_bounds_are_typed_rows_not_binary_or_utf8_maps() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Files, &full_derivation());
    for name in ["lower_bounds", "upper_bounds"] {
        let bounds = &column(&columns, name).data_type;
        let DataType::Struct(fields) = bounds else {
            panic!("{name} must be a ROW, got {bounds:?}");
        };
        // Field names are Iceberg field ids; values are the target types.
        assert_eq!(
            fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
            vec!["1", "2", "3"]
        );
        assert_eq!(fields[0].data_type(), &bigint());
        assert_eq!(fields[1].data_type(), &varchar());
        assert_eq!(fields[2].data_type(), &DataType::Date32);
        assert_ne!(bounds, &map_of(integer(), varbinary()));
        assert_ne!(bounds, &map_of(integer(), varchar()));
    }
}

#[test]
fn readable_metrics_has_the_exact_nominal_json_carrier() {
    for kind in [SqlMetadataTableKind::Files, SqlMetadataTableKind::Entries] {
        let columns = metadata_table_schema_with(kind, &full_derivation());
        let metrics = column(&columns, "readable_metrics");
        assert_eq!(metrics.logical_type, Some(SqlType::Json));
        assert_eq!(metrics.data_type, DataType::LargeBinary);
        assert!(metrics.nullable);
    }
}

// -----------------------------------------------------------------
// $entries
// -----------------------------------------------------------------

#[test]
fn entries_schema_freezes_top_level_columns() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Entries, &full_derivation());
    assert_eq!(
        names(&columns),
        vec![
            "status",
            "snapshot_id",
            "sequence_number",
            "file_sequence_number",
            "data_file",
            "readable_metrics",
        ]
    );
    assert_eq!(column(&columns, "status").data_type, integer());
    assert_eq!(column(&columns, "snapshot_id").data_type, bigint());
    assert_eq!(column(&columns, "sequence_number").data_type, bigint());
    assert_eq!(column(&columns, "file_sequence_number").data_type, bigint());
    assert_eq!(
        column(&columns, "readable_metrics").logical_type,
        Some(SqlType::Json)
    );
    assert!(!column(&columns, "status").nullable);
    assert!(column(&columns, "snapshot_id").nullable);
    assert!(!column(&columns, "data_file").nullable);
}

#[test]
fn entries_carries_a_nested_data_file_row() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Entries, &full_derivation());
    let DataType::Struct(fields) = &column(&columns, "data_file").data_type else {
        panic!("data_file must be a ROW");
    };
    assert_eq!(
        fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        vec![
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
        ]
    );
}

#[test]
fn entries_nested_bounds_are_integer_to_varchar_maps() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Entries, &full_derivation());
    let DataType::Struct(fields) = &column(&columns, "data_file").data_type else {
        panic!("data_file must be a ROW");
    };
    for name in ["lower_bounds", "upper_bounds"] {
        let bounds = fields
            .iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        assert_eq!(bounds.data_type(), &map_of(integer(), varchar()));
    }
}

#[test]
fn entries_rejects_the_legacy_flattened_shape() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Entries, &full_derivation());
    let present = names(&columns);
    // The legacy alias exposed every `$files` column at the top level.
    for flattened in [
        "content",
        "file_path",
        "file_format",
        "spec_id",
        "partition",
        "record_count",
        "file_size_in_bytes",
        "column_sizes",
        "lower_bounds",
        "upper_bounds",
        "split_offsets",
        "equality_ids",
        "sort_order_id",
        "first_row_id",
    ] {
        assert!(
            !present.contains(&flattened),
            "`{flattened}` must live inside data_file, not at the top level"
        );
    }
}

// -----------------------------------------------------------------
// $partitions
// -----------------------------------------------------------------

#[test]
fn partitions_schema_is_the_trino_partitions_view() {
    let columns = metadata_table_schema_with(SqlMetadataTableKind::Partitions, &full_derivation());
    assert_eq!(
        names(&columns),
        vec!["partition", "record_count", "file_count", "total_size"]
    );
    assert_eq!(column(&columns, "partition").data_type, partition_row());
    assert_eq!(column(&columns, "record_count").data_type, bigint());
    assert_eq!(column(&columns, "file_count").data_type, bigint());
    assert_eq!(column(&columns, "total_size").data_type, bigint());
    assert!(column(&columns, "record_count").nullable);
    assert!(!column(&columns, "file_count").nullable);
    assert!(column(&columns, "total_size").nullable);
    assert!(!names(&columns).contains(&"data"));
}

#[test]
fn partitions_schema_drops_the_novarocks_delete_count_columns() {
    for derived in [IcebergMetadataDerivedTypes::none(), full_derivation()] {
        let columns = metadata_table_schema_with(SqlMetadataTableKind::Partitions, &derived);
        let present = names(&columns);
        for removed in ["position_delete_file_count", "equality_delete_file_count"] {
            assert!(
                !present.contains(&removed),
                "`{removed}` is a removed NovaRocks column; delete content lives on $files.content"
            );
        }
    }
}

// -----------------------------------------------------------------
// Cross-relation invariants
// -----------------------------------------------------------------

#[test]
fn every_relation_has_unique_non_empty_column_names_so_select_star_expands() {
    for kind in ALL_RELATIONS {
        for derived in [IcebergMetadataDerivedTypes::none(), full_derivation()] {
            let columns = metadata_table_schema_with(kind, &derived);
            assert!(
                !columns.is_empty(),
                "{} has no columns",
                metadata_relation_suffix(kind)
            );
            let mut seen = std::collections::BTreeSet::new();
            for candidate in &columns {
                assert!(
                    !candidate.name.is_empty(),
                    "{} has an unnamed column",
                    metadata_relation_suffix(kind)
                );
                assert!(
                    seen.insert(candidate.name.clone()),
                    "{} repeats column `{}`; a duplicate name makes an invalid RecordBatch",
                    metadata_relation_suffix(kind),
                    candidate.name
                );
            }
        }
    }
}

#[test]
fn select_star_expands_to_exactly_the_frozen_column_list() {
    // `SELECT *` expands the relation schema in declaration order, so the
    // frozen list *is* the star expansion. Pin all eleven at once.
    let derived = full_derivation();
    let expansion: Vec<(&str, Vec<String>)> = ALL_RELATIONS
        .iter()
        .map(|kind| {
            (
                metadata_relation_suffix(*kind),
                metadata_table_schema_with(*kind, &derived)
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
            )
        })
        .collect();
    let expected: Vec<(&str, Vec<&str>)> = vec![
        (
            "$files",
            vec![
                "content",
                "file_path",
                "file_format",
                "spec_id",
                "partition",
                "record_count",
                "file_size_in_bytes",
                "column_sizes",
                "value_counts",
                "null_value_counts",
                "nan_value_counts",
                "lower_bounds",
                "upper_bounds",
                "key_metadata",
                "split_offsets",
                "equality_ids",
                "sort_order_id",
                "readable_metrics",
                "added_snapshot_id",
                "file_sequence_number",
                "data_sequence_number",
                "referenced_data_file",
                "pos",
                "manifest_location",
                "first_row_id",
                "content_offset",
                "content_size_in_bytes",
            ],
        ),
        (
            "$entries",
            vec![
                "status",
                "snapshot_id",
                "sequence_number",
                "file_sequence_number",
                "data_file",
                "readable_metrics",
            ],
        ),
        (
            "$snapshots",
            vec![
                "committed_at",
                "snapshot_id",
                "parent_id",
                "operation",
                "manifest_list",
                "summary",
            ],
        ),
        (
            "$history",
            vec![
                "made_current_at",
                "snapshot_id",
                "parent_id",
                "is_current_ancestor",
            ],
        ),
        (
            "$refs",
            vec![
                "name",
                "type",
                "snapshot_id",
                "max_reference_age_in_ms",
                "min_snapshots_to_keep",
                "max_snapshot_age_in_ms",
            ],
        ),
        (
            "$manifests",
            vec![
                "content",
                "path",
                "length",
                "partition_spec_id",
                "added_snapshot_id",
                "added_data_files_count",
                "added_rows_count",
                "existing_data_files_count",
                "existing_rows_count",
                "deleted_data_files_count",
                "deleted_rows_count",
                "partition_summaries",
            ],
        ),
        (
            "$all_entries",
            vec![
                "status",
                "snapshot_id",
                "sequence_number",
                "file_sequence_number",
                "data_file",
                "readable_metrics",
            ],
        ),
        (
            "$all_manifests",
            vec![
                "content",
                "path",
                "length",
                "partition_spec_id",
                "added_snapshot_id",
                "added_data_files_count",
                "existing_data_files_count",
                "deleted_data_files_count",
                "added_delete_files_count",
                "existing_delete_files_count",
                "deleted_delete_files_count",
                "partition_summaries",
                "reference_snapshot_id",
            ],
        ),
        ("$properties", vec!["key", "value"]),
        (
            "$metadata_log_entries",
            vec![
                "timestamp",
                "file",
                "latest_snapshot_id",
                "latest_schema_id",
                "latest_sequence_number",
            ],
        ),
        (
            "$partitions",
            vec!["partition", "record_count", "file_count", "total_size"],
        ),
    ];
    let expected: Vec<(&str, Vec<String>)> = expected
        .into_iter()
        .map(|(relation, columns)| {
            (
                relation,
                columns.into_iter().map(str::to_string).collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(expansion, expected);
}

#[test]
fn no_relation_downgrades_a_complex_column_to_int64_or_utf8() {
    // Guards the exact failure mode section 6.8 forbids: shipping a MAP,
    // ROW, ARRAY, or JSON column as a scalar so an expression type-checks.
    let derived = full_derivation();
    let complex = [
        (SqlMetadataTableKind::Files, "column_sizes"),
        (SqlMetadataTableKind::Files, "lower_bounds"),
        (SqlMetadataTableKind::Files, "upper_bounds"),
        (SqlMetadataTableKind::Files, "split_offsets"),
        (SqlMetadataTableKind::Files, "partition"),
        (SqlMetadataTableKind::Entries, "data_file"),
        (SqlMetadataTableKind::Snapshots, "summary"),
        (SqlMetadataTableKind::Manifests, "partition_summaries"),
        (SqlMetadataTableKind::Partitions, "partition"),
    ];
    for (kind, name) in complex {
        let columns = metadata_table_schema_with(kind, &derived);
        let data_type = &column(&columns, name).data_type;
        assert!(
            matches!(
                data_type,
                DataType::Map(_, _) | DataType::Struct(_) | DataType::List(_)
            ),
            "{}.{name} degraded to {data_type:?}",
            metadata_relation_suffix(kind)
        );
    }
}

// -----------------------------------------------------------------
// Derived-type validation and refusals
// -----------------------------------------------------------------

#[test]
fn derived_types_reject_a_non_row_derivation() {
    let error = IcebergMetadataDerivedTypes::try_new(Some(varchar()), None)
        .expect_err("a VARCHAR partition is a caller bug");
    assert!(error.contains("partition"), "{error}");
    assert!(error.contains("must be a ROW"), "{error}");

    let error = IcebergMetadataDerivedTypes::try_new(None, Some(map_of(integer(), varchar())))
        .expect_err("a MAP bounds derivation is a caller bug");
    assert!(error.contains("bounds"), "{error}");
}

#[test]
fn metadata_table_kind_parses_the_supported_relation_suffixes() {
    for (suffix, expected) in [
        ("snapshots", SqlMetadataTableKind::Snapshots),
        ("history", SqlMetadataTableKind::History),
        ("refs", SqlMetadataTableKind::Refs),
        ("files", SqlMetadataTableKind::Files),
        ("manifests", SqlMetadataTableKind::Manifests),
        ("partitions", SqlMetadataTableKind::Partitions),
        ("entries", SqlMetadataTableKind::Entries),
        ("all_entries", SqlMetadataTableKind::AllEntries),
        ("all_manifests", SqlMetadataTableKind::AllManifests),
        ("properties", SqlMetadataTableKind::Properties),
        (
            "metadata_log_entries",
            SqlMetadataTableKind::MetadataLogEntries,
        ),
    ] {
        assert_eq!(
            SqlMetadataTableKind::parse(suffix),
            Ok(expected),
            "lowercase {suffix}"
        );
        assert_eq!(
            SqlMetadataTableKind::parse(&suffix.to_uppercase()),
            Ok(expected),
            "uppercase {suffix}"
        );
    }
}

#[test]
fn unknown_metadata_suffix_is_refused_naming_the_closed_set() {
    for unknown in ["no_such_table", ""] {
        let error = SqlMetadataTableKind::parse(unknown).unwrap_err();
        assert!(
            error.contains("unsupported Iceberg metadata table type"),
            "{error}"
        );
        assert!(error.contains("metadata_log_entries"), "{error}");
    }
}
