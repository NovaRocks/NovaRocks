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

use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::SqlType;
use novarocks_scalar_types::{TemporalPrecision, TemporalType};
use novarocks_sql::planning::catalog::{MetadataColumn, MetadataTableKind, metadata_table_schema};
use novarocks_sql::planning::dml::{IcebergRefSuffix, split_ref_suffix};

#[test]
fn branch_suffix_is_stripped() {
    let parts = vec!["db".to_string(), "t".to_string(), "branch_dev".to_string()];
    let (stripped, suffix) = split_ref_suffix(&parts);
    assert_eq!(stripped, vec!["db".to_string(), "t".to_string()]);
    assert_eq!(suffix, Some(IcebergRefSuffix::Branch("dev".to_string())));
}

#[test]
fn tag_suffix_is_stripped() {
    let parts = vec!["db".to_string(), "t".to_string(), "tag_v1".to_string()];
    let (stripped, suffix) = split_ref_suffix(&parts);
    assert_eq!(stripped, vec!["db".to_string(), "t".to_string()]);
    assert_eq!(suffix, Some(IcebergRefSuffix::Tag("v1".to_string())));
}

#[test]
fn no_suffix_returns_original() {
    let parts = vec!["db".to_string(), "t".to_string()];
    let (stripped, suffix) = split_ref_suffix(&parts);
    assert_eq!(stripped, parts);
    assert_eq!(suffix, None);
}

#[test]
fn bare_branch_prefix_without_name_is_ignored() {
    // "branch_" with no name after it should not be treated as a suffix
    let parts = vec!["db".to_string(), "branch_".to_string()];
    let (stripped, suffix) = split_ref_suffix(&parts);
    assert_eq!(stripped, parts);
    assert_eq!(suffix, None);
}

fn assert_names(columns: &[MetadataColumn], expected: &[&str]) {
    let actual: Vec<_> = columns.iter().map(|field| field.name.as_str()).collect();
    assert_eq!(actual, expected);
}

#[test]
fn files_omits_schema_derived_columns_when_the_table_has_none() {
    let columns = metadata_table_schema(MetadataTableKind::Files);
    for omitted in ["partition", "lower_bounds", "upper_bounds"] {
        assert!(
            !columns.iter().any(|field| field.name == omitted),
            "{omitted} must be omitted"
        );
    }
    assert_eq!(columns.len(), 24);
}

#[test]
fn snapshots_schema_freezes_columns_and_types() {
    let columns = metadata_table_schema(MetadataTableKind::Snapshots);
    assert_names(
        &columns,
        &[
            "committed_at",
            "snapshot_id",
            "parent_id",
            "operation",
            "manifest_list",
            "summary",
        ],
    );
    let instant = TemporalType::TimestampWithTimeZone(TemporalPrecision::new(3).unwrap());
    assert_eq!(columns[0].data_type, instant.carrier());
    assert_eq!(columns[0].logical_type, Some(SqlType::Temporal(instant)));
    assert_eq!(columns[1].data_type, DataType::Int64);
    assert_eq!(columns[2].data_type, DataType::Int64);
    assert_eq!(columns[3].data_type, DataType::Utf8View);
    assert_eq!(columns[4].data_type, DataType::Utf8View);
}

#[test]
fn snapshots_summary_is_a_map_not_a_string() {
    let columns = metadata_table_schema(MetadataTableKind::Snapshots);
    let summary = columns
        .iter()
        .find(|field| field.name == "summary")
        .unwrap();
    assert_eq!(
        summary.data_type,
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8View, false),
                        Field::new("value", DataType::Utf8View, true)
                    ]
                    .into()
                ),
                false
            )),
            false
        )
    );
    assert!(matches!(summary.data_type, DataType::Map(_, _)));
    assert_ne!(summary.data_type, DataType::Utf8View);
    assert!(summary.nullable);
}

#[test]
fn history_schema_freezes_columns_and_types() {
    let columns = metadata_table_schema(MetadataTableKind::History);
    assert_names(
        &columns,
        &[
            "made_current_at",
            "snapshot_id",
            "parent_id",
            "is_current_ancestor",
        ],
    );
    let instant = TemporalType::TimestampWithTimeZone(TemporalPrecision::new(3).unwrap());
    assert_eq!(columns[0].data_type, instant.carrier());
    assert_eq!(columns[0].logical_type, Some(SqlType::Temporal(instant)));
    assert_eq!(columns[1].data_type, DataType::Int64);
    assert_eq!(columns[2].data_type, DataType::Int64);
    assert_eq!(columns[3].data_type, DataType::Boolean);
    assert!(!columns[3].nullable);
}

#[test]
fn refs_schema_freezes_columns_and_types() {
    let columns = metadata_table_schema(MetadataTableKind::Refs);
    assert_names(
        &columns,
        &[
            "name",
            "type",
            "snapshot_id",
            "max_reference_age_in_ms",
            "min_snapshots_to_keep",
            "max_snapshot_age_in_ms",
        ],
    );
    assert_eq!(columns[0].data_type, DataType::Utf8View);
    assert_eq!(columns[1].data_type, DataType::Utf8View);
    assert_eq!(columns[2].data_type, DataType::Int64);
    assert_eq!(columns[3].data_type, DataType::Int64);
    assert_eq!(columns[4].data_type, DataType::Int32);
    assert_eq!(columns[5].data_type, DataType::Int64);
}

// -----------------------------------------------------------------
// $manifests
// -----------------------------------------------------------------

#[test]
fn manifests_schema_freezes_trino_column_order() {
    let columns = metadata_table_schema(MetadataTableKind::Manifests);
    assert_names(
        &columns,
        &[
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
    );
    assert_eq!(columns[0].data_type, DataType::Int32);
    assert_eq!(columns[1].data_type, DataType::Utf8View);
    assert_eq!(columns[2].data_type, DataType::Int64);
    assert_eq!(columns[3].data_type, DataType::Int32);
    assert_eq!(columns[4].data_type, DataType::Int64);
    assert_eq!(columns[5].data_type, DataType::Int32);
    assert_eq!(columns[6].data_type, DataType::Int64);
    assert!(columns[5..11].iter().all(|count| count.nullable));
}

#[test]
fn manifests_partition_summaries_is_an_array_of_row() {
    let columns = metadata_table_schema(MetadataTableKind::Manifests);
    let summaries = &columns
        .iter()
        .find(|field| field.name == "partition_summaries")
        .unwrap()
        .data_type;
    let DataType::List(item) = summaries else {
        panic!("partition_summaries must be an ARRAY, got {summaries:?}");
    };
    let DataType::Struct(fields) = item.data_type() else {
        panic!("partition_summaries item must be a ROW");
    };
    assert_eq!(
        fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        vec![
            "contains_null",
            "contains_nan",
            "lower_bound",
            "upper_bound"
        ]
    );
    assert_eq!(fields[0].data_type(), &DataType::Boolean);
    assert_eq!(fields[1].data_type(), &DataType::Boolean);
    assert_eq!(fields[2].data_type(), &DataType::Utf8View);
    assert_eq!(fields[3].data_type(), &DataType::Utf8View);
}

#[test]
fn partitions_schema_omits_optional_rows_for_an_unpartitioned_table() {
    let columns = metadata_table_schema(MetadataTableKind::Partitions);
    assert_names(&columns, &["record_count", "file_count", "total_size"]);
}
