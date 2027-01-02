// SPDX-License-Identifier: Apache-2.0

//! Inspect public property values before the SQL printer quotes them.
use super::*;
use novarocks_hive_metastore::{Serde, SortColumn};

fn storage() -> Storage {
    Storage {
        columns: None,
        location: None,
        compressed: None,
        parameters: None,
        skew: None,
        stored_as_subdirectories: None,
        input_format: Some("org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat".into()),
        output_format: Some(
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat".into(),
        ),
        serde: Some(Serde {
            name: None,
            library: Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe".into()),
            parameters: Some(Parameters::from([(
                "skip.header.line.count".into(),
                "1".into(),
            )])),
        }),
        bucket_columns: Some(vec!["id".into()]),
        bucket_count: Some(3),
        sort_columns: Some(vec![SortColumn {
            name: Some("ts".into()),
            order: Some(0),
        }]),
    }
}

#[test]
fn writer_pair_selects_format_and_bucket_properties_preserve_order() {
    let mut sd = storage();
    assert_eq!(format_name(&sd), Some("PARQUET"));
    sd.output_format = None;
    assert_eq!(format_name(&sd), None);
    let mut out = Vec::new();
    bucket_properties(
        &mut out,
        &sd,
        Some(&Parameters::from([(
            "bucketing_version".into(),
            "2".into(),
        )])),
    )
    .unwrap();
    assert_eq!(
        out,
        [
            ("bucketing_version".into(), Value::Integer(2)),
            ("bucket_count".into(), Value::Integer(3)),
            ("bucketed_by".into(), strings("id")),
            ("sorted_by".into(), strings("ts DESC")),
        ]
    );
}

#[test]
fn table_and_column_properties_are_selected_independently() {
    let mut p = Parameters::from([
        ("projection.enabled".into(), "true".into()),
        ("projection.ds.type".into(), "integer".into()),
        ("projection.ds.range".into(), "1, 5".into()),
        ("projection.ds.interval".into(), "2".into()),
        ("arbitrary_key".into(), "unlisted".into()),
    ]);
    let mut out = Vec::new();
    table_properties(&mut out, &storage(), Some(&p)).unwrap();
    assert_eq!(
        out,
        [
            ("partition_projection_enabled".into(), Value::Boolean(true)),
            ("skip_header_line_count".into(), Value::Integer(1))
        ]
    );
    assert!(projection(&p, "id").unwrap().is_empty());
    assert_eq!(
        projection(&p, "ds").unwrap(),
        [
            (
                "partition_projection_type".into(),
                Value::Varchar("INTEGER".into())
            ),
            (
                "partition_projection_range".into(),
                Value::ArrayVarchar(vec![Some("1".into()), Some("5".into())])
            ),
            ("partition_projection_interval".into(), Value::Integer(2)),
        ]
    );
    p.insert("skip.header.line.count".into(), "0".into());
    assert!(table_properties(&mut vec![], &storage(), Some(&p)).is_err());
    p.insert("projection.ds.interval".into(), "abc".into());
    assert!(projection(&p, "ds").is_err());
}
