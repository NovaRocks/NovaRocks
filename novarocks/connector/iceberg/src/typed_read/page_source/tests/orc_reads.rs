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

//! Independent PyArrow bytes with fixed stripe boundaries. Each reader owns
//! a temporary file and is driven through the normal connector stream.
use super::*;

fn fixture(name: &str) -> Harness {
    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/orc")
        .join(format!("{name}.orc"));
    file_harness(|path| fs::copy(input, path).unwrap(), |_| vec![])
}

fn whole(h: &Harness) -> SplitOptions {
    SplitOptions {
        format: IcebergFileFormat::Orc,
        ..SplitOptions::whole_file(h.file_size, 4)
    }
}

#[test]
fn physical_stripe_boundaries_and_repeated_projection_preserve_absolute_positions() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    let id = id_column(&schema).remove(0);
    let columns = [
        id.clone(),
        metadata_handle(IcebergMetadataColumn::RowPosition),
        id,
    ];
    for (start, end, ids, positions) in [
        (0, 265, vec![11, 12], vec![0, 1]),
        (265, h.file_size as i64, vec![13, 14], vec![2, 3]),
        (4, 265, vec![], vec![]),
        (
            0,
            h.file_size as i64,
            vec![11, 12, 13, 14],
            vec![0, 1, 2, 3],
        ),
    ] {
        let split = build_split(
            &h.file_name,
            SplitOptions {
                start,
                length: end - start,
                ..whole(&h)
            },
        );
        let mut scan = h.page_source(&split, &table, &columns).unwrap();
        assert_eq!(
            drain_i64_columns(&mut scan, 3),
            [ids.clone(), positions, ids.clone()]
        );
        let mut count = h.page_source(&split, &table, &[]).unwrap();
        let mut rows = 0;
        while let Some(page) = count.next_page().unwrap() {
            assert_eq!(page.channel_count(), 0);
            rows += page.position_count();
        }
        assert_eq!(rows, ids.len());
    }
}

#[test]
fn every_opened_segment_checks_the_file_record_count_before_yielding() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    for file_record_count in [3, 5] {
        for (start, end, columns) in [
            (0, h.file_size as i64, id_column(&schema)),
            (265, h.file_size as i64, vec![]),
            (4, 265, vec![]),
        ] {
            let split = build_split(
                &h.file_name,
                SplitOptions {
                    start,
                    length: end - start,
                    file_record_count,
                    ..whole(&h)
                },
            );
            let mut scan = h.page_source(&split, &table, &columns).unwrap();
            let error = scan.next_page().expect_err("record count mismatch");
            assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
            assert!(error.message().contains("manifest declares"), "{error}");
        }
    }
}

#[test]
fn stored_and_inherited_lineage_can_be_mixed_per_column_and_row() {
    let h = fixture("lineage");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    let columns = [
        metadata_handle(IcebergMetadataColumn::RowId),
        metadata_handle(IcebergMetadataColumn::LastUpdatedSequenceNumber),
    ];
    let split = build_split(
        &h.file_name,
        SplitOptions {
            first_row_id: Some(1000),
            ..whole(&h)
        },
    );
    let mut scan = h.page_source(&split, &table, &columns).unwrap();
    assert_eq!(
        drain_i64_columns(&mut scan, 2),
        [vec![70, 1001, 1002, 900], vec![3, 8, 9, 3]]
    );
    let split = build_split(&h.file_name, whole(&h));
    let mut scan = h.page_source(&split, &table, &columns).unwrap();
    let mut rows = 0;
    while let Some(page) = scan.next_page().unwrap() {
        let (n, arrays) = page.into_columns().unwrap();
        assert_eq!(arrays.len(), 2);
        assert!(arrays.iter().all(|a| a.null_count() == n));
        rows += n;
    }
    assert_eq!(rows, 4);
}

#[test]
fn whole_file_constants_need_no_object_but_cannot_bypass_delete_or_type_checks() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, true);
    let path = "s3://bucket/not-present.orc";
    let opts = || SplitOptions {
        partition_data_json: r#"{"version":1,"values":[{"string":"emea"}]}"#.to_owned(),
        ..whole(&h)
    };
    let split = build_split(path, opts());
    let region = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
    for columns in [vec![], vec![region]] {
        let mut scan = h.page_source(&split, &table, &columns).unwrap();
        assert_eq!(scan.next_page().unwrap().unwrap().position_count(), 4);
        assert!(scan.next_page().unwrap().is_none());
    }
    let date = NestedField::optional(2, "region", Type::Primitive(PrimitiveType::Date));
    let date_col = IcebergColumnHandle::base_column(&date).unwrap();
    let date_schema = IcebergSchema::builder()
        .with_fields([Arc::clone(&schema.as_struct().fields()[0]), Arc::new(date)])
        .build()
        .unwrap();
    let date_table = table_handle(&date_schema, true);
    for columns in [
        vec![date_col.clone()],
        vec![date_col, id_column(&schema).remove(0)],
    ] {
        let err = h.page_source(&split, &date_table, &columns).err().unwrap();
        assert_eq!(err.kind(), ConnectorErrorKind::Unsupported);
    }
    let split = build_split(
        path,
        SplitOptions {
            deletes: vec![equality_delete_of(&h, &["emea"])],
            ..opts()
        },
    );
    let err = h.page_source(&split, &table, &[]).err().unwrap();
    assert_eq!(err.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn a_hidden_predicate_uses_the_assigned_slot_in_a_mixed_snapshot() {
    let schema = iceberg_schema();
    let id = id_column(&schema).remove(0);
    let predicate = TupleDomain::with_column_domains(
        [(
            id.clone(),
            Domain::single_value(ConnectorValue::BigInt(11)).unwrap(),
        )]
        .into(),
    )
    .unwrap();
    let table = table_handle_with_predicate(&schema, predicate);
    let o = fixture("orders_ids");
    let p = harness(3);
    let mut rows = Vec::new();
    for (h, opts) in [
        (&p, SplitOptions::whole_file(p.file_size, 12)),
        (&o, whole(&o)),
    ] {
        let split = build_split(&h.file_name, opts);
        let mut scan = h
            .page_source(
                &split,
                &table,
                &[
                    metadata_handle(IcebergMetadataColumn::RowPosition),
                    id.clone(),
                ],
            )
            .unwrap();
        rows.extend(drain_ids(&mut scan));
    }
    assert_eq!(rows, [11, 0]);
}
