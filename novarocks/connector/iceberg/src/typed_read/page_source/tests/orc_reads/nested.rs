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

//! Scan independent bytes with a different, evolved Iceberg declaration.
use super::*;
use crate::iceberg::spec::{ListType, MapType, StructType};
use arrow::array::AsArray;
use arrow::datatypes::{Int32Type, Int64Type};

fn member(id: i32, name: &str, ty: PrimitiveType) -> Arc<NestedField> {
    Arc::new(NestedField::optional(id, name, ty.into()))
}

fn record(fields: Vec<Arc<NestedField>>) -> Type {
    Type::Struct(StructType::new(fields))
}

#[test]
fn struct_list_and_map_evolve_per_parent_and_preserve_offsets() {
    use PrimitiveType::*;
    let item = |id| record(vec![member(id, "new_sku", Long)]);
    let buyer = record(vec![
        member(4, "display_name", String),
        member(3, "id", Long),
        NestedField::optional(13, "tier", Int.into())
            .with_initial_default(Literal::int(1))
            .into(),
        member(5, "joined", Timestamp),
        member(14, "name", String),
    ]);
    let schema = IcebergSchema::builder()
        .with_fields([
            member(1, "id", Long),
            NestedField::optional(2, "buyer", buyer).into(),
            NestedField::optional(
                6,
                "items",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    7,
                    item(8),
                    false,
                )))),
            )
            .into(),
            NestedField::optional(
                9,
                "by_code",
                Type::Map(MapType::new(
                    Arc::new(NestedField::map_key_element(10, Int.into())),
                    Arc::new(NestedField::map_value_element(11, item(12), false)),
                )),
            )
            .into(),
        ])
        .build()
        .unwrap();
    let table = versioned_table_handle(&schema, false, TupleDomain::all(), 3);
    let mut cols = projected(&schema, &[9, 2, 6]);
    for i in [13, 5, 4, 14] {
        cols.push(cols[1].dereference(&[i]).unwrap());
    }
    let h = fixture("nested");
    let filtered = build_split(
        &h.file_name,
        SplitOptions {
            deletes: vec![super::deletes::key::<parquet::data_type::Int64Type>(
                &h,
                1,
                "int64 original",
                12,
            )],
            ..whole(&h)
        },
    );
    let mut visible = h.page_source(&filtered, &table, &cols).unwrap();
    let mut ids = Vec::new();
    while let Some(page) = visible.next_page().unwrap() {
        let (_, data) = page.into_columns().unwrap();
        let buyer = data[1].as_struct();
        assert_eq!(buyer.null_count(), 0);
        ids.extend(buyer.column(1).as_primitive::<Int64Type>().iter());
    }
    assert_eq!(ids, [Some(42), Some(43), Some(42)]);
    let split = build_split(&h.file_name, whole(&h));
    let mut scan = h.page_source(&split, &table, &cols).unwrap();
    let arrays = drain_columns(&mut scan, cols.len());
    let buyer = arrays[1].as_struct();
    assert_eq!(
        buyer.column_names(),
        ["display_name", "id", "tier", "joined", "name"]
    );
    assert!(buyer.is_null(1));
    assert_eq!(buyer.column(1).as_primitive::<Int64Type>().value(0), 42);
    assert_eq!(
        arrays[3]
            .as_primitive::<Int32Type>()
            .iter()
            .collect::<Vec<_>>(),
        [Some(1), None, Some(1), Some(1)]
    );
    assert_eq!(
        ticks(&arrays[4], Timestamp),
        [
            Some(-86_400_000_000),
            None,
            None,
            Some(1_709_164_800_000_000)
        ]
    );
    assert_eq!(
        arrays[5].as_string_view().iter().collect::<Vec<_>>(),
        [Some("Lin"), None, None, Some("Lin")]
    );
    assert_eq!(arrays[6].null_count(), 4);
    let items = arrays[2].as_list::<i32>();
    assert!(items.is_null(2));
    assert_eq!(items.value_offsets(), &[0, 3, 3, 3, 4]);
    assert!(items.values().is_null(1));
    assert_eq!(
        items
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<Int64Type>()
            .value(2),
        3
    );
    let map = arrays[0].as_map();
    assert!(map.is_null(1));
    assert_eq!(map.value_offsets(), &[0, 2, 2, 2, 3]);
    assert_eq!(map.keys().as_primitive::<Int32Type>().values(), &[4, 1, 4]);
    assert!(map.values().is_null(1));
    assert_eq!(
        map.values()
            .as_struct()
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0),
        8
    );
}

#[test]
fn sibling_projection_checks_binary_streams_and_preserves_leaf_timestamp_units() {
    use PrimitiveType::*;
    let buyer = record(vec![
        member(3, "number", Int),
        member(4, "local", Timestamp),
        member(5, "instant", TimestamptzNs),
        member(6, "fixed", Fixed(16)),
        member(7, "uuid", Uuid),
    ]);
    let schema = IcebergSchema::builder()
        .with_fields([
            member(1, "id", Long),
            NestedField::optional(2, "buyer", buyer).into(),
        ])
        .build()
        .unwrap();
    let table = versioned_table_handle(&schema, false, TupleDomain::all(), 3);
    let buyer = projected(&schema, &[2]).remove(0);
    let mut cols = vec![buyer.clone()];
    for i in 3..=7 {
        cols.push(buyer.dereference(&[i]).unwrap());
    }
    for encoding in 0..4 {
        let h = fixture(&format!("nested_{encoding}"));
        let split = build_split(&h.file_name, whole(&h));
        let mut scan = h
            .page_source(&split, &table, &projected(&schema, &[1]))
            .unwrap();
        assert_eq!(drain_i64_columns(&mut scan, 1)[0], [11, 12, 13, 14]);
        if encoding % 2 == 1 {
            for selected in [&cols[..1], &cols[1..2]] {
                let mut scan = h.page_source(&split, &table, selected).unwrap();
                let err = scan.next_page().unwrap_err();
                assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
                assert!(err.message().contains("incompatible encoding"), "{err}");
            }
            continue;
        }
        let mut scan = h.page_source(&split, &table, &cols).unwrap();
        let arrays = drain_columns(&mut scan, cols.len());
        assert!(arrays.iter().all(|a| a.is_null(1)));
        assert_eq!(
            ticks(&arrays[2], Timestamp),
            [
                Some(-1_999_999),
                None,
                Some(0),
                Some(10_413_792_000_123_456)
            ]
        );
        assert_eq!(
            ticks(&arrays[3], TimestamptzNs),
            [Some(-1_999_999_000), None, Some(1), Some(1_000_000_500)]
        );
        let bytes = (128..144u8).collect::<Vec<_>>();
        assert_eq!(arrays[4].as_binary_view().value(0), bytes);
        assert_eq!(
            arrays[5]
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap()
                .value(0),
            bytes
        );
    }
}
