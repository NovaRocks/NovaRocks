// SPDX-License-Identifier: Apache-2.0

//! These are Dremel positions, independent of an Arrow writer.
use super::*;
use arrow_array::{Array, Int64Array, ListArray, MapArray, StructArray};
use novarocks_fs::{ParquetLeafBatch, ParquetLeafColumn, ParquetLeafValues as Values};
use parquet::schema::parser::parse_message_type;

fn bind(message: &str, from: &str, to: &str, paths: &[&[usize]]) -> (Node, Vec<usize>) {
    let schema = SchemaDescriptor::new(Arc::new(parse_message_type(message).unwrap()));
    let mut binding = Binding {
        schema: &schema,
        leaves: BTreeSet::new(),
    };
    let ty = |raw| HiveType::parse(raw, "NANOSECONDS").unwrap().unwrap();
    let target = ty(to);
    let node = binding
        .bind(
            &Branch::roots(&schema)[0],
            &ty(from),
            &target,
            paths,
            &target.layout().unwrap(),
        )
        .unwrap();
    (node, binding.leaves.into_iter().collect())
}

fn ints(values: &[i32], defs: &[i16], reps: &[i16]) -> ParquetLeafColumn {
    ParquetLeafColumn {
        values: Values::Int32(values.to_vec()),
        definitions: defs.to_vec(),
        repetitions: reps.to_vec(),
    }
}

#[test]
fn null_parent_and_present_null_id_are_different() {
    let file = "message roots {optional group customer { optional int32 ID; }}";
    let old = "struct<id:int>";
    let current = "struct<id:bigint,city:string>";
    let city = "struct<city:string>";
    let (root, leaves) = bind(file, old, current, &[]);
    assert_eq!(leaves, [0]);
    let batch = ParquetLeafBatch {
        first_row: 11,
        rows: 3,
        columns: vec![ints(&[7], &[0, 2, 1], &[])],
    };
    let array = root.array(&batch, &leaves, temporal::Zone::UTC).unwrap();
    let rows = array.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(rows.null_count(), 1);
    assert!(rows.is_null(0));
    assert_eq!(
        rows.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap(),
        &Int64Array::from(vec![None, Some(7), None])
    );
    assert_eq!(rows.column(1).null_count(), 3);
    for (from, to, paths, n) in [(old, current, &[&[1][..]][..], 3), (city, city, &[][..], 2)] {
        let (root, leaves) = bind(file, from, to, paths);
        assert!(leaves.is_empty());
        let batch = ParquetLeafBatch {
            first_row: 0,
            rows: n,
            columns: vec![],
        };
        let rows = root.array(&batch, &leaves, temporal::Zone::UTC).unwrap();
        assert_eq!(rows.null_count(), n);
    }
}

#[test]
fn repeated_map_values_preserve_empty_and_null_elements() {
    let file = "message t { optional group m (MAP) { repeated group key_value {
        required int32 key; optional group value (LIST) { repeated group list { optional int32 element; } }
    } } }";
    let (root, leaves) = bind(
        file,
        "map<int,array<int>>",
        "map<bigint,array<bigint>>",
        &[],
    );
    assert_eq!(leaves, [0, 1]);
    // NULL, {}, {1: NULL, 2: [], 3: [NULL,8,9]}, {4: [10]}
    let batch = ParquetLeafBatch {
        first_row: 0,
        rows: 4,
        columns: vec![
            ints(&[1, 2, 3, 4], &[0, 1, 2, 2, 2, 2], &[0, 0, 0, 1, 1, 0]),
            ints(
                &[8, 9, 10],
                &[0, 1, 2, 3, 4, 5, 5, 5],
                &[0, 0, 0, 1, 1, 2, 2, 0],
            ),
        ],
    };
    let result = root.array(&batch, &leaves, temporal::Zone::UTC).unwrap();
    let maps = result.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(maps.value_offsets(), [0, 0, 0, 3, 4]);
    assert!(maps.is_null(0) && maps.is_valid(1));
    assert_eq!(
        maps.keys()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        [1, 2, 3, 4]
    );
    let lists = maps.values().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(lists.value_offsets(), [0, 0, 0, 3, 4]);
    assert!(lists.is_null(0) && lists.is_valid(1));
    assert_eq!(
        lists
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap(),
        &Int64Array::from(vec![None, Some(8), Some(9), Some(10)])
    );
}

#[test]
fn optional_map_keys_cannot_silently_disappear() {
    let (root, leaves) = bind(
        "message t { required group m (MAP) { repeated group key_value {optional int32 key;required int32 value;} } }",
        "map<int,int>",
        "map<int,int>",
        &[],
    );
    let batch = ParquetLeafBatch {
        first_row: 0,
        rows: 1,
        columns: vec![ints(&[], &[1], &[0]), ints(&[8], &[1], &[0])],
    };
    assert!(root.array(&batch, &leaves, temporal::Zone::UTC).is_err());
}
