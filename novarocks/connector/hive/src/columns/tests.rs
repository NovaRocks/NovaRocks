// SPDX-License-Identifier: Apache-2.0

//! Inspect the private file and partition type mapping before Arrow layout.
use super::*;
fn field(name: &str, ty: &str) -> Field {
    Field {
        name: Some(name.into()),
        hive_type: Some(ty.into()),
        comment: None,
    }
}
#[test]
fn partition_time_is_independent_of_data_precision() {
    for (unit, digits) in [("MILLISECONDS", 3), ("MICROSECONDS", 6), ("NANOSECONDS", 9)] {
        let columns = bind(
            &[field("Ref", "bigint"), field("created", "timestamp")],
            &[field("ds", "timestamp")],
            unit,
        )
        .unwrap();
        assert_eq!(
            columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["ref", "created", "ds"]
        );
        let timestamp = |n| HiveType::Scalar(Scalar::Timestamp(n));
        assert_eq!(columns[1].ty, timestamp(digits));
        assert_eq!(columns[2].ty, timestamp(3));
    }
}
#[test]
fn foreign_types_and_invalid_definitions_never_become_strings() {
    let bind = |file: &[Field], keys: &[Field]| bind(file, keys, "MILLISECONDS");
    assert!(
        bind(
            &[field("gone", "void"), field("kept", "decimal(38,2)")],
            &[]
        )
        .unwrap()
        .len()
            == 1
    );
    assert!(bind(&[], &[field("bad", "void")]).is_err());
    assert!(bind(&[field("day", "int")], &[field("DAY", "date")]).is_err());
    for ty in [
        "varchar(65536)",
        "decimal(2,3)",
        "char(0)",
        "decimal(39,0)",
        "stringjunk",
        "",
    ] {
        assert!(bind(&[field("bad", ty)], &[]).is_err(), "{ty}");
    }
}

#[test]
fn nested_annotations_survive_both_schema_authors() {
    let parse = |raw| HiveType::parse(raw, "NANOSECONDS");
    let row =
        parse("struct<Id:bigint, events:array<map<string,struct<ts:timestamp,n:decimal(20, 4)>>>>")
            .unwrap()
            .unwrap();
    let mut request = |_| Ok(());
    let mut work = |_| Ok(());
    let mut creation = Creation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut work,
    );
    let (layout, _) = row.typed(&mut creation).unwrap();
    assert_eq!(layout, row.layout().unwrap());
    let DataType::Struct(fields) = layout else {
        panic!()
    };
    assert_eq!(fields[0].name(), "id");
    for raw in [
        "struct<>",
        "struct<a:int,A:bigint>",
        "array<int,boolean>",
        "struct<x:array<int>",
        "map<string>",
        "map<string,int>junk",
    ] {
        assert!(parse(raw).is_err(), "{raw}");
    }
    assert!(bind(&[], &[field("day", "array<int>")], "NANOSECONDS").is_err());
}
