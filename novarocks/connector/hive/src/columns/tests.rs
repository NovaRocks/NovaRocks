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
        let timestamp =
            |n| ValueKind::Temporal(TemporalType::Timestamp(TemporalPrecision::new(n).unwrap()));
        assert_eq!(columns[1].ty.kind().unwrap(), timestamp(digits));
        assert_eq!(columns[2].ty.kind().unwrap(), timestamp(3));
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
