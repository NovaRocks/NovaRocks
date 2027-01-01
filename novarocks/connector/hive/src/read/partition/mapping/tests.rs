// SPDX-License-Identifier: Apache-2.0

//! Assert which intermediate types the FE freezes, before any file is opened.
use super::*;
use Scalar::*;

fn field(name: &str, ty: &str) -> Field {
    Field {
        name: Some(name.into()),
        hive_type: Some(ty.into()),
        comment: None,
    }
}
#[test]
fn only_referenced_columns_use_the_selected_mapping() {
    let partition = [
        field("extra", "void"),
        field("other", "smallint"),
        field("AMOUNT", "int"),
        field("label", "timestamp"),
    ];
    let target = |name: &str, ordinal, ty| FieldRead {
        paths: Vec::new(),
        name: name.into(),
        ordinal,
        ty: PhysicalType::File(HiveType::Scalar(ty)),
    };
    let columns = [target("amount", 1, Bigint), target("added", 4, Date)];
    assert_eq!(
        sources(&columns, &partition, true).unwrap(),
        BTreeMap::from([(1, HiveType::Scalar(Integer))])
    );
    assert_eq!(
        sources(&columns, &partition, false).unwrap(),
        BTreeMap::from([(1, HiveType::Scalar(Smallint))])
    );
    assert!(sources(&[target("label", 3, Boolean)], &partition, true).is_err());
    assert_eq!(
        sources(&[target("label", 3, String)], &partition, true).unwrap()[&3],
        HiveType::Scalar(Timestamp(9))
    );
}
#[test]
fn partition_conversions_are_directional() {
    for (source, target) in [
        (String, Boolean),
        (Varchar(1), Date),
        (Char(3), String),
        (Boolean, Varchar(2)),
        (Timestamp(9), Date),
        (Binary, String),
        (Double, Float),
        (Integer, Decimal(9, 1)),
        (Decimal(15, 3), Tinyint),
    ] {
        assert!(allowed(source, target));
    }
    for (source, target) in [
        (String, Decimal(12, 2)),
        (Decimal(12, 2), Boolean),
        (Char(3), Date),
        (Bigint, Integer),
        (Tinyint, Float),
        (Binary, Char(4)),
        (Date, Timestamp(3)),
    ] {
        assert!(!allowed(source, target));
    }
}

#[test]
fn common_struct_positions_are_checked_before_file_projection() {
    let parse = |raw| HiveType::parse(raw, "MICROSECONDS").unwrap().unwrap();
    let target =
        "struct<id:bigint,events:array<map<bigint,struct<at:timestamp,flag:boolean>>>,city:string>";
    let column = FieldRead {
        name: "customer".into(),
        paths: vec![vec![0]],
        ordinal: 2,
        ty: PhysicalType::File(parse(target)),
    };
    let check = |raw| {
        sources(
            std::slice::from_ref(&column),
            &[field("customer", raw)],
            true,
        )
    };
    let prior = "struct<ID:int,events:array<map<int,struct<at:timestamp>>>>";
    assert_eq!(check(prior).unwrap()[&2], parse(prior));
    assert!(check(target).unwrap().is_empty());
    for bad in [
        "struct<uid:int>",
        "struct<events:int,id:int>",
        "struct<id:int,events:array<map<int,struct<time:timestamp>>>>",
        "struct<id:int,events:array<map<date,struct<at:timestamp>>>>",
    ] {
        assert!(check(bad).is_err(), "{bad}");
    }
}
