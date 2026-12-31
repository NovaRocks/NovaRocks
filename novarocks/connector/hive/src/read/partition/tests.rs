// SPDX-License-Identifier: Apache-2.0

//! Inspect the candidate before loading partition details, and the actual row
//! value after loading them. Neither side can reconstruct the other's input.
use super::*;
use novarocks_connector_types::{ConnectorValue as Value, Domain, TupleDomain};

fn plan(ty: KeyType) -> Plan {
    Plan {
        schema: "sales".into(),
        table: "orders".into(),
        data: vec![],
        keys: vec![FieldRead {
            name: "p".into(),
            ordinal: 0,
            ty: PhysicalType::Partition(ty),
        }],
    }
}
fn equals(v: Value) -> Constraint<Key> {
    Constraint::of_summary(
        TupleDomain::with_column_domains(BTreeMap::from([(
            Key([7; 16], Some(0)),
            Domain::single_value(v).unwrap(),
        )]))
        .unwrap(),
    )
}

#[test]
fn name_pruning_preserves_equivalent_spellings_and_decodes_each_segment_once() {
    let numbers = plan(KeyType::Integer);
    let seven = equals(Value::Integer(7));
    for name in ["p=007", "p=7", "p=+7"] {
        assert!(numbers.matches(name, [7; 16], &seven).unwrap());
    }
    for name in ["p=8", "p=", "p=__HIVE_DEFAULT_PARTITION__"] {
        assert!(!numbers.matches(name, [7; 16], &seven).unwrap());
    }
    for name in ["p=n", "p=7/q=7", "p", "p=2147483648"] {
        assert!(numbers.matches(name, [7; 16], &seven).is_err());
    }
    let text = plan(KeyType::String);
    for (name, want) in [
        ("p=abc%2F%E9%3D%25%252F+雪", "abc/é=%%2F+雪"),
        ("p=", ""),
        ("p=%", "%"),
    ] {
        assert!(
            text.matches(name, [7; 16], &equals(Value::Varchar(want.into())))
                .unwrap()
        );
    }
}

#[test]
fn only_candidate_integers_treat_an_empty_value_as_zero() {
    assert_eq!(
        KeyType::Bigint.candidate("").unwrap(),
        Some(Value::BigInt(0))
    );
    assert!(KeyType::Bigint.prefill("").is_err());
    assert_eq!(
        KeyType::String.candidate(r"\N").unwrap(),
        Some(Value::Varchar(r"\N".into()))
    );
    for raw in [r"\N", "__HIVE_DEFAULT_PARTITION__"] {
        let values = KeyType::String.prefill(raw).unwrap().repeat(3).unwrap();
        assert_eq!(values.null_count(), 3);
    }
    assert_eq!(
        KeyType::String
            .prefill("")
            .unwrap()
            .repeat(3)
            .unwrap()
            .null_count(),
        0
    );
    for value in ["2026-1-1", "2026-01-01 00:00:00.000"] {
        assert_eq!(
            KeyType::Date.candidate(value).unwrap(),
            Some(Value::Date(20454))
        );
    }
    for value in ["", "2025-02-29", "2026-01-01 00:01"] {
        assert!(KeyType::Date.candidate(value).is_err());
    }
}

#[test]
fn partition_markers_do_not_confuse_read_only_with_offline() {
    for (key, value, off, denied) in [
        ("PROTECT_MODE", "READ_ONLY", false, false),
        ("PROTECT_MODE", "READ_ONLY,OFFLINE", true, false),
        ("presto_offline", "rolling", true, false),
        ("object_not_readable", "hold", false, true),
        ("object_not_readable", "", false, false),
    ] {
        let props = Parameters::from([(key.into(), value.into())]);
        assert_eq!(offline(Some(&props)), off);
        assert_eq!(blocked(Some(&props)), denied);
    }
}
