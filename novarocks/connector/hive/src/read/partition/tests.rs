// SPDX-License-Identifier: Apache-2.0

//! Inspect the candidate before loading partition details, and the actual row
//! value after loading them. Neither side can reconstruct the other's input.
use super::*;
use novarocks_connector_types::{ConnectorValue as Value, Domain, TupleDomain};

pub(super) fn plan(ty: KeyType) -> Plan {
    Plan {
        line_settings: Default::default(),
        schema: "sales".into(),
        table: "orders".into(),
        partition_names: true,
        keys: vec![FieldRead {
            paths: Vec::new(),
            name: "p".into(),
            ordinal: 0,
            ty: PhysicalType::Partition(ty),
        }],
    }
}
fn equals(v: Value) -> TupleDomain<String> {
    TupleDomain::with_column_domains(BTreeMap::from([(
        "p".into(),
        Domain::single_value(v).unwrap(),
    )]))
    .unwrap()
}

#[test]
fn name_pruning_preserves_equivalent_spellings_and_decodes_each_segment_once() {
    let numbers = plan(KeyType::Integer);
    let seven = equals(Value::Integer(7));
    for name in ["p=007", "p=7", "p=+7"] {
        assert!(numbers.matching(name, &seven).unwrap().is_some());
    }
    for name in ["p=8", "p=", "p=__HIVE_DEFAULT_PARTITION__"] {
        assert!(!numbers.matching(name, &seven).unwrap().is_some());
    }
    for name in ["p=n", "p=7/q=7", "p", "p=2147483648"] {
        assert!(numbers.matching(name, &seven).is_err());
    }
    let text = plan(KeyType::String);
    for (name, want) in [
        ("p=abc%2F%E9%3D%25%252F+雪", "abc/é=%%2F+雪"),
        ("p=", ""),
        ("p=%", "%"),
    ] {
        assert!(
            text.matching(name, &equals(Value::Varchar(want.into())))
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn candidate_and_prefilled_values_use_distinct_null_rules() {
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

#[test]
fn batch_growth_uses_candidate_count_even_when_every_name_is_filtered_out() {
    let plan = plan(KeyType::Integer);
    let stop = FileCancellation::new();
    let names = (1..=351).map(|n| Ok(format!("p={n}")));
    let mut windows = batches(names, 10, 100, &stop);
    let domain = equals(Value::Integer(24));
    let first = windows.next().unwrap().unwrap();
    assert_eq!(first.len(), 10);
    assert!(plan.filter_batch(first, &domain, &stop).unwrap().is_empty());
    let second = windows.next().unwrap().unwrap();
    assert_eq!(second.len(), 20);
    assert_eq!(plan.filter_batch(second, &domain, &stop).unwrap(), ["p=24"]);
    assert_eq!(
        windows.map(|w| w.unwrap().len()).collect::<Vec<_>>(),
        [40, 80, 100, 100, 1]
    );
    let names = (1..=6).map(|n| Ok(format!("p={n}")));
    assert_eq!(
        batches(names, 3, 2, &stop)
            .map(|w| w.unwrap().len())
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
}

#[test]
fn declared_partition_values_preserve_exact_scale_width_and_millis() {
    let decimal = KeyType::Decimal(5, 2);
    for raw in ["-12.340BD", "-1234E-2", "-12.34"] {
        assert_eq!(
            decimal.candidate(raw).unwrap(),
            Some(Value::Decimal {
                precision: 5,
                scale: 2,
                unscaled: -1234
            })
        );
    }
    for raw in ["1000", "0.001", "1e1000", "1e-30", "-."] {
        assert!(decimal.candidate(raw).is_err());
    }
    assert!(KeyType::Tinyint.candidate("128").is_err());
    assert!(KeyType::Varchar(1).candidate("雪山").is_err());
    assert_eq!(
        KeyType::Char(1).candidate("雪  ").unwrap(),
        Some(Value::Varchar("雪".into()))
    );
    let key = KeyType::bind("timestamp").unwrap();
    let raw = "1969-12-31 23:59:59.999999999";
    let column = key.prefill(raw).unwrap().repeat(2).unwrap();
    assert_eq!(
        column
            .as_any()
            .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
            .unwrap()
            .values(),
        &[-1000, -1000]
    );
    assert!(matches!(
        key.candidate(raw).unwrap(),
        Some(Value::Temporal { .. })
    ));
}
