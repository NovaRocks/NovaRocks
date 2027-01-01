// SPDX-License-Identifier: Apache-2.0

//! Inspect the ordinary-table decision before column loading or file access.
use super::*;
use std::collections::BTreeMap;
fn physical(name: &str, parameters: &[(&str, &str)]) -> Table {
    Table {
        name: name.to_owned(),
        database: "sales".into(),
        catalog: None,
        table_type: Some("EXTERNAL_TABLE".into()),
        parameters: Some(
            parameters
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<BTreeMap<_, _>>(),
        ),
        owner: None,
        owner_type: None,
        storage: None,
        partition_keys: None,
        original_view: None,
        expanded_view: None,
        temporary: None,
        write_id: None,
        access_type: None,
        required_read_capabilities: None,
    }
}
#[test]
fn a_physical_system_name_never_binds_as_an_ordinary_table() {
    for name in ["orders$partitions", "refunds$properties", "A$B$PROPERTIES"] {
        let e = ordinary(&physical(name, &[("PROTECT_MODE", "OFFLINE")])).unwrap_err();
        assert_eq!(e.kind(), Kind::CorruptData);
        assert!(e.message().contains("HIVE_INVALID_METADATA"));
        let foreign = ordinary(&physical(name, &[("table_type", "Iceberg")])).unwrap_err();
        assert!(foreign.message().contains("Iceberg"));
    }
    for name in ["$partitions", "$properties", "foo$properties1", "orders"] {
        ordinary(&physical(
            name,
            &[
                ("PROTECT_MODE", "READ_ONLY"),
                ("object_not_readable", "blocked"),
            ],
        ))
        .unwrap();
    }
}
#[test]
fn definition_failures_and_scan_restrictions_have_distinct_stages() {
    for (k, v, detail) in [
        ("PROTECT_MODE", "read_only,offline", "OFFLINE"),
        ("presto_offline", "hold", "OFFLINE"),
        ("transactional", "TRUE", "Transactional"),
        ("spark.sql.sources.provider", "DELTA", "Delta Lake"),
    ] {
        assert!(
            ordinary(&physical("orders", &[(k, v)]))
                .unwrap_err()
                .message()
                .contains(detail)
        );
    }
    let mut view = physical("v", &[]);
    view.table_type = Some("VIRTUAL_VIEW".into());
    assert!(ordinary(&view).unwrap_err().message().contains("view"));
}
