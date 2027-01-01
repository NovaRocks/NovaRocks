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

use super::super::IcebergSessionProperties;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V, ConnectorSessionDefaults,
};
use novarocks_connector_types::{
    CatalogName, ConnectorMaintenanceDuration, ConnectorName, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use novarocks_query::sql::session::registry::{
    CatalogPropertyIdentity, SessionPropertyInputs, SessionPropertyRegistry, SessionPropertyValue,
};

pub(super) fn catalog_defaults(incremental_refresh: bool) -> ConnectorSessionDefaults {
    [
        ("max_partitions_per_writer", D::Public(V::Integer(30))),
        (
            "parquet_max_read_block_row_count",
            D::Public(V::Integer(512)),
        ),
        ("parquet_max_read_block_size", D::Public(V::DataSize(0))),
        ("parquet_use_column_index", D::ExecutionNode),
        ("statistics_enabled", D::Public(V::Boolean(true))),
        (
            "collect_extended_statistics_on_write",
            D::Public(V::Boolean(true)),
        ),
        (
            "incremental_refresh_enabled",
            D::Public(V::Boolean(incremental_refresh)),
        ),
        (
            "expire_snapshots_min_retention",
            D::Public(V::Duration(
                ConnectorMaintenanceDuration::parse("168h").unwrap(),
            )),
        ),
        (
            "remove_orphan_files_min_retention",
            D::Public(V::Duration(ConnectorMaintenanceDuration::SEVEN_DAYS)),
        ),
        (
            "dynamic_filtering_wait_timeout",
            D::Public(V::Duration(
                ConnectorMaintenanceDuration::parse("1s").unwrap(),
            )),
        ),
    ]
    .into_iter()
    .collect()
}

#[test]
fn open_partition_override_can_only_lower_the_catalog_limit() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
        IcebergSessionProperties(connector.clone()),
    )])
    .unwrap();
    let metadata = registry
        .bind_catalog_with_defaults(
            "lake",
            CatalogPropertyIdentity {
                source_entry_id: Default::default(),
                control_runtime_id:
                    novarocks_connector_types::testkit::connector_control_runtime_id(),
                catalog_name: CatalogName::parse("lake").unwrap(),
                binding_key: LocalConnectorBindingKey {
                    catalog_name: CatalogName::parse("lake").unwrap(),
                    incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
                },
                connector_name: connector,
                generation: 1,
            },
            &catalog_defaults(true),
        )
        .unwrap();
    let property = "max_partitions_per_writer";
    assert_eq!(
        metadata.lookup(property).unwrap().default_value(),
        Some(&SessionPropertyValue::Integer(30))
    );
    assert_eq!(
        metadata
            .prepare_header("lake", property, "6")
            .unwrap()
            .value(),
        &SessionPropertyValue::Integer(6)
    );
    assert!(metadata.prepare_header("lake", property, "31").is_err());
    assert!(metadata.prepare_header("lake", property, "0").is_err());
    let expire = "expire_snapshots_min_retention";
    let orphan = "remove_orphan_files_min_retention";
    assert_eq!(
        metadata.lookup(expire).unwrap().default_value(),
        Some(&SessionPropertyValue::Varchar("168.00h".into())),
    );
    assert_eq!(
        metadata.lookup(orphan).unwrap().default_value(),
        Some(&SessionPropertyValue::Varchar("7.00d".into())),
    );
    assert_eq!(
        metadata
            .prepare_header("lake", orphan, "0s")
            .unwrap()
            .value(),
        &SessionPropertyValue::Varchar("0s".into()),
    );
    assert!(metadata.prepare_header("lake", expire, "-7d").is_err());
    let rows = "parquet_max_read_block_row_count";
    let bytes = "parquet_max_read_block_size";
    assert_eq!(
        metadata.lookup(rows).unwrap().default_value(),
        Some(&SessionPropertyValue::Integer(512)),
    );
    assert_eq!(
        metadata.lookup(bytes).unwrap().default_value(),
        Some(&SessionPropertyValue::Varchar("0B".into())),
    );
    assert!(metadata.prepare_header("lake", rows, "127").is_err());
    assert!(metadata.prepare_header("lake", bytes, "16MB").is_ok());
}

#[test]
fn typed_catalog_defaults_preserve_private_limits_and_node_local_page_index() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
        IcebergSessionProperties(connector.clone()),
    )])
    .unwrap();
    let catalog_name = CatalogName::parse("lake").unwrap();
    let binding_key = LocalConnectorBindingKey {
        catalog_name: catalog_name.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
    };
    let mut defaults = catalog_defaults(true);
    defaults.insert("max_partitions_per_writer", D::Private(V::Integer(31)));
    defaults.insert(
        "parquet_max_read_block_size",
        D::Private(V::DataSize(19 << 20)),
    );
    let metadata = Arc::new(
        registry
            .bind_catalog_with_defaults(
                "lake",
                CatalogPropertyIdentity {
                    source_entry_id: Default::default(),
                    control_runtime_id:
                        novarocks_connector_types::testkit::connector_control_runtime_id(),
                    catalog_name,
                    binding_key,
                    connector_name: connector,
                    generation: 1,
                },
                &defaults,
            )
            .unwrap(),
    );
    let rows = registry
        .visible_metadata(&SessionPropertyInputs::default(), &[Arc::clone(&metadata)])
        .unwrap();
    for property in [
        "max_partitions_per_writer",
        "parquet_max_read_block_size",
        "parquet_use_column_index",
    ] {
        let row = rows
            .iter()
            .find(|row| row.name == format!("lake.{property}"))
            .unwrap();
        assert_eq!(row.default, None, "{property}");
        assert_eq!(row.value, None, "{property}");
    }
    let error = metadata
        .prepare_header("lake", "max_partitions_per_writer", "32")
        .unwrap_err();
    assert!(error.to_string().contains("configured catalog limit"));
    assert!(!error.to_string().contains("31"));
    let writer = metadata
        .prepare_header("lake", "max_partitions_per_writer", "31")
        .unwrap();
    let index = metadata
        .prepare_header("lake", "parquet_use_column_index", "FALSE")
        .unwrap();
    let mut inputs = SessionPropertyInputs::default();
    inputs.insert(writer);
    inputs.insert(index);
    let rows = registry.visible_metadata(&inputs, &[metadata]).unwrap();
    let row = rows
        .iter()
        .find(|row| row.name == "lake.parquet_use_column_index")
        .unwrap();
    assert_eq!(row.default, None);
    assert_eq!(row.value.as_deref(), Some("FALSE"));
    assert!(row.description.contains("execution node"));
}

#[test]
fn dynamic_filter_wait_is_declared_from_each_catalog_default() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
        IcebergSessionProperties(connector.clone()),
    )])
    .unwrap();
    let property = "dynamic_filtering_wait_timeout";
    let bind = |catalog: &str, default| {
        let catalog_name = CatalogName::parse(catalog).unwrap();
        let mut defaults = catalog_defaults(true);
        defaults.insert(property, default);
        Arc::new(
            registry
                .bind_catalog_with_defaults(
                    catalog,
                    CatalogPropertyIdentity {
                        source_entry_id: Default::default(),
                        control_runtime_id:
                            novarocks_connector_types::testkit::connector_control_runtime_id(),
                        catalog_name: catalog_name.clone(),
                        binding_key: LocalConnectorBindingKey {
                            catalog_name,
                            incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
                        },
                        connector_name: connector.clone(),
                        generation: 1,
                    },
                    &defaults,
                )
                .unwrap(),
        )
    };
    let wait = |text| V::Duration(ConnectorMaintenanceDuration::parse(text).unwrap());
    let lake = bind("lake", D::Public(wait("1s")));
    let archive = bind("archive", D::Private(wait("7s")));
    assert_eq!(
        lake.lookup(property).unwrap().default_value(),
        Some(&SessionPropertyValue::Varchar("1.00s".into())),
    );
    assert_eq!(archive.lookup(property).unwrap().default_value(), None);

    let mut inputs = SessionPropertyInputs::default();
    inputs.insert(lake.prepare_header("lake", property, "2.5s").unwrap());
    let rows = registry
        .visible_metadata(&inputs, &[Arc::clone(&lake), Arc::clone(&archive)])
        .unwrap();
    let shown = |catalog: &str| {
        let name = format!("{catalog}.{property}");
        let mut found = rows.iter().filter(|row| row.name == name);
        let row = found.next().unwrap();
        assert!(found.next().is_none(), "{name} is declared once");
        (row.value.as_deref(), row.default.as_deref())
    };
    assert_eq!(shown("lake"), (Some("2.5s"), Some("1.00s")));
    assert_eq!(shown("archive"), (None, None));

    for valid in ["0s", "500us", "20s", "1h"] {
        assert!(
            lake.prepare_header("lake", property, valid).is_ok(),
            "{valid}"
        );
    }
    for invalid in ["-1s", "1", "nonsense", "1e25d"] {
        assert!(
            lake.prepare_header("lake", property, invalid).is_err(),
            "{invalid}"
        );
    }
}
