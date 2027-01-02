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

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

use novarocks_connector_api::connector::{
    ConnectorControlRoleBinding, ConnectorExecutionRoleBinding, ConnectorMaterializationError,
    MaterializationContext, NormalizedCatalogProperties,
};
use novarocks_connector_types::CatalogProperties;

use super::*;

mod iceberg_session_properties;

#[test]
fn sealed_fe_catalog_registry_keeps_connector_properties_separate() {
    use novarocks_connector_types::{
        CatalogName, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };
    use novarocks_mv::session_properties::INCREMENTAL_REFRESH_ENABLED;
    use novarocks_query::sql::session::registry::{
        CatalogPropertyIdentity, SessionPropertyError, SessionPropertyType, SessionPropertyValue,
    };

    let registry = ConnectorManifest::seal()
        .unwrap()
        .compose_configured_session_property_registry(
            SessionPropertyBaseline::new(
                novarocks_config_value::parse_duration("100d").unwrap(),
                10,
                true,
            )
            .unwrap(),
        )
        .unwrap();
    let identity = |catalog, connector| {
        let catalog_name = CatalogName::parse(catalog).unwrap();
        CatalogPropertyIdentity {
            source_entry_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
            control_runtime_id: novarocks_connector_types::testkit::connector_control_runtime_id(),
            binding_key: LocalConnectorBindingKey {
                catalog_name: catalog_name.clone(),
                incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
            },
            catalog_name,
            connector_name: ConnectorName::parse(connector).unwrap(),
            generation: 1,
        }
    };
    let defaults = iceberg_session_properties::catalog_defaults(false);
    let iceberg = registry
        .bind_catalog_with_defaults("lake", identity("lake", "iceberg"), &defaults)
        .unwrap();
    let observation: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../tools/trino-config-inventory/trino_484_session_reference.json"
    )))
    .unwrap();
    let expected = observation["profiles"]["iceberg"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["name"].as_str().unwrap(),
                row["sql_type"].as_str().unwrap(),
                row["hidden"].as_bool().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let actual = iceberg
        .declarations()
        .map(|declaration| {
            (
                declaration.name(),
                declaration.value_type().sql_name(),
                declaration.hidden(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    for name in ["statistics_enabled", "collect_extended_statistics_on_write"] {
        let property = iceberg.lookup(name).unwrap();
        assert_eq!(
            property.default_value(),
            Some(&SessionPropertyValue::Boolean(true))
        );
        assert_eq!(
            iceberg
                .prepare_header("lake", name, "false")
                .unwrap()
                .value(),
            &SessionPropertyValue::Boolean(false)
        );
    }
    let property = iceberg.lookup(INCREMENTAL_REFRESH_ENABLED).unwrap();
    assert_eq!(property.value_type(), SessionPropertyType::Boolean);
    assert_eq!(
        property.default_value(),
        Some(&SessionPropertyValue::Boolean(false))
    );
    assert!(!property.hidden());
    let header = iceberg
        .prepare_header("lake", INCREMENTAL_REFRESH_ENABLED, "true")
        .unwrap();
    assert_eq!(header.value(), &SessionPropertyValue::Boolean(true));

    use novarocks_connector_api::connector::{
        ConnectorSessionDefault::Public,
        ConnectorSessionDefaultValue::{Boolean, Enum, Integer},
    };
    let mut mysql_defaults = novarocks_mysql::config::Config::parse(
        &BTreeMap::from([
            ("connection-user".into(), "reader".into()),
            ("connection-password".into(), "test".into()),
            ("connection-url".into(), "jdbc:mysql://localhost/".into()),
        ]),
        |_| unreachable!(),
    )
    .unwrap()
    .pushdown
    .defaults();
    mysql_defaults.extend([
        ("non_transactional_insert", Public(Boolean(false))),
        ("non_transactional_merge", Public(Boolean(false))),
        ("write_batch_size", Public(Integer(1000))),
        ("write_parallelism", Public(Integer(8))),
        ("decimal_mapping", Public(Enum("MAP_TO_NUMBER"))),
        ("decimal_default_scale", Public(Integer(0))),
        ("decimal_rounding_mode", Public(Enum("UNNECESSARY"))),
        ("unsupported_type_handling", Public(Enum("IGNORE"))),
    ]);
    let mysql = registry
        .bind_catalog_with_defaults("shop", identity("shop", "mysql"), &mysql_defaults)
        .unwrap();
    assert_eq!(mysql.declarations().count(), 18);
    for name in ["non_transactional_insert", "non_transactional_merge"] {
        assert_eq!(
            mysql.lookup(name).unwrap().default_value(),
            Some(&SessionPropertyValue::Boolean(false))
        );
        assert_eq!(
            mysql.prepare_header("shop", name, "true").unwrap().value(),
            &SessionPropertyValue::Boolean(true)
        );
        assert!(mysql.prepare_header("shop", name, "bad").is_err());
    }
    assert!(
        mysql
            .prepare_header("shop", "join_pushdown_enabled", "false")
            .is_ok()
    );
    assert!(
        mysql
            .prepare_header("shop", "join_pushdown_strategy", "unknown")
            .is_err()
    );
    assert!(
        mysql
            .prepare_header("shop", "domain_compaction_threshold", "0")
            .is_err()
    );
    assert!(
        mysql
            .prepare_header("shop", "dynamic_filtering_wait_timeout", "1s")
            .is_ok()
    );
    assert!(
        mysql
            .prepare_header("shop", "join_pushdown_automatic_max_table_size", "12MB")
            .is_ok()
    );
    assert!(
        mysql
            .prepare_header("shop", "decimal_mapping", "strict")
            .is_ok()
    );
    assert!(
        mysql
            .prepare_header("shop", "decimal_mapping", "guess")
            .is_err()
    );
    assert!(
        mysql
            .prepare_header("shop", "decimal_default_scale", "39")
            .is_err()
    );
    for (key, valid, invalid) in [
        ("write_batch_size", "10000000", "10000001"),
        ("write_parallelism", "8", "0"),
    ] {
        assert!(mysql.prepare_header("shop", key, valid).is_ok());
        assert!(mysql.prepare_header("shop", key, invalid).is_err());
    }
    assert_eq!(
        mysql.lookup("decimal_mapping").unwrap().default_value(),
        Some(&SessionPropertyValue::Varchar("MAP_TO_NUMBER".into()))
    );
    let hive_inventory: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../tools/trino-config-inventory/hive/trino_484_reference.json"
    )))
    .unwrap();
    let reference = &hive_inventory["sessions"]["timestamp_precision"];
    for (catalog, default) in [("warehouse", "MILLISECONDS"), ("precise", "NANOSECONDS")] {
        let mut settings = std::collections::BTreeMap::from([
            (
                "hive.metastore.uri".into(),
                "thrift://localhost:9083".into(),
            ),
            ("hive.timestamp-precision".into(), default.into()),
        ]);
        settings.insert("hive.ignore-absent-partitions".into(), "true".into());
        let wait = if catalog == "precise" {
            settings.insert("hive.dynamic-filtering.wait-timeout".into(), "135ms".into());
            "135.00ms"
        } else {
            hive_inventory["sessions"]["dynamic_filtering_wait_timeout"]["default"]
                .as_str()
                .unwrap()
        };
        let config = novarocks_hive::properties::Config::parse(&settings, true).unwrap();
        let hive = registry
            .bind_catalog_with_defaults(
                catalog,
                identity(catalog, "hive"),
                &config.session_defaults(),
            )
            .unwrap();
        assert_eq!(hive.declarations().count(), 21);
        for (key, expected) in [
            ("statistics_enabled", SessionPropertyValue::Boolean(true)),
            (
                "partition_statistics_sample_size",
                SessionPropertyValue::Integer(100),
            ),
            (
                "ignore_corrupted_statistics",
                SessionPropertyValue::Boolean(false),
            ),
        ] {
            assert_eq!(hive.lookup(key).unwrap().default_value(), Some(&expected));
        }
        assert_eq!(
            hive.lookup("ignore_absent_partitions")
                .unwrap()
                .default_value(),
            Some(&SessionPropertyValue::Boolean(true))
        );
        assert_eq!(
            hive.lookup("parquet_ignore_statistics")
                .unwrap()
                .default_value(),
            Some(&SessionPropertyValue::Boolean(false))
        );
        for (key, raw, valid) in [
            ("partition_statistics_sample_size", "0", false),
            ("partition_statistics_sample_size", "1", true),
            ("parquet_max_read_block_row_count", "127", false),
            ("parquet_max_read_block_row_count", "128", true),
            ("parquet_max_read_block_row_count", "65536", true),
            ("parquet_max_read_block_row_count", "65537", false),
            ("parquet_max_read_block_size", "0B", true),
            ("parquet_small_file_threshold", "15MB", true),
            ("parquet_small_file_threshold", "16MB", false),
            ("parquet_vectorized_decoding_enabled", "true", false),
            ("parquet_vectorized_decoding_enabled", "false", false),
        ] {
            assert_eq!(
                hive.prepare_header(catalog, key, raw).is_ok(),
                valid,
                "{key}={raw}"
            );
        }
        let key = "dynamic_filtering_wait_timeout";
        assert_eq!(
            hive.lookup(key).unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar(wait.into()))
        );
        for value in [
            "0s", "500us", "1ms", "1s", "1m", "1h", "1d", "-1s", "1", "nonsense",
        ] {
            assert_eq!(
                hive_inventory["sessions"][key]["samples"][value],
                hive.prepare_header(catalog, key, value).is_ok(),
                "{value}"
            );
        }
        let projection = hive.lookup("projection_pushdown_enabled").unwrap();
        assert!(!projection.hidden());
        assert_eq!(
            hive_inventory["sessions"]["projection_pushdown_enabled"]["description"],
            projection.description()
        );
        let names = hive.lookup("parquet_use_column_names").unwrap();
        assert!(!names.hidden());
        assert_eq!(
            hive_inventory["sessions"]["parquet_use_column_names"]["description"],
            names.description()
        );
        for size in ["max_split_size", "parquet_max_split_size"] {
            assert!(hive.prepare_header(catalog, size, "3kB").is_ok());
            assert!(hive.prepare_header(catalog, size, "0B").is_err());
        }
        for weight in ["0", "1.001", "NaN", "Infinity"] {
            assert!(
                hive.prepare_header(catalog, "minimum_assigned_split_weight", weight)
                    .is_err()
            );
        }
        let schemas = "query_partition_filter_required_schemas";
        for name in [
            key,
            "max_split_size",
            "parquet_max_split_size",
            "statistics_enabled",
            "ignore_corrupted_statistics",
            "partition_statistics_sample_size",
            "parquet_ignore_statistics",
            "parquet_use_bloom_filter",
            "parquet_use_column_index",
            "parquet_max_read_block_row_count",
            "parquet_max_read_block_size",
            "parquet_small_file_threshold",
            "size_based_split_weights_enabled",
            "minimum_assigned_split_weight",
            "ignore_absent_partitions",
            "query_partition_filter_required",
            schemas,
        ] {
            let declaration = hive.lookup(name).unwrap();
            let reference = &hive_inventory["sessions"][name];
            assert_eq!(reference["hidden"], declaration.hidden());
            assert_eq!(reference["description"], declaration.description());
            assert_eq!(reference["sql_type"], declaration.value_type().sql_name());
        }
        assert_eq!(
            hive.prepare_header(catalog, schemas, r#"["Sales","SALES"]"#)
                .unwrap()
                .value(),
            &SessionPropertyValue::ArrayVarchar(vec![Some("sales".into())])
        );
        for invalid in ["[null]", r#"[""]"#] {
            assert!(hive.prepare_header(catalog, schemas, invalid).is_err());
        }
        let redirect = hive.lookup("iceberg_catalog_name").unwrap();
        assert!(redirect.hidden());
        assert_eq!(
            hive_inventory["sessions"]["iceberg_catalog_name"]["description"],
            redirect.description()
        );
        assert!(redirect.default_value().is_none());
        let property = hive.lookup("timestamp_precision").unwrap();
        assert_eq!(reference["hidden"], property.hidden());
        assert_eq!(reference["description"], property.description());
        assert_eq!(reference["sql_type"], property.value_type().sql_name());
        for (value, valid) in reference["samples"].as_object().unwrap() {
            assert_eq!(
                *valid,
                hive.prepare_header(catalog, "timestamp_precision", value)
                    .is_ok(),
                "{value}"
            );
        }
        assert_eq!(
            hive.lookup("timestamp_precision").unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar(default.into()))
        );
        assert!(
            hive.prepare_header(catalog, "timestamp_precision", "microseconds")
                .is_ok()
        );
        assert!(
            hive.prepare_header(catalog, "timestamp_precision", "SECONDS")
                .is_err()
        );
        assert!(
            hive.prepare_header(catalog, "decimal_mapping", "STRICT")
                .is_err()
        );
        assert!(
            hive.prepare_header(catalog, "parquet_use_column_index", "false")
                .is_ok()
        );
    }
    let paimon = registry
        .bind_catalog_with_defaults("other", identity("other", "paimon"), &Default::default())
        .unwrap();
    assert!(matches!(
        paimon.lookup(INCREMENTAL_REFRESH_ENABLED),
        Err(SessionPropertyError::UnknownProperty { name }) if name == "other.incremental_refresh_enabled"
    ));
}

static CONTROL_BUILDS: AtomicUsize = AtomicUsize::new(0);
static EXECUTION_BUILDS: AtomicUsize = AtomicUsize::new(0);

const FIXTURE_CONNECTOR: &str = "fixture";

struct FixtureFactory {
    connector_name: ConnectorName,
}

impl ConnectorControlRoleBindingFactory for FixtureFactory {
    fn connector_name(&self) -> ConnectorName {
        self.connector_name.clone()
    }

    fn normalize_and_validate(
        &self,
        _properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        unreachable!("manifest projection never invokes connector behavior")
    }

    fn open_catalog(
        &self,
        _identity: novarocks_connector_api::connector::CatalogScopeIdentity,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorCatalogControlFactory> {
        unreachable!("manifest projection never invokes connector behavior")
    }
}

impl novarocks_connector_api::connector::ConnectorCatalogControlFactory for FixtureFactory {
    fn materialize(
        &self,
        _properties: NormalizedCatalogProperties,
        _context: MaterializationContext,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
                + Send
                + 'static,
        >,
    > {
        unreachable!("manifest projection never invokes connector behavior")
    }
}

impl ConnectorExecutionRoleBindingFactory for FixtureFactory {
    fn connector_name(&self) -> ConnectorName {
        self.connector_name.clone()
    }

    fn bind(
        &self,
        _properties: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        unreachable!("manifest projection never invokes connector behavior")
    }
}

#[test]
fn sealed_metadata_geometry_is_the_same_iceberg_factory_without_a_role_session() {
    let manifest = ConnectorManifest::seal().unwrap();
    assert_eq!(
        manifest.metadata_maintenance_io_geometry().unwrap(),
        novarocks_iceberg::metadata_maintenance_io_geometry().unwrap()
    );
}

#[test]
fn staged_create_backing_comes_from_the_same_connector_without_a_role_session() {
    let manifest = ConnectorManifest::seal().unwrap();
    let actual = manifest.staged_create_source_bytes().unwrap();
    assert_eq!(
        actual,
        novarocks_iceberg::catalog_control::staged_create::staged_create_async_source_bytes()
            .unwrap()
    );
    assert!(actual > 0);
}

#[test]
fn statement_geometry_uses_the_same_connector_authored_components() {
    let manifest = ConnectorManifest::seal().unwrap();
    let actual = manifest.statement_io_geometry().unwrap();
    let write = novarocks_iceberg::write_control_io_geometry().unwrap();
    let maintenance = novarocks_iceberg::metadata_maintenance_io_geometry().unwrap();
    let iceberg_read = novarocks_iceberg::read_io_geometry().unwrap();
    let paimon_read = novarocks_paimon::read_io_geometry().unwrap();
    assert_eq!(
        actual.max_concurrent_io(),
        write
            .max_concurrent_io()
            .max(maintenance.max_concurrent_io())
            .max(iceberg_read.max_concurrent_io())
            .max(paimon_read.max_concurrent_io())
    );
    assert_eq!(
        actual.metadata_bytes(),
        write
            .metadata_bytes()
            .max(maintenance.metadata_bytes())
            .max(iceberg_read.metadata_bytes())
            .max(paimon_read.metadata_bytes())
    );
    assert_eq!(
        actual.initial_owned_bytes(),
        write
            .initial_owned_bytes()
            .max(maintenance.initial_owned_bytes())
            .max(iceberg_read.initial_owned_bytes())
            .max(paimon_read.initial_owned_bytes())
    );
}

fn drifted_control_factory(
    _input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    Ok(Arc::new(FixtureFactory {
        connector_name: ConnectorName::parse("other").expect("fixture connector name"),
    }))
}

fn fixture_control_factory(
    _input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    Ok(Arc::new(FixtureFactory {
        connector_name: ConnectorName::parse(FIXTURE_CONNECTOR).expect("fixture connector name"),
    }))
}

fn fixture_execution_factory(
    _input: &ConnectorFactoryInput<'_>,
    _scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    Ok(Arc::new(FixtureFactory {
        connector_name: ConnectorName::parse(FIXTURE_CONNECTOR).expect("fixture connector name"),
    }))
}

/// An installed definition missing all pure facets.
fn fixture_pure_program(
    connector: ConnectorName,
) -> PureConnectorProgramDefinition<ConnectorCodecError> {
    PureConnectorProgramDefinition::new(connector, None, None)
}

fn counted_control_factory(
    input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    CONTROL_BUILDS.fetch_add(1, Ordering::AcqRel);
    fixture_control_factory(input)
}

fn counted_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    EXECUTION_BUILDS.fetch_add(1, Ordering::AcqRel);
    fixture_execution_factory(input, scan_io)
}

#[test]
fn sealing_rejects_a_missing_role_factory() {
    let error = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
        connector_name: FIXTURE_CONNECTOR,
        control: Some(fixture_control_factory),
        execution: None,
        pure: None,
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    }])
    .err()
    .expect("missing BE factory must fail")
    .to_string();
    assert!(error.contains("no BE execution factory builder"), "{error}");
}

#[test]
fn sealing_rejects_duplicate_connector_identities() {
    let error = ConnectorManifest::seal_definitions(&[
        ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(fixture_control_factory),
            execution: Some(fixture_execution_factory),
            pure: None,
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        },
        ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(fixture_control_factory),
            execution: Some(fixture_execution_factory),
            pure: None,
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        },
    ])
    .err()
    .expect("duplicate connector identity must fail")
    .to_string();
    assert!(error.contains("registered more than once"), "{error}");
}

#[test]
fn role_projection_rejects_factory_identity_drift() {
    let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
        connector_name: FIXTURE_CONNECTOR,
        control: Some(drifted_control_factory),
        execution: Some(fixture_execution_factory),
        pure: None,
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    }])
    .expect("sealing must not invoke factories");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let filesystem = crate::composition::compose_connector_file_planning_resources(
        &NovaRocksConfig::default(),
        runtime.handle().clone(),
    )
    .expect("explicit FS resources");
    #[cfg(novarocks_dev_controls)]
    let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
    let error = manifest
        .compose_control_factories(
            &Default::default(),
            &NovaRocksConfig::default(),
            runtime.handle().clone(),
            &filesystem,
            #[cfg(novarocks_dev_controls)]
            &test_slots,
        )
        .err()
        .expect("identity drift must fail")
        .to_string();
    assert!(error.contains("different identities"), "{error}");
}

#[test]
fn role_projection_constructs_only_the_selected_role_resources() {
    CONTROL_BUILDS.store(0, Ordering::Release);
    EXECUTION_BUILDS.store(0, Ordering::Release);
    let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
        connector_name: FIXTURE_CONNECTOR,
        control: Some(counted_control_factory),
        execution: Some(counted_execution_factory),
        pure: None,
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    }])
    .expect("manifest");
    assert_eq!(CONTROL_BUILDS.load(Ordering::Acquire), 0);
    assert_eq!(EXECUTION_BUILDS.load(Ordering::Acquire), 0);

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let filesystem = crate::composition::compose_connector_file_planning_resources(
        &NovaRocksConfig::default(),
        runtime.handle().clone(),
    )
    .expect("explicit FS resources");
    #[cfg(novarocks_dev_controls)]
    let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
    manifest
        .compose_control_factories(
            &Default::default(),
            &NovaRocksConfig::default(),
            runtime.handle().clone(),
            &filesystem,
            #[cfg(novarocks_dev_controls)]
            &test_slots,
        )
        .expect("FE projection");
    assert_eq!(CONTROL_BUILDS.load(Ordering::Acquire), 1);
    assert_eq!(EXECUTION_BUILDS.load(Ordering::Acquire), 0);
}

#[test]
fn both_role_projections_share_one_manifest() {
    let manifest = ConnectorManifest::seal().expect("server connector manifest");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let prepare_config = |role| {
        let mut config = NovaRocksConfig::default();
        config.cluster.role = role;
        config.prepared_catalogs = Some(PreparedCatalogDeployment::Static(Default::default()));
        config
    };
    let fe_config = prepare_config(ClusterRole::Coordinator);
    let be_config = prepare_config(ClusterRole::Worker);
    let filesystem = crate::composition::compose_connector_file_planning_resources(
        &fe_config,
        runtime.handle().clone(),
    )
    .expect("explicit FS resources");
    #[cfg(novarocks_dev_controls)]
    let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
    let registered_ids = manifest
        .builders
        .iter()
        .map(|builder| builder.connector_name.as_str().to_owned())
        .collect::<Vec<_>>();
    let control_ids = manifest
        .compose_control_factories(
            &Default::default(),
            &fe_config,
            runtime.handle().clone(),
            &filesystem,
            #[cfg(novarocks_dev_controls)]
            &test_slots,
        )
        .expect("FE projection")
        .into_iter()
        .map(|factory| factory.connector_name().as_str().to_owned())
        .collect::<Vec<_>>();
    let scan_io =
        crate::scan_io::ScanIoRuntime::start(&be_config.runtime).expect("scan I/O runtime");
    let execution_ids = manifest
        .compose_execution_factories(
            &be_config,
            runtime.handle().clone(),
            &filesystem,
            &scan_io.services(),
            #[cfg(novarocks_dev_controls)]
            &test_slots,
        )
        .expect("BE projection")
        .into_iter()
        .map(|factory| factory.connector_name().as_str().to_owned())
        .collect::<Vec<_>>();

    assert_eq!(registered_ids, vec!["hive", "iceberg", "mysql", "paimon"]);
    assert_eq!(control_ids, registered_ids);
    assert_eq!(execution_ids, registered_ids);
    #[cfg(novarocks_dev_controls)]
    {
        // Building either role attaches inert slots, without activating a session.
        test_slots
            .iceberg
            .activate(Vec::new())
            .expect("role composition must not activate connector observations");
        test_slots.iceberg.close();
    }
    runtime
        .block_on(scan_io.shutdown())
        .expect("drain BE scan I/O runtime");
}

#[test]
fn iceberg_execution_uses_composed_coalesce_policy() {
    let mut config = NovaRocksConfig::default();
    config.runtime.io_coalesce_read_enable = false;
    config.runtime.io_coalesce_read_max_buffer_size = 2 * 1024 * 1024;
    config.runtime.io_coalesce_read_max_distance_size = 16 * 1024;
    let options = iceberg_execution_reader_options(&config);
    assert!(!options.reader_options.coalesce_reads);
    assert_eq!(options.reader_options.coalesce_max_bytes, 2 * 1024 * 1024);
    assert_eq!(options.reader_options.coalesce_max_gap, 16 * 1024);
}

/// Hive and Paimon each contribute only a pure read program.
#[test]
fn the_server_manifest_composes_its_pure_program_catalogue() {
    let manifest = ConnectorManifest::seal().expect("server connector manifest");
    let catalog = manifest
        .compose_pure_program_catalog()
        .expect("pure connector program catalogue");
    assert_eq!(catalog.connector_count(), 4);
    let hive = manifest
        .builders
        .iter()
        .find(|builder| builder.connector_name.as_str() == "hive")
        .unwrap();
    let ports = hive.pure.expect("Hive pure ports");
    assert!(ports.read && !ports.write && !ports.write_layout);
    assert!(hive.read_io_geometry.is_some());
    assert!(hive.write_io_geometry.is_none());
    let mysql = manifest
        .builders
        .iter()
        .find(|builder| builder.connector_name.as_str() == "mysql")
        .unwrap();
    let ports = mysql.pure.expect("MySQL pure ports");
    assert!(ports.read && ports.write && !ports.write_layout);
    assert!(mysql.write_io_geometry.is_some());
    assert!(mysql.read_io_geometry.is_some());
    let paimon = manifest
        .builders
        .iter()
        .find(|builder| builder.connector_name.as_str() == "paimon")
        .unwrap();
    let ports = paimon.pure.expect("Paimon pure ports");
    assert!(ports.read && !ports.write && !ports.write_layout);
    assert!(paimon.write_io_geometry.is_none());
    assert!(paimon.read_io_geometry.is_some());
    let iceberg = manifest
        .builders
        .iter()
        .find(|builder| builder.connector_name.as_str() == "iceberg")
        .unwrap();
    let pure = iceberg.pure.expect("Iceberg pure ports");
    assert!(pure.read);
    assert!(pure.write);
    assert!(pure.write_layout);
}

#[test]
fn pure_ports_that_disagree_with_the_registered_facets_fail_composition() {
    let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
        connector_name: FIXTURE_CONNECTOR,
        control: Some(fixture_control_factory),
        execution: Some(fixture_execution_factory),
        pure: Some(PureProgramEntry {
            build: fixture_pure_program,
            read: true,
            write: false,
            write_layout: false,
        }),
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    }])
    .expect("manifest");
    let error = manifest
        .compose_pure_program_catalog()
        .err()
        .expect("a missing registered pure read port must fail")
        .to_string();
    assert!(
        error.contains("installed pure facets differ from the manifest"),
        "{error}"
    );
}
