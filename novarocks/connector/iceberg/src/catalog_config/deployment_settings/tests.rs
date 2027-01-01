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

use super::*;
use crate::catalog_config::{IcebergDeploymentText, prepare_rest_deployment_configuration};

fn catalog() -> IcebergCatalogConfiguration {
    prepare_rest_deployment_configuration(
        IcebergDeploymentText {
            value: "https://lake.example",
            sensitive: false,
        },
        None,
    )
    .unwrap()
}

#[test]
fn partition_filter_defaults_follow_the_catalog_and_preserve_private_schema_lists() {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
    };
    let mut config = catalog();
    let defaults = config.session_defaults();
    assert_eq!(
        defaults["query_partition_filter_required"],
        D::Public(V::Boolean(false))
    );
    assert_eq!(
        defaults["query_partition_filter_required_schemas"],
        D::Public(V::SchemaNames(vec![]))
    );
    config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            query_partition_filter_required: Some("true"),
            query_partition_filter_required_schemas: Some(" Sales, sales ,Core"),
            private_session_defaults: &[(
                QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS,
                "query_partition_filter_required_schemas",
            )],
            ..Default::default()
        })
        .unwrap();
    let defaults = config.session_defaults();
    assert_eq!(
        defaults["query_partition_filter_required"],
        D::Public(V::Boolean(true))
    );
    assert_eq!(
        defaults["query_partition_filter_required_schemas"],
        D::Private(V::SchemaNames(vec!["core".into(), "sales".into()]))
    );
}

#[test]
fn statistics_defaults_are_independent_and_scoped_to_this_catalog() {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
    };
    let mut config = catalog();
    assert!(
        config.session.statistics_enabled && config.session.collect_extended_statistics_on_write
    );
    config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            statistics_enabled: Some("false"),
            collect_extended_statistics_on_write: Some("true"),
            private_session_defaults: &[(TABLE_STATISTICS_ENABLED, "statistics_enabled")],
            ..Default::default()
        })
        .unwrap();
    let defaults = config.session_defaults();
    assert_eq!(
        defaults["statistics_enabled"],
        D::Private(V::Boolean(false))
    );
    assert_eq!(
        defaults["collect_extended_statistics_on_write"],
        D::Public(V::Boolean(true))
    );
    assert!(
        !config
            .properties
            .iter()
            .any(|(name, _)| name == TABLE_STATISTICS_ENABLED)
    );
    assert!(catalog().session.statistics_enabled);
}

#[test]
fn deployment_settings_update_the_original_catalog_properties_and_typed_values() {
    let mut config = catalog();
    config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            max_partitions_per_writer: Some("16385"),
            target_max_file_size: Some("64MB"),
            planning_threads: Some("7"),
            unique_table_location: Some("false"),
            metadata_parallelism: Some("1"),
            split_manager_threads: Some("0"),
            add_files_enabled: Some("true"),
            expire_snapshots_min_retention: Some("9d"),
            remove_orphan_files_min_retention: Some("3h"),
            parquet_max_read_block_row_count: Some("128"),
            parquet_max_read_block_size: Some("0B"),
            publication_evidence_timeout: Some("500"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        crate::catalog::publication::CatalogEvidencePolicy::from_properties(&config.properties)
            .unwrap()
            .evidence,
        std::time::Duration::from_millis(500),
    );
    assert_eq!(config.write.max_partitions_per_writer(), 16_385);
    assert_eq!(config.write.target_file_size_bytes, 64 << 20);
    assert_eq!(config.manifest_reads.planning, 7);
    assert!(
        config
            .properties
            .iter()
            .any(|(k, v)| k == "iceberg.unique-table-location" && v == "false")
    );
    assert_eq!(config.manifest_reads.split_manager, 0);
    assert!(config.add_files_enabled);
    assert_eq!(config.read.max_read_rows, 128);
    assert_eq!(config.read.max_read_bytes, 0);
    assert_eq!(
        IcebergCatalogReadConfig::session_defaults(&config.properties).unwrap(),
        (128, "0B".to_owned())
    );
    assert_eq!(
        IcebergCatalogMaintenanceConfig::from_properties(&config.properties).unwrap(),
        config.maintenance,
    );
    assert_eq!(
        config.maintenance.remove_orphan_files_min_retention,
        ConnectorMaintenanceDuration::parse("3h").unwrap()
    );
    config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            parquet_max_read_block_row_count: Some("65536"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(config.read.max_read_rows, 65_536);
    assert_eq!(config.read.max_read_bytes, 0);
    assert_eq!(config.write.max_partitions_per_writer(), 16_385);
}

#[test]
fn rejected_deployment_settings_leave_the_batch_intact_and_redact_its_value() {
    let mut config = catalog();
    let original = config.clone();
    let error = config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            max_partitions_per_writer: Some("17"),
            remove_orphan_files_min_retention: Some("60m"),
            add_files_enabled: Some("private-invalid-boolean"),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(error.property_key(), ADD_FILES_ENABLED);
    assert!(!error.to_string().contains("private-invalid-boolean"));
    assert_eq!(config.properties, original.properties);
    assert_eq!(config.write, original.write);
    assert_eq!(config.maintenance, original.maintenance);
    assert_eq!(config.add_files_enabled, original.add_files_enabled);
}

#[test]
fn dynamic_filter_wait_defaults_stay_with_their_catalog_and_hide_private_text() {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
    };
    let property = "dynamic_filtering_wait_timeout";
    let duration = |text| V::Duration(ConnectorMaintenanceDuration::parse(text).unwrap());
    let untouched = catalog();
    let mut public = catalog();
    let mut private = catalog();
    let settings = |wait, private_session_defaults| IcebergCatalogDeploymentSettings {
        dynamic_filtering_wait_timeout: Some(wait),
        private_session_defaults,
        ..Default::default()
    };
    public
        .apply_deployment_settings(settings("2.5s", &[]))
        .unwrap();
    private
        .apply_deployment_settings(settings(
            "7s",
            &[(
                DYNAMIC_FILTERING_WAIT_TIMEOUT,
                "dynamic_filtering_wait_timeout",
            )],
        ))
        .unwrap();
    assert_eq!(
        untouched.session_defaults()[property],
        D::Public(duration("1s"))
    );
    assert_eq!(
        public.session_defaults()[property],
        D::Public(duration("2.5s"))
    );
    assert_eq!(
        private.session_defaults()[property],
        D::Private(duration("7s"))
    );
    let text = |config: &IcebergCatalogConfiguration| {
        config
            .properties
            .iter()
            .find(|(name, _)| name == DYNAMIC_FILTERING_WAIT_TIMEOUT)
            .map(|(_, value)| value.clone())
    };
    assert_eq!(text(&public).as_deref(), Some("2.5s"));
    assert_eq!(text(&private), None);
}

#[test]
fn a_rejected_dynamic_filter_wait_leaves_the_batch_intact() {
    let mut config = catalog();
    let original = config.clone();
    let error = config
        .apply_deployment_settings(IcebergCatalogDeploymentSettings {
            statistics_enabled: Some("false"),
            dynamic_filtering_wait_timeout: Some("private-invalid-wait"),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(error.property_key(), DYNAMIC_FILTERING_WAIT_TIMEOUT);
    assert!(!error.to_string().contains("private-invalid-wait"));
    assert_eq!(config.properties, original.properties);
    assert_eq!(config.session_defaults(), original.session_defaults());
}
