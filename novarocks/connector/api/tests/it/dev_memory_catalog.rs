// SPDX-License-Identifier: Apache-2.0

use novarocks_connector_api::connector::{
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError as Error,
    canonical_dev_memory_catalog_properties,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorName,
};

#[test]
fn iceberg_cache_switches_are_canonical_public_literals_on_replay() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let mut canonical = canonical_dev_memory_catalog_properties(
        &connector,
        [
            ("iceberg.catalog.type", "REST"),
            ("uri", "http://catalog.example"),
            ("Iceberg.Metadata-Cache.Enabled", "FALSE"),
            ("fs.cache.enabled", "True"),
        ],
    )
    .unwrap();
    assert_eq!(
        canonical[0],
        ("fs.cache.enabled".to_owned(), "true".to_owned())
    );
    assert_eq!(
        canonical[2],
        (
            "iceberg.metadata-cache.enabled".to_owned(),
            "false".to_owned()
        )
    );
    let handle = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([3; 32]),
    );
    let replay = |pairs: &[(String, String)]| {
        let properties = CatalogProperties::new(
            handle.clone(),
            connector.clone(),
            1,
            pairs
                .iter()
                .map(|(key, value)| CatalogProperty::new(key, value).unwrap())
                .collect(),
            Vec::new(),
        )
        .unwrap();
        DevMemoryCatalogDefinition::try_new(&handle, properties)
    };
    replay(&canonical).unwrap();
    canonical[0].1 = "TRUE".into();
    assert_eq!(replay(&canonical).unwrap_err(), Error::NoncanonicalReplay);
}

#[test]
fn cache_manager_settings_and_references_stay_out_of_development_catalogs() {
    let iceberg = ConnectorName::parse("iceberg").unwrap();
    let paimon = ConnectorName::parse("paimon").unwrap();
    for key in ["fs.cache.enabled", "iceberg.metadata-cache.enabled"] {
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg, [(key, "yes")]).unwrap_err(),
            Error::InvalidValue(key)
        );
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg, [(key, "${ENV:ENABLE}")])
                .unwrap_err(),
            Error::Reference
        );
        assert_eq!(
            canonical_dev_memory_catalog_properties(&paimon, [(key, "true")]).unwrap_err(),
            Error::UnadmittedProperty
        );
    }
    for key in [
        "cache-manager.name",
        "fs.memory-cache.ttl",
        "fs.cache.directories",
        "s3.aws-access-key",
    ] {
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg, [(key, "value")]).unwrap_err(),
            Error::UnadmittedProperty
        );
    }
}
