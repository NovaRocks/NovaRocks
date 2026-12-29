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

use std::collections::BTreeMap;
use std::fmt;

use url::Url;

use novarocks_connector_types::{CatalogHandle, CatalogProperties};
use novarocks_connector_types::{
    ConnectorMaintenanceDuration, ConnectorName, parse_airlift_data_size,
};
use novarocks_resource_api::SelectedThriftServiceOrigin;

const ICEBERG_TYPE: &str = "iceberg.catalog.type";
const REST_URI: &str = "uri";
const REST_PREFIX: &str = "prefix";
const HIVE_URI: &str = "hive.metastore.uris";
const HIVE_FRAMED: &str = "hive.metastore.thrift.framed";
const ICEBERG_WAREHOUSE: &str = "iceberg.catalog.warehouse";
const PAIMON_TYPE: &str = "paimon.catalog.type";
const PAIMON_WAREHOUSE: &str = "warehouse";

/// The shared development-only capability boundary. The FE authors a
/// credential-free definition, and the BE checks its exact handle and shape
/// before selecting or calling a Connector. Connector normalization still owns
/// catalog semantics and actual I/O admission.
///
/// `CatalogProperties` is the transitional execution definition carrier. This
/// type is separate from static catalog manifest entries and their limits.
#[derive(Clone, Eq, PartialEq)]
pub struct DevMemoryCatalogDefinition(CatalogProperties);

impl DevMemoryCatalogDefinition {
    pub fn try_new(
        expected: &CatalogHandle,
        properties: CatalogProperties,
    ) -> Result<Self, DevMemoryCatalogDefinitionError> {
        if properties.handle() != expected {
            return Err(Error::HandleMismatch);
        }
        if !properties.credential_bindings().is_empty() {
            return Err(Error::CredentialBindings);
        }
        let supplied = properties
            .execution_properties()
            .iter()
            .map(|property| (property.key(), property.value()));
        let canonical =
            canonical_dev_memory_catalog_properties(properties.connector_name(), supplied.clone())?;
        if !supplied.eq(canonical
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())))
        {
            return Err(Error::NoncanonicalReplay);
        }
        Ok(Self(properties))
    }

    pub const fn properties(&self) -> &CatalogProperties {
        &self.0
    }

    pub fn into_properties(self) -> CatalogProperties {
        self.0
    }
}

impl fmt::Debug for DevMemoryCatalogDefinition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DevMemoryCatalogDefinition")
            .field("handle", self.0.handle())
            .field("connector", self.0.connector_name())
            .field("property_count", &self.0.execution_properties().len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DevMemoryCatalogDefinitionError {
    HandleMismatch,
    CredentialBindings,
    UnsupportedConnector,
    UnadmittedProperty,
    Reference,
    InvalidValue(&'static str),
    MissingProperty(&'static str),
    ConflictingAlias(&'static str),
    PropertyOutsideCatalogBinding(&'static str),
    NoncanonicalReplay,
}

type Error = DevMemoryCatalogDefinitionError;

impl fmt::Display for DevMemoryCatalogDefinitionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HandleMismatch => formatter.write_str("Development catalog handle mismatch"),
            Self::CredentialBindings => {
                formatter.write_str("Development catalogs do not admit credential bindings")
            }
            Self::UnsupportedConnector => {
                formatter.write_str("Connector is unavailable for development catalog definitions")
            }
            Self::UnadmittedProperty => formatter.write_str(
                "Development catalog property is outside the uncredentialed definition contract",
            ),
            Self::Reference => {
                formatter.write_str("Development catalogs do not admit configuration references")
            }
            Self::InvalidValue(ICEBERG_TYPE) | Self::MissingProperty(ICEBERG_TYPE) => formatter
                .write_str("Development Iceberg catalog requires iceberg.catalog.type=rest or hive; see docs/guides/zh/user-guide/configuration/catalogs.md"),
            Self::InvalidValue(key) => {
                write!(formatter, "Invalid development catalog property {key}")
            }
            Self::MissingProperty(key) => write!(formatter, "Development catalog requires {key}"),
            Self::ConflictingAlias(key) => write!(
                formatter,
                "Development catalog declares {key} more than once"
            ),
            Self::PropertyOutsideCatalogBinding(key) => {
                write!(
                    formatter,
                    "Development catalog property {key} is outside the selected binding"
                )
            }
            Self::NoncanonicalReplay => {
                formatter.write_str("Development catalog replay requires the canonical definition")
            }
        }
    }
}

impl std::error::Error for DevMemoryCatalogDefinitionError {}

/// Admit a CREATE candidate before any environment lookup or Connector action.
/// Only an explicitly reviewed uncredentialed key becomes a wire field.
/// Unknown keys cannot inherit admission if a Connector gains new capabilities.
pub fn canonical_dev_memory_catalog_properties<'a>(
    connector: &ConnectorName,
    properties: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<Vec<(String, String)>, DevMemoryCatalogDefinitionError> {
    let specification: fn(&str) -> Option<&'static str> = match connector.as_str() {
        "iceberg" => iceberg_key,
        "paimon" => paimon_key,
        _ => return Err(Error::UnsupportedConnector),
    };
    let mut canonical = BTreeMap::new();
    let mut alias_warehouse_binding = None;
    for (key, value) in properties {
        if value.contains("${") {
            return Err(Error::Reference);
        }
        let spelling = key.to_ascii_lowercase();
        let key = specification(&spelling).ok_or(Error::UnadmittedProperty)?;
        if key == ICEBERG_WAREHOUSE {
            alias_warehouse_binding = match spelling.as_str() {
                "hive.metastore.warehouse.dir" => Some("hive"),
                "iceberg.rest-catalog.warehouse" => Some("rest"),
                _ => None,
            };
        }
        let value = canonical_value(key, value).ok_or(Error::InvalidValue(key))?;
        if canonical.insert(key, value).is_some() {
            return Err(Error::ConflictingAlias(key));
        }
    }
    match connector.as_str() {
        "iceberg" => {
            require(&canonical, ICEBERG_TYPE)?;
            let kind = canonical[ICEBERG_TYPE];
            if alias_warehouse_binding.is_some_and(|binding| binding != kind) {
                return Err(Error::PropertyOutsideCatalogBinding(ICEBERG_WAREHOUSE));
            }
            let required = match kind {
                "rest" => {
                    exclude(&canonical, &[HIVE_URI, HIVE_FRAMED])?;
                    REST_URI
                }
                "hive" => {
                    exclude(&canonical, &[REST_URI, REST_PREFIX])?;
                    HIVE_URI
                }
                _ => unreachable!("canonical Iceberg binding"),
            };
            require(&canonical, required)?;
        }
        "paimon" => {
            require(&canonical, PAIMON_TYPE)?;
            require(&canonical, PAIMON_WAREHOUSE)?;
        }
        _ => unreachable!("fixed development catalog shape"),
    }
    Ok(canonical
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect())
}

fn iceberg_key(key: &str) -> Option<&'static str> {
    match key {
        "iceberg.catalog.type" => Some(ICEBERG_TYPE),
        "uri" | "iceberg.catalog.uri" | "iceberg.rest-catalog.uri" => Some(REST_URI),
        "prefix" | "iceberg.rest-catalog.prefix" => Some(REST_PREFIX),
        "warehouse"
        | "iceberg.catalog.warehouse"
        | "hive.metastore.warehouse.dir"
        | "iceberg.rest-catalog.warehouse" => Some(ICEBERG_WAREHOUSE),
        "hive.metastore.uris" | "iceberg.catalog.hive.metastore.uris" | "hive.metastore.uri" => {
            Some(HIVE_URI)
        }
        "hive.metastore.thrift.framed" => Some(HIVE_FRAMED),
        "fs.cache.enabled" => Some("fs.cache.enabled"),
        "iceberg.metadata-cache.enabled" => Some("iceberg.metadata-cache.enabled"),
        "iceberg.add-files-procedure.enabled" => Some("iceberg.add-files-procedure.enabled"),
        "iceberg.max-partitions-per-writer" => Some("iceberg.max-partitions-per-writer"),
        "iceberg.target-max-file-size" => Some("iceberg.target-max-file-size"),
        "iceberg.planning-threads" => Some("iceberg.planning-threads"),
        "iceberg.split-manager-threads" => Some("iceberg.split-manager-threads"),
        "iceberg.expire-snapshots.min-retention" => Some("iceberg.expire-snapshots.min-retention"),
        "iceberg.remove-orphan-files.min-retention" => {
            Some("iceberg.remove-orphan-files.min-retention")
        }
        "parquet.max-read-block-row-count" => Some("parquet.max-read-block-row-count"),
        "parquet.max-read-block-size" => Some("parquet.max-read-block-size"),
        _ => None,
    }
}

fn paimon_key(key: &str) -> Option<&'static str> {
    match key {
        PAIMON_TYPE => Some(PAIMON_TYPE),
        PAIMON_WAREHOUSE => Some(PAIMON_WAREHOUSE),
        _ => None,
    }
}

fn canonical_value<'a>(key: &str, value: &'a str) -> Option<&'a str> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return None;
    }
    let allowed = match key {
        ICEBERG_TYPE => {
            return ["rest", "hive"]
                .into_iter()
                .find(|kind| value.eq_ignore_ascii_case(kind))
                .or_else(|| {
                    value
                        .eq_ignore_ascii_case("hive_metastore")
                        .then_some("hive")
                });
        }
        PAIMON_TYPE => {
            return value
                .eq_ignore_ascii_case("filesystem")
                .then_some("filesystem");
        }
        REST_URI => Url::parse(value).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && without_uri_credentials(&url)
        }),
        HIVE_URI => value.strip_prefix("thrift://").is_some_and(|address| {
            SelectedThriftServiceOrigin::from_selected_address(address).is_ok()
        }),
        REST_PREFIX => !value.contains(['?', '#']) && !value.contains("://"),
        ICEBERG_WAREHOUSE | PAIMON_WAREHOUSE => uncredentialed_warehouse(value),
        "fs.cache.enabled"
        | "iceberg.metadata-cache.enabled"
        | "iceberg.add-files-procedure.enabled"
        | HIVE_FRAMED => {
            return ["true", "false"]
                .into_iter()
                .find(|candidate| value.eq_ignore_ascii_case(candidate));
        }
        "iceberg.max-partitions-per-writer" | "parquet.max-read-block-row-count" => {
            value.trim().parse::<i32>().is_ok_and(|rows| rows > 0)
        }
        "iceberg.target-max-file-size" => target_file_size_literal(value),
        "iceberg.planning-threads" | "iceberg.split-manager-threads" => thread_count_literal(value),
        "parquet.max-read-block-size" => {
            parse_airlift_data_size(value, || Ok(()), |_, _| ()).is_ok()
        }
        "iceberg.expire-snapshots.min-retention" | "iceberg.remove-orphan-files.min-retention" => {
            ConnectorMaintenanceDuration::parse(value).is_some()
        }
        _ => unreachable!("fixed development catalog field"),
    };
    allowed.then_some(value)
}

fn require(
    properties: &BTreeMap<&str, &str>,
    key: &'static str,
) -> Result<(), DevMemoryCatalogDefinitionError> {
    if !properties.contains_key(key) {
        return Err(Error::MissingProperty(key));
    }
    Ok(())
}

fn exclude(
    properties: &BTreeMap<&str, &str>,
    disallowed: &[&'static str],
) -> Result<(), DevMemoryCatalogDefinitionError> {
    if let Some(&key) = disallowed.iter().find(|&&key| properties.contains_key(key)) {
        return Err(Error::PropertyOutsideCatalogBinding(key));
    }
    Ok(())
}

fn without_uri_credentials(url: &Url) -> bool {
    url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

fn uncredentialed_warehouse(value: &str) -> bool {
    match Url::parse(value) {
        Ok(url) => {
            without_uri_credentials(&url)
                && match url.scheme() {
                    "file" => url.host().is_none() && url.path().starts_with('/'),
                    "hdfs" => url.host().is_some(),
                    _ => false,
                }
        }
        Err(_) => !value.contains("://"),
    }
}

/// A count, or a multiple of the coordinator's cores such as `2C`. The
/// connector checks the product, because only it knows the cores.
fn thread_count_literal(value: &str) -> bool {
    match value.strip_suffix('C') {
        Some(multiplier) => multiplier
            .trim()
            .parse::<i32>()
            .is_ok_and(|multiplier| multiplier > 0),
        None => value.parse::<i32>().is_ok_and(|threads| threads >= 0),
    }
}

fn target_file_size_literal(value: &str) -> bool {
    let value = value.trim();
    let size_end = value
        .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(size_end);
    let unit = unit.trim().to_ascii_lowercase();
    if unit.is_empty() {
        return number.parse::<u64>().is_ok_and(|size| size > 0);
    }
    matches!(
        unit.as_str(),
        "b" | "kb" | "kib" | "mb" | "mib" | "gb" | "gib" | "tb" | "tib" | "pb" | "pib"
    ) && number
        .parse::<f64>()
        .is_ok_and(|size| size > 0.0 && size.is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::{
        CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogName,
        CredentialConsumerRole,
    };
    use novarocks_connector_types::{CatalogProperty, CatalogVersion};

    fn iceberg() -> ConnectorName {
        ConnectorName::parse("iceberg").unwrap()
    }

    fn handle(version: u8) -> CatalogHandle {
        CatalogHandle::new(
            CatalogName::parse("lake").unwrap(),
            CatalogVersion::from_bytes([version; 32]),
        )
    }

    fn properties(
        handle: CatalogHandle,
        raw: &[(&str, &str)],
        credentials: Vec<CatalogCredentialBinding>,
    ) -> CatalogProperties {
        CatalogProperties::new(
            handle,
            iceberg(),
            1,
            raw.iter()
                .map(|(key, value)| CatalogProperty::new(key, value).unwrap())
                .collect(),
            credentials,
        )
        .unwrap()
    }

    #[test]
    fn file_and_hdfs_warehouses_keep_their_exact_canonical_binding() {
        let local = [
            ("ICEBERG.CATALOG.TYPE", "REST"),
            ("Iceberg.Rest-Catalog.Uri", "http://127.0.0.1:8181"),
            ("warehouse", "file:///attempt/w6"),
        ];
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg(), local).unwrap(),
            [
                (ICEBERG_TYPE.to_owned(), "rest".to_owned()),
                (
                    ICEBERG_WAREHOUSE.to_owned(),
                    "file:///attempt/w6".to_owned()
                ),
                (REST_URI.to_owned(), "http://127.0.0.1:8181".to_owned()),
            ]
        );
        let hdfs = [
            (ICEBERG_TYPE, "rest"),
            (REST_URI, "http://catalog.example"),
            (ICEBERG_WAREHOUSE, "hdfs://namenode:8020/lake"),
        ];
        let selected = handle(1);
        let replay = DevMemoryCatalogDefinition::try_new(
            &selected,
            properties(selected.clone(), &hdfs, Vec::new()),
        )
        .unwrap();
        assert_eq!(replay.properties().handle(), &selected);
    }

    #[test]
    fn requires_an_explicit_rest_or_hive_catalog_type() {
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg(), [("warehouse", "/tmp/lake")]),
            Err(Error::MissingProperty(ICEBERG_TYPE)),
        );
        assert_eq!(
            canonical_dev_memory_catalog_properties(&iceberg(), [(ICEBERG_TYPE, "hadoop")]),
            Err(Error::InvalidValue(ICEBERG_TYPE)),
        );
    }

    #[test]
    fn rejects_legacy_fixture_auth_storage_aliases_and_explicit_none() {
        let local = [(ICEBERG_TYPE, "rest"), (REST_URI, "http://127.0.0.1:8181")];
        for key in [
            "credential.object-store-metadata.consumer-role",
            "credential.object-store-data.mode",
            "credential.catalog-control.name",
            "credential.data-credential-vending.generation",
            "aws.s3.endpoint_url",
            "AWS.S3.ACCESSKEYID",
            "aws.s3.enable_path_style_access",
            "fs.native-s3.enabled",
            "fs.s3.enabled",
            "s3.credential-source",
            "s3.region",
            "azure.account",
            "iceberg.rest-catalog.security",
            "iceberg.rest-catalog.session",
            "hive.metastore.authentication.type",
            "rest.auth.type",
            "iceberg.rest-catalog.vended-credentials-enabled",
            "iceberg.rest-catalog.oauth2.server-uri",
            "iceberg.rest-catalog.http-headers",
            "header.arbitrary-authentication",
            "token",
            "future-clearly-unknown-field",
        ] {
            assert_eq!(
                canonical_dev_memory_catalog_properties(
                    &iceberg(),
                    local.into_iter().chain([(key, "NONE")])
                )
                .unwrap_err(),
                Error::UnadmittedProperty,
                "{key}"
            );
        }
    }

    #[test]
    fn rejects_references_and_object_storage_locations_without_rendering_input() {
        for (key, value, expected) in [
            (
                REST_URI,
                "https://catalog.example/${ENV:TENANT}",
                Error::Reference,
            ),
            (REST_PREFIX, "live-${bad-scope", Error::Reference),
            (
                REST_URI,
                "https://operator:secret@catalog.example",
                Error::InvalidValue(REST_URI),
            ),
            (
                REST_URI,
                "https://catalog.example?token=secret",
                Error::InvalidValue(REST_URI),
            ),
            (
                ICEBERG_WAREHOUSE,
                "s3://bucket/secret",
                Error::InvalidValue(ICEBERG_WAREHOUSE),
            ),
            (
                ICEBERG_WAREHOUSE,
                "s3a://bucket/secret",
                Error::InvalidValue(ICEBERG_WAREHOUSE),
            ),
            (
                ICEBERG_WAREHOUSE,
                "oss://bucket/secret",
                Error::InvalidValue(ICEBERG_WAREHOUSE),
            ),
            (
                ICEBERG_WAREHOUSE,
                "hdfs://user:secret@namenode/lake",
                Error::InvalidValue(ICEBERG_WAREHOUSE),
            ),
        ] {
            let error = canonical_dev_memory_catalog_properties(
                &iceberg(),
                [(ICEBERG_TYPE, "rest"), (key, value)],
            )
            .unwrap_err();
            assert_eq!(error, expected);
            assert!(!error.to_string().contains(value));
        }
    }

    #[test]
    fn manifest_read_concurrency_accepts_counts_and_core_multiples() {
        for key in ["iceberg.planning-threads", "iceberg.split-manager-threads"] {
            let canonical = |value| {
                canonical_dev_memory_catalog_properties(
                    &iceberg(),
                    [
                        (ICEBERG_TYPE, "rest"),
                        (REST_URI, "http://catalog.example"),
                        (key, value),
                    ],
                )
            };
            for value in ["0", "16", "2C"] {
                assert!(canonical(value).is_ok(), "{key}={value}");
            }
            for value in ["-1", "0C", "2c", "many"] {
                assert_eq!(canonical(value).unwrap_err(), Error::InvalidValue(key));
            }
        }
    }

    #[test]
    fn raw_replay_checks_handle_credentials_and_canonical_definition() {
        let selected = handle(2);
        let canonical = [(ICEBERG_TYPE, "rest"), (REST_URI, "http://catalog.example")];
        assert_eq!(
            DevMemoryCatalogDefinition::try_new(
                &selected,
                properties(handle(1), &canonical, Vec::new()),
            )
            .unwrap_err(),
            Error::HandleMismatch
        );
        let credential = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::Vended,
        )
        .unwrap();
        assert_eq!(
            DevMemoryCatalogDefinition::try_new(
                &selected,
                properties(selected.clone(), &canonical, vec![credential]),
            )
            .unwrap_err(),
            Error::CredentialBindings
        );
        assert_eq!(
            DevMemoryCatalogDefinition::try_new(
                &selected,
                properties(
                    selected.clone(),
                    &[
                        (ICEBERG_TYPE, "rest"),
                        ("iceberg.catalog.uri", "http://catalog.example")
                    ],
                    Vec::new(),
                ),
            )
            .unwrap_err(),
            Error::NoncanonicalReplay
        );
        assert_eq!(
            DevMemoryCatalogDefinition::try_new(
                &selected,
                properties(
                    selected.clone(),
                    &[
                        (ICEBERG_TYPE, "rest"),
                        (REST_URI, "http://catalog.example"),
                        ("rest.auth.type", "NONE")
                    ],
                    Vec::new(),
                ),
            )
            .unwrap_err(),
            Error::UnadmittedProperty
        );
    }

    #[test]
    fn namespace_aliases_must_agree_with_the_chosen_transport() {
        assert_eq!(
            canonical_dev_memory_catalog_properties(
                &iceberg(),
                [
                    (ICEBERG_TYPE, "rest"),
                    (REST_URI, "http://catalog.example"),
                    ("iceberg.catalog.uri", "http://catalog.example")
                ],
            )
            .unwrap_err(),
            Error::ConflictingAlias(REST_URI)
        );
        assert_eq!(
            canonical_dev_memory_catalog_properties(
                &iceberg(),
                [
                    (ICEBERG_TYPE, "rest"),
                    (REST_URI, "http://catalog.example"),
                    ("hive.metastore.warehouse.dir", "file:///wrong-catalog")
                ],
            )
            .unwrap_err(),
            Error::PropertyOutsideCatalogBinding(ICEBERG_WAREHOUSE)
        );
        let canonical = canonical_dev_memory_catalog_properties(
            &iceberg(),
            [
                (ICEBERG_TYPE, "HIVE_METASTORE"),
                ("hive.metastore.uri", "thrift://hms:9083"),
                ("hive.metastore.thrift.framed", "TRUE"),
            ],
        )
        .unwrap();
        assert_eq!(
            canonical,
            [
                (HIVE_FRAMED.to_owned(), "true".to_owned()),
                (HIVE_URI.to_owned(), "thrift://hms:9083".to_owned()),
                (ICEBERG_TYPE.to_owned(), "hive".to_owned()),
            ]
        );
    }
}
