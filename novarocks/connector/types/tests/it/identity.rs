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

use bytes::Bytes;
use novarocks_connector_types::{
    CatalogName, ConnectorCommittedVersion, ConnectorErrorKind, ConnectorIdentityError,
    ConnectorName, MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES,
};

#[test]
fn connector_name_rejects_non_canonical_values() {
    assert_eq!(
        ConnectorName::parse("iceberg")
            .expect("canonical connector name")
            .as_str(),
        "iceberg"
    );
    for invalid in [
        "",
        "Iceberg",
        "iceberg/catalog",
        "iceberg catalog",
        "iceberg!",
    ] {
        assert!(matches!(
            ConnectorName::parse(invalid).expect_err("non-canonical connector name must fail"),
            ConnectorIdentityError::InvalidConnectorName
        ));
    }
}

#[test]
fn connector_and_catalog_identities_keep_their_own_contracts() {
    let name = format!("café.catalog-{}", "東".repeat(64));
    let selected_catalog_name =
        CatalogName::parse(&name.to_uppercase()).expect("valid SQL catalog name");
    assert_eq!(selected_catalog_name.as_str(), name);
    assert_eq!(
        CatalogName::try_from_canonical(&name).expect("exact catalog name"),
        selected_catalog_name
    );

    assert_eq!(
        ConnectorName::parse(&"a".repeat(65)),
        Err(ConnectorIdentityError::InvalidConnectorName)
    );
    assert_eq!(
        CatalogName::parse(""),
        Err(ConnectorIdentityError::InvalidCatalogName)
    );
}

#[test]
fn catalog_admission_normalizes_but_wire_ingress_requires_canonical_form() {
    assert_eq!(
        CatalogName::parse("MyCatalog.Analytics").unwrap().as_str(),
        "mycatalog.analytics"
    );
    assert!(CatalogName::try_from_canonical("MyCatalog.Analytics").is_err());
    assert_eq!(
        CatalogName::try_from_canonical("mycatalog.analytics")
            .unwrap()
            .as_str(),
        "mycatalog.analytics"
    );

    assert_eq!(
        CatalogName::parse(" Café.Catalog-1 ").unwrap().as_str(),
        " café.catalog-1 "
    );
    assert_eq!(
        CatalogName::try_from_canonical("Café.Catalog-1"),
        Err(ConnectorIdentityError::InvalidCanonicalCatalogName)
    );
}

#[test]
fn canonical_catalog_name_preserves_long_and_non_ascii_values() {
    let name = format!("9 café.catalog-{}", "東".repeat(64));
    assert_eq!(
        CatalogName::try_from_canonical(&name).unwrap().as_str(),
        name
    );
    assert_eq!(
        CatalogName::try_from_canonical(""),
        Err(ConnectorIdentityError::InvalidCanonicalCatalogName)
    );
    assert_eq!(
        CatalogName::parse(""),
        Err(ConnectorIdentityError::InvalidCatalogName)
    );
}

#[test]
fn committed_version_is_bounded_and_redacted() {
    let version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"provider-private"), Some(42))
            .expect("bounded committed version");
    version.validate().expect("stable committed version digest");
    assert_eq!(version.snapshot_id(), Some(42));
    let debug = format!("{version:?}");
    assert!(!debug.contains("provider-private"));
    assert!(!debug.contains("connector-private"));
    assert_eq!(
        ConnectorCommittedVersion::try_new(Bytes::new(), Some(0))
            .expect_err("zero snapshot ID is invalid")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    assert_eq!(
        ConnectorCommittedVersion::try_new(
            Bytes::from(vec![0; MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES + 1]),
            None,
        )
        .expect_err("oversized version must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}
