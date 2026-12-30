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

//! Inspect the private seed before it is handed to the signing and renewal
//! owners. Neither GET authorization nor S3 material crosses the public API.

use std::collections::HashMap;

use crate::loaded_table::{
    CLIENT_REFRESH_CREDENTIALS_ENABLED, EndpointAuth, EndpointAuthSource, EndpointAuthValue,
    IcebergAccessDelegation, IcebergVendedCredentialLeaseSeed, S3_ACCESS_KEY_ID,
    S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN, S3_SESSION_TOKEN_EXPIRES_AT_MS, parse_rest_delegation,
    parse_rest_delegation_with_defaults,
};
use crate::rest_protocol::deferred::RestDelegation;
use crate::rest_protocol::json::scan_complete;
use crate::rest_protocol::minimal_view::{
    BackendAcquisitionSink, CredentialsSink, StorageCredentials,
};
use novarocks_connector_types::StorageCredentialScope;
use serde_json::json;

fn signing_material() -> HashMap<String, String> {
    HashMap::from([
        (S3_ACCESS_KEY_ID.into(), "key".into()),
        (S3_SECRET_ACCESS_KEY.into(), "secret".into()),
        (S3_SESSION_TOKEN.into(), "session".into()),
    ])
}

fn table(config: HashMap<String, String>) -> RestDelegation {
    RestDelegation::new(StorageCredentials::Absent).with_file_properties(config)
}

fn load(document: serde_json::Value) -> RestDelegation {
    let bytes = serde_json::to_vec(&document).unwrap();
    let (_, config, entries) = scan_complete(BackendAcquisitionSink::new(), &bytes)
        .unwrap()
        .into_parts();
    RestDelegation::new(entries).with_file_properties(config)
}

fn vended(delegation: IcebergAccessDelegation) -> IcebergVendedCredentialLeaseSeed {
    let IcebergAccessDelegation::Vended(seed) = delegation else {
        panic!("missing vended credentials");
    };
    seed
}

#[test]
fn table_alone_supplies_root_and_get_credential() {
    let mut config = signing_material();
    config.insert("credential".into(), "table-grant".into());
    let seed = vended(parse_rest_delegation(table(config)).unwrap());
    assert_eq!(seed.credentials.len(), 1);
    let root = &seed.credentials[0];
    assert_eq!(root.prefix, StorageCredentialScope::Root);
    assert!(root.refresh_enabled);
    assert!(root.refresh_endpoint.is_none());
    assert_eq!(root.not_after_unix_ms, None);
    assert!(matches!(
        root.endpoint_auth.as_ref(),
        Some(EndpointAuth {
            source: EndpointAuthSource::Table,
            value: EndpointAuthValue::Credential(value),
        }) if value.expose_secret() == "table-grant"
    ));
}

#[test]
fn prefixes_override_independent_layers_and_replace_exact_duplicates_in_place() {
    let catalog = HashMap::from([
        (S3_ACCESS_KEY_ID.into(), "catalog-key".into()),
        (S3_SECRET_ACCESS_KEY.into(), "catalog-secret".into()),
        ("token".into(), "catalog-token".into()),
    ]);
    let delegation = load(json!({
        "config": {
            "s3.secret-access-key": "table-secret",
            "s3.session-token": "table-session",
            "token": "table-token",
            "client.region": "ignored",
            "client.refresh-credentials-enabled": "FaLsE",
            "client.refresh-credentials-endpoint": "table/refresh"
        },
        "storage-credentials": [
            {"prefix":"gs://other", "config":{}},
            {"prefix":"s3a://Bucket/a", "config":{"s3.access-key-id":"first"}},
            {"prefix":"s3n://Bucket/a", "config":{
                "s3.session-token":"second",
                "token":"prefix-token",
                "client.refresh-credentials-enabled":"TrUe",
                "client.refresh-credentials-endpoint":"prefix/refresh"
            }},
            {"prefix":"s3a://Bucket/a", "config":{
                "s3.access-key-id":"last",
                "credential":"lower-priority"
            }},
            {"prefix":"s3a://bucket/a", "config":{}}
        ]
    }));
    let seed = vended(parse_rest_delegation_with_defaults(delegation, &catalog, true).unwrap());
    let [root, first, second, third] = seed.credentials.as_slice() else {
        panic!("expected root and three distinct raw prefixes");
    };
    assert_eq!(root.prefix, StorageCredentialScope::Root);
    assert_eq!(first.prefix.prefix(), Some("s3a://Bucket/a"));
    assert_eq!(first.material.access_key_id.expose_secret(), "last");
    assert_eq!(
        first.material.access_key_secret.expose_secret(),
        "table-secret"
    );
    assert!(!first.refresh_enabled);
    assert_eq!(first.refresh_endpoint.as_deref(), Some("table/refresh"));
    assert!(matches!(
        first.endpoint_auth.as_ref(),
        Some(EndpointAuth {
            source: EndpointAuthSource::Table,
            value: EndpointAuthValue::Token(value),
        }) if value.expose_secret() == "table-token"
    ));
    assert_eq!(second.prefix.prefix(), Some("s3n://Bucket/a"));
    assert_eq!(second.material.access_key_id.expose_secret(), "catalog-key");
    assert!(second.refresh_enabled);
    assert_eq!(second.refresh_endpoint.as_deref(), Some("prefix/refresh"));
    assert!(matches!(
        second.endpoint_auth.as_ref(),
        Some(EndpointAuth {
            source: EndpointAuthSource::Prefix,
            value: EndpointAuthValue::Token(value),
        }) if value.expose_secret() == "prefix-token"
    ));
    assert_eq!(third.prefix.prefix(), Some("s3a://bucket/a"));
    assert_eq!(
        third
            .material
            .session_token
            .as_ref()
            .unwrap()
            .expose_secret(),
        "table-session"
    );
}

#[test]
fn deployment_token_wins_over_a_credential_without_copying_the_token() {
    let mut config = signing_material();
    config.insert("credential".into(), "table-grant".into());
    let seed =
        vended(parse_rest_delegation_with_defaults(table(config), &HashMap::new(), true).unwrap());
    assert!(seed.credentials[0].endpoint_auth.is_none());
}

#[test]
fn partial_table_defaults_are_unavailable_to_independent_credentials_get() {
    let response = json!({
        "config": {
            "s3.access-key-id":"table-key",
            "s3.secret-access-key":"table-secret"
        },
        "storage-credentials": [
            {"prefix":"s3://warehouse/", "config":{"s3.session-token":"prefix-session"}}
        ]
    });
    let seed = vended(parse_rest_delegation(load(response.clone())).unwrap());
    assert_eq!(seed.credentials.len(), 1);
    assert_eq!(seed.credentials[0].prefix.prefix(), Some("s3://warehouse/"));
    let view = scan_complete(
        CredentialsSink::new(),
        &serde_json::to_vec(&response).unwrap(),
    )
    .unwrap();
    assert!(parse_rest_delegation(RestDelegation::new(view.into_credentials())).is_err());
    assert!(
        parse_rest_delegation(load(json!({
            "storage-credentials": [
                {"prefix":"s3://first", "config":signing_material()},
                {"prefix":"s3://second", "config":{"s3.session-token":"token"}}
            ]
        })))
        .is_err()
    );
}

#[test]
fn signed_expiry_and_boolean_settings_are_parsed_without_a_clock() {
    for (text, expected) in [
        ("-9223372036854775808", i64::MIN),
        ("-1", -1),
        ("0", 0),
        ("+9223372036854775807", i64::MAX),
    ] {
        let mut config = signing_material();
        config.insert(S3_SESSION_TOKEN_EXPIRES_AT_MS.into(), text.into());
        let seed = vended(parse_rest_delegation(table(config)).unwrap());
        assert_eq!(seed.credentials[0].not_after_unix_ms, Some(expected));
    }
    for (key, value) in [
        (S3_SESSION_TOKEN_EXPIRES_AT_MS, "-9223372036854775809"),
        (S3_SESSION_TOKEN_EXPIRES_AT_MS, "9223372036854775808"),
        (S3_SESSION_TOKEN_EXPIRES_AT_MS, " 0"),
        (CLIENT_REFRESH_CREDENTIALS_ENABLED, "0"),
        (CLIENT_REFRESH_CREDENTIALS_ENABLED, "1"),
    ] {
        let mut config = signing_material();
        config.insert(key.into(), value.into());
        assert!(parse_rest_delegation(table(config)).is_err());
    }
}
