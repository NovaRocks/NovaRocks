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

//! Inspect the private response-local delegation before the public connector
//! consumes it. The full and streaming decoders must preserve the same scope.

use super::{Reply, Script, TestServer, generation, load_response, table};
use crate::loaded_table::{
    EndpointAuth, EndpointAuthSource, EndpointAuthValue, IcebergAccessDelegation,
    parse_rest_delegation,
};
use crate::rest_protocol::deferred::FrozenLoadTable;
use crate::rest_protocol::json::scan_complete;
use crate::rest_protocol::minimal_view::{BackendAcquisitionSink, CredentialsSink};
use crate::rest_protocol::wire::LoadTableResult;
use serde_json::json;

#[tokio::test]
async fn both_endpoints_preserve_the_final_config_key_and_full_prefix_list() {
    let mut response = load_response(false);
    let last = format!("s3://warehouse/{}", "目录/".repeat(3200));
    let entries = (0..65)
        .map(|i| {
            let mut config = json!({
                "s3.access-key-id":"access",
                "s3.secret-access-key":"secret"
            });
            for key in 0..62 {
                config[format!("extra-{key}")] = json!("ignored");
            }
            config["s3.session-token"] = json!(format!("session-{i}"));
            let prefix = if i == 64 {
                last.clone()
            } else {
                format!("s3://warehouse/db/{i}")
            };
            json!({"prefix":prefix,"config":config})
        })
        .collect::<Vec<_>>();
    response["storage-credentials"] = json!(entries);
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on(
                "GET",
                "/v1/namespaces/db/tables/t",
                Reply::json(200, &response),
            )
            .on("GET", "/credentials", Reply::json(200, &response)),
    );
    let endpoints = generation(&server, &[], None).await;
    let (_, full) = endpoints.load_table(&table("t"), true).await.unwrap();
    let (_, minimal) = endpoints.load_table_credentials(&table("t")).await.unwrap();
    let get = endpoints
        .load_credentials(&format!("{}/credentials", server.url()))
        .await
        .unwrap();
    for delegation in [full, minimal, get] {
        let IcebergAccessDelegation::Vended(seed) = parse_rest_delegation(delegation).unwrap()
        else {
            panic!("expected signed S3 access");
        };
        assert_eq!(seed.credentials.len(), 65);
        let item = &seed.credentials[64];
        assert_eq!(item.prefix.prefix(), Some(last.as_str()));
        assert_eq!(
            item.material
                .session_token
                .as_ref()
                .unwrap()
                .expose_secret(),
            "session-64"
        );
    }
}

#[tokio::test]
async fn frozen_and_streamed_loads_retain_the_same_table_defaults() {
    let mut response = load_response(false);
    response["config"] = json!({
        "s3.access-key-id":"access",
        "s3.secret-access-key":"secret",
        "s3.session-token-expires-at-ms":"-1",
        "client.refresh-credentials-endpoint":"v1/refresh",
        "token":"table-token"
    });
    response["storage-credentials"] = json!([{
        "prefix":"s3://warehouse/db/t",
        "config":{"s3.session-token":"session", "credential":"prefix-grant"}
    }]);
    let runtime = crate::iceberg::Runtime::try_current().unwrap();
    for staged in [false, true] {
        if staged {
            response["metadata-location"] = serde_json::Value::Null;
        }
        let bytes = serde_json::to_vec(&response).unwrap();
        let decoded: LoadTableResult = serde_json::from_slice(&bytes).unwrap();
        assert!(!format!("{decoded:?}").contains("table-token"));
        let (_, full) = FrozenLoadTable::from_response(table("t"), decoded, runtime.clone());
        let (_, config, entries) = scan_complete(BackendAcquisitionSink::new(), &bytes)
            .unwrap()
            .into_parts();
        let minimal = crate::rest_protocol::deferred::RestDelegation::new(entries)
            .with_file_properties(config);
        for delegation in [full, minimal] {
            assert!(!format!("{delegation:?}").contains("table-token"));
            let IcebergAccessDelegation::Vended(seed) = parse_rest_delegation(delegation).unwrap()
            else {
                panic!("expected signed S3 access");
            };
            let [item] = seed.credentials.as_slice() else {
                panic!("incomplete defaults cannot produce a root");
            };
            assert_eq!(item.material.access_key_id.expose_secret(), "access");
            assert_eq!(item.not_after_unix_ms, Some(-1));
            assert_eq!(item.refresh_endpoint.as_deref(), Some("v1/refresh"));
            assert!(matches!(
                item.endpoint_auth.as_ref(),
                Some(EndpointAuth {
                    source: EndpointAuthSource::Table,
                    value: EndpointAuthValue::Token(value),
                }) if value.expose_secret() == "table-token"
            ));
        }
    }
}

#[test]
fn config_keys_must_be_unique_within_each_layer() {
    let metadata = &load_response(false)["metadata"];
    for properties in [
        r#""config":{"token":"a","token":"b"}"#,
        r#""config":{},"config":{}"#,
        r#""storage-credentials":[{"prefix":"s3://b","config":{"k":"a","k":"b"}}]"#,
    ] {
        let document = format!(r#"{{"metadata":{metadata},{properties}}}"#);
        assert!(serde_json::from_str::<LoadTableResult>(&document).is_err());
        assert!(scan_complete(BackendAcquisitionSink::new(), document.as_bytes()).is_err());
        if properties.starts_with(r#""storage-credentials""#) {
            assert!(scan_complete(CredentialsSink::new(), document.as_bytes()).is_err());
        }
    }
}
