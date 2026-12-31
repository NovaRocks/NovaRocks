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

//! Production REST session assembly for connector tests.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(crate) use crate::testkit::http::{
    BodyPlan, RecordedRequest, Reply, Script, ScriptedResponse, TestServer,
};

/// Collects recorded requests by `METHOD path` for compact assertions.
pub(crate) fn request_lines(requests: &[RecordedRequest]) -> Vec<String> {
    requests
        .iter()
        .map(|request| format!("{} {}", request.method, request.path()))
        .collect()
}

/// Groups recorded requests by `METHOD path`, counting each.
pub(crate) fn request_counts(requests: &[RecordedRequest]) -> HashMap<String, usize> {
    let mut counts = HashMap::new();
    for line in request_lines(requests) {
        *counts.entry(line).or_insert(0) += 1;
    }
    counts
}

/// Waits on the async runtime until `condition` holds over the recorded
/// requests; panics after `timeout`.
pub(crate) async fn wait_until_requests(
    server: &TestServer,
    timeout: Duration,
    condition: impl Fn(&[RecordedRequest]) -> bool,
) {
    let deadline = Instant::now() + timeout;
    while !condition(&server.requests()) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for requests: {:?}",
            request_lines(&server.requests())
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A coordinator REST session composed with the production auth owner, endpoints
/// and shared establishment gate; no SDK session or probe is constructed.
pub(crate) struct CoordinatorFixture {
    pub(crate) owner: Arc<super::auth::RestAuthOwner>,
    pub(crate) gate: Arc<super::attempt::SessionGate>,
    pub(crate) endpoints: Arc<super::endpoints::RestEndpoints>,
    properties: Arc<HashMap<String, String>>,
}

impl CoordinatorFixture {
    /// `properties` is the persistent definition as handed to upstream
    /// (`uri` included).
    pub(crate) async fn new(
        properties: &[(&str, &str)],
        identity: Option<crate::access_binding::IcebergRestAuthMaterial>,
        http: super::http::RestHttpClient,
    ) -> Self {
        let properties: HashMap<String, String> = properties
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect();
        let persistent = super::auth::PersistentRestConfig::from_properties(&properties)
            .expect("valid persistent REST definition");
        let owner = super::auth::RestAuthOwner::coordinator(identity, persistent, http)
            .expect("valid identity");
        let properties = Arc::new(properties);
        let gate = Arc::new(super::attempt::SessionGate::default());
        let endpoints = Arc::new(super::endpoints::RestEndpoints::new_with_gate(
            Arc::clone(&properties),
            Arc::clone(&owner),
            crate::iceberg::Runtime::try_current().expect("test runtime"),
            None,
            Default::default(),
            true,
            Arc::clone(&gate),
        ));
        Self {
            owner,
            gate,
            properties,
            endpoints,
        }
    }

    pub(crate) async fn ensure_session(
        &self,
    ) -> Result<Arc<super::binding::SessionBinding>, super::attempt::AttemptFailure> {
        super::attempt::ensure_session(&self.owner, &self.gate, &self.properties).await
    }
}

/// An OAuth2 client-credential identity.
pub(crate) fn oauth2_identity(
    client_id: &str,
    client_secret: &str,
) -> crate::access_binding::IcebergRestAuthMaterial {
    crate::access_binding::IcebergRestAuthMaterial::Oauth2 {
        client_id: client_id.to_string(),
        client_secret: novarocks_fs::SecretValue::new(client_secret),
    }
}

/// A bearer-token identity.
pub(crate) fn bearer_identity(token: &str) -> crate::access_binding::IcebergRestAuthMaterial {
    crate::access_binding::IcebergRestAuthMaterial::Bearer {
        token: novarocks_fs::SecretValue::new(token),
    }
}

#[tokio::test]
async fn nonempty_endpoint_list_excludes_undeclared_table_and_namespace_lookups() {
    use crate::iceberg::{NamespaceIdent, TableIdent};
    let server = TestServer::start(Script::new().on(
        "GET",
        "/v1/config",
        Reply::config(&[], &[], Some(&["GET /v1/{prefix}/namespaces"])),
    ));
    let fixture = CoordinatorFixture::new(
        &[("uri", &server.url())],
        None,
        super::http::RestHttpClient::new().unwrap(),
    )
    .await;
    let db = NamespaceIdent::new("db".into());
    let table = TableIdent::new(db.clone(), "t".into());
    for result in [
        fixture
            .endpoints
            .namespace_exists_in(&db, &super::http::RequestContext::for_read())
            .await,
        fixture.endpoints.table_exists(&table).await,
    ] {
        assert_eq!(
            result.unwrap_err().kind(),
            novarocks_connector_types::ConnectorErrorKind::Unsupported
        );
    }
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn view_endpoint_declarations_override_fallback_and_do_not_grant_storage_table_writes() {
    use super::endpoints::{LIST_VIEWS, LOAD_VIEW};
    use crate::catalog_config::{
        REST_VIEW_ENDPOINTS_ENABLED_PROPERTY, REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
    };
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use novarocks_connector_types::ConnectorErrorKind;
    for (fallback, local_storage, advertised, expected) in [
        (false, false, None, (false, false)),
        (true, true, None, (true, true)),
        (
            false,
            true,
            Some(&[LIST_VIEWS, LOAD_VIEW][..]),
            (true, true),
        ),
        (true, false, Some(&[][..]), (true, true)),
    ] {
        let declared = advertised.is_some_and(|set| !set.is_empty());
        let view_path = "/v1/namespaces/db/views/v";
        let server = TestServer::start(
            Script::new()
                .on(
                    "GET",
                    "/v1/config",
                    Reply::config(
                        &[],
                        &[(REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, "true")],
                        advertised,
                    ),
                )
                .on("GET", view_path, Reply::status(404))
                .on("HEAD", view_path, Reply::status(404)),
        );
        let endpoints = CoordinatorFixture::new(
            &[
                ("uri", &server.url()),
                (
                    REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
                    if fallback { "true" } else { "false" },
                ),
                (
                    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
                    if local_storage { "true" } else { "false" },
                ),
            ],
            None,
            super::http::RestHttpClient::new().unwrap(),
        )
        .await
        .endpoints;
        let effective = endpoints
            .view_capabilities(&super::http::RequestContext::for_read())
            .await
            .unwrap();
        assert_eq!((effective.list, effective.load), expected);
        assert_eq!(effective.storage_table, local_storage);
        assert_eq!(effective.create, fallback && !declared);
        let result = endpoints
            .view_exists(&TableIdent::new(
                NamespaceIdent::new("db".into()),
                "v".into(),
            ))
            .await;
        if effective.load {
            assert!(!result.unwrap());
            assert_eq!(
                server.count(if declared { "GET" } else { "HEAD" }, view_path),
                1
            );
        } else {
            assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::Unsupported);
            assert_eq!(
                server.count("GET", view_path) + server.count("HEAD", view_path),
                0
            );
        }
    }
}

#[test]
fn panicked_connection_actor_closes_the_peer_before_server_shutdown() {
    let server = TestServer::start(Script::new().on_fn("GET", "/panic", |_, _| {
        panic!("Injected fixture handler panic");
    }));
    let mut peer = TcpStream::connect(server.url().trim_start_matches("http://")).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    peer.write_all(b"GET /panic HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut first = [0u8; 1];
    match peer.read(&mut first) {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            ) => {}
        other => {
            panic!("Panicked actor must close its peer without waiting for the server: {other:?}")
        }
    }
    assert_eq!(server.count("GET", "/panic"), 1);
}
