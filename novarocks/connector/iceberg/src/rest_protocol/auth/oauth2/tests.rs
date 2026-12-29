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

use std::sync::Arc;

use super::*;
use crate::catalog_config::{
    IcebergDeploymentText, IcebergOAuth2DeploymentInput, IcebergRestDeploymentAuthentication,
    IcebergRestDeploymentInput, prepare_role_rest_deployment_configuration,
};
use crate::rest_protocol::http::RestHttpClient;
use crate::rest_protocol::test_server::{Reply, Script, TestServer, wait_until_requests};

const PATH: &str = "/idp/token";

fn owner(
    role: ClusterRole,
    server: &TestServer,
    oauth2: IcebergOAuth2DeploymentInput<'_>,
) -> Arc<RestAuthOwner> {
    let uri = server.url();
    let endpoint = format!("{uri}{PATH}");
    let oauth2 = IcebergOAuth2DeploymentInput {
        server_uri: Some(IcebergDeploymentText {
            value: &endpoint,
            sensitive: true,
        }),
        ..oauth2
    };
    let prepared = prepare_role_rest_deployment_configuration(IcebergRestDeploymentInput {
        role,
        uri: Some(IcebergDeploymentText {
            value: &uri,
            sensitive: false,
        }),
        warehouse: None,
        prefix: None,
        http_headers: None,
        server_routing_headers: None,
        allowed_credential_origins: Default::default(),
        session: None,
        session_timeout: None,
        vended_credentials_enabled: role == ClusterRole::Worker,
        authentication: IcebergRestDeploymentAuthentication::OAuth2(oauth2),
    })
    .unwrap();
    let persistent = PersistentRestConfig::from_properties(&std::collections::HashMap::from([(
        "uri".to_owned(),
        uri,
    )]))
    .unwrap();
    RestAuthOwner::for_deployment(
        role,
        prepared.access.oauth2(),
        persistent,
        RestHttpClient::with_timeouts(Duration::from_secs(2), Duration::from_secs(5)).unwrap(),
        None,
    )
    .unwrap()
}

async fn authorization(owner: &RestAuthOwner) -> HeaderValue {
    let header = owner.authorization().await.unwrap().unwrap();
    assert!(header.is_sensitive());
    header
}

fn field(form: &[(String, String)], key: &str) -> Option<String> {
    form.iter().find_map(|(k, v)| (k == key).then(|| v.clone()))
}

fn bearer_jwt(exp: i64) -> String {
    let claims = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp}}}"#));
    format!("header.{claims}.signature")
}

#[tokio::test]
async fn secret_only_omits_client_id_and_opaque_token_is_reused() {
    let server = TestServer::start(Script::new().on("POST", PATH, Reply::token("opaque-result")));
    let owner = owner(
        ClusterRole::Coordinator,
        &server,
        IcebergOAuth2DeploymentInput {
            credential: Some("local-secret"),
            scope: Some("catalog:read"),
            ..Default::default()
        },
    );
    assert_eq!(authorization(&owner).await, "Bearer opaque-result");
    assert_eq!(authorization(&owner).await, "Bearer opaque-result");

    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].header("authorization"), None);
    assert_eq!(
        requests[0].form(),
        [
            ("client_secret".to_owned(), "local-secret".to_owned()),
            ("grant_type".to_owned(), "client_credentials".to_owned()),
            ("scope".to_owned(), "catalog:read".to_owned()),
        ]
    );
    let debug = format!("{owner:?}");
    for value in ["local-secret", "catalog:read", "opaque-result", PATH] {
        assert!(!debug.contains(value), "{debug}");
    }
}

#[tokio::test]
async fn coordinator_initializes_with_bearer_and_credential_while_backend_uses_its_bearer() {
    let server =
        TestServer::start(Script::new().on("POST", PATH, Reply::token("coordinator-session")));
    let input = || IcebergOAuth2DeploymentInput {
        credential: Some("id:role-secret"),
        token: Some("configured-token"),
        ..Default::default()
    };
    let fe = owner(ClusterRole::Coordinator, &server, input());
    let be = owner(ClusterRole::Worker, &server, input());

    assert_eq!(authorization(&be).await, "Bearer configured-token");
    assert!(server.requests().is_empty());
    assert_eq!(authorization(&fe).await, "Bearer coordinator-session");
    assert_eq!(authorization(&fe).await, "Bearer coordinator-session");
    assert_eq!(authorization(&be).await, "Bearer configured-token");

    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 1);
    let post = &requests[0];
    assert_eq!(
        post.header("authorization"),
        Some("Bearer configured-token")
    );
    assert_eq!(
        post.form(),
        [
            ("client_id".to_owned(), "id".to_owned()),
            ("client_secret".to_owned(), "role-secret".to_owned()),
            ("grant_type".to_owned(), "client_credentials".to_owned()),
            ("scope".to_owned(), "catalog".to_owned()),
        ]
    );
}

#[tokio::test]
async fn expired_bearer_uses_only_the_selected_renewal_grant() {
    let expired = bearer_jwt(1);
    for exchange_enabled in [true, false] {
        let server = TestServer::start(Script::new().on("POST", PATH, Reply::token("renewed")));
        let owner = owner(
            ClusterRole::Worker,
            &server,
            IcebergOAuth2DeploymentInput {
                credential: Some("id:local-secret"),
                token: Some(&expired),
                token_exchange_enabled: Some(exchange_enabled),
                ..Default::default()
            },
        );
        assert_eq!(authorization(&owner).await, "Bearer renewed");

        let requests = server.requests_to("POST", PATH);
        assert_eq!(requests.len(), 1);
        let post = &requests[0];
        let form = post.form();
        let auth = format!("Basic {}", STANDARD.encode("id:local-secret"));
        if exchange_enabled {
            assert_eq!(post.header("authorization"), Some(auth.as_str()));
            assert_eq!(
                field(&form, "grant_type").as_deref(),
                Some(TOKEN_EXCHANGE_GRANT)
            );
            assert_eq!(
                field(&form, "subject_token").as_deref(),
                Some(expired.as_str())
            );
            assert_eq!(
                field(&form, "subject_token_type").as_deref(),
                Some(ACCESS_TOKEN_TYPE)
            );
            assert_eq!(field(&form, "client_secret"), None);
        } else {
            assert_eq!(post.header("authorization"), None);
            assert_eq!(
                field(&form, "grant_type").as_deref(),
                Some("client_credentials")
            );
            assert_eq!(
                field(&form, "client_secret").as_deref(),
                Some("local-secret")
            );
            assert_eq!(field(&form, "subject_token"), None);
        }
    }
}

#[tokio::test]
async fn disabled_refresh_and_unrenewable_expired_bearer_send_nothing() {
    let expired = bearer_jwt(1);
    let server = TestServer::start(Script::new());
    for (credential, refresh) in [(Some("secret"), Some(false)), (None, None)] {
        let owner = owner(
            ClusterRole::Worker,
            &server,
            IcebergOAuth2DeploymentInput {
                credential,
                token: Some(&expired),
                token_refresh_enabled: refresh,
                ..Default::default()
            },
        );
        let failure = owner.authorization().await.unwrap_err();
        assert_eq!(failure.step, BindingFailure::TokenUnavailable);
        assert_eq!(
            failure.original.unwrap().kind(),
            ConnectorErrorKind::PermissionDenied
        );
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn known_expiry_renewal_shares_one_attempt_and_respects_issued_token_type() {
    const ISSUED_TYPE: &str = "urn:ietf:params:oauth:token-type:jwt";
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        PATH,
        vec![
            Reply::json(
                200,
                &serde_json::json!({
                    "access_token": "issued-token",
                    "token_type": "Bearer",
                    "issued_token_type": ISSUED_TYPE,
                    "expires_in": 1,
                }),
            ),
            Reply::token("renewed").with_delay(Duration::from_millis(100)),
        ],
    ));
    let owner = owner(
        ClusterRole::Worker,
        &server,
        IcebergOAuth2DeploymentInput {
            credential: Some("local-secret"),
            ..Default::default()
        },
    );
    assert_eq!(authorization(&owner).await, "Bearer issued-token");
    tokio::time::sleep(Duration::from_millis(1050)).await;

    let handles: Vec<_> = (0..16)
        .map(|_| {
            let owner = Arc::clone(&owner);
            tokio::spawn(async move { authorization(&owner).await })
        })
        .collect();
    for handle in handles {
        assert_eq!(handle.await.unwrap(), "Bearer renewed");
    }
    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 2);
    let post = &requests[1];
    let auth = format!("Basic {}", STANDARD.encode("local-secret"));
    assert_eq!(post.header("authorization"), Some(auth.as_str()));
    assert_eq!(
        field(&post.form(), "subject_token_type").as_deref(),
        Some(ISSUED_TYPE)
    );
    assert_eq!(
        field(&post.form(), "subject_token").as_deref(),
        Some("issued-token")
    );
}

#[tokio::test]
async fn cancelling_an_unobserved_renewal_cannot_install_its_result() {
    let expired = bearer_jwt(1);
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        PATH,
        vec![
            Reply::token("cancelled-renewal").with_delay(Duration::from_millis(250)),
            Reply::token("next-renewal"),
        ],
    ));
    let owner = owner(
        ClusterRole::Worker,
        &server,
        IcebergOAuth2DeploymentInput {
            credential: Some("local-secret"),
            token: Some(&expired),
            ..Default::default()
        },
    );

    let task = tokio::spawn({
        let owner = Arc::clone(&owner);
        async move { owner.authorization().await }
    });
    wait_until_requests(&server, Duration::from_secs(2), |requests| {
        !requests.is_empty()
    })
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    assert_eq!(authorization(&owner).await, "Bearer next-renewal");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(authorization(&owner).await, "Bearer next-renewal");
    assert_eq!(server.count("POST", PATH), 2);
}
