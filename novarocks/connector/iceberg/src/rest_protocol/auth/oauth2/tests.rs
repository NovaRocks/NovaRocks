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

mod explicit;

const PATH: &str = "/idp/token";

pub(in crate::rest_protocol) fn owner(
    role: ClusterRole,
    server: &TestServer,
    oauth2: IcebergOAuth2DeploymentInput<'_>,
) -> Arc<RestAuthOwner> {
    session_owner(role, server, oauth2, None)
}

fn session_owner(
    role: ClusterRole,
    server: &TestServer,
    oauth2: IcebergOAuth2DeploymentInput<'_>,
    session: Option<&str>,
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
    deployment_owner(
        role,
        server,
        IcebergRestDeploymentAuthentication::OAuth2(oauth2),
        session,
    )
}

fn deployment_owner(
    role: ClusterRole,
    server: &TestServer,
    authentication: IcebergRestDeploymentAuthentication<'_>,
    session: Option<&str>,
) -> Arc<RestAuthOwner> {
    let uri = server.url();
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
        session,
        session_timeout: None,
        vended_credentials_enabled: role == ClusterRole::Worker,
        authentication,
    })
    .unwrap();
    let persistent = PersistentRestConfig::from_properties(&std::collections::HashMap::from([(
        "uri".to_owned(),
        uri,
    )]))
    .unwrap();
    RestAuthOwner::for_deployment(
        &prepared.access.with_catalog_name("warehouse"),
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
async fn both_roles_initialize_with_bearer_and_credential() {
    let server =
        TestServer::start(Script::new().on("POST", PATH, Reply::token("coordinator-session")));
    let input = || IcebergOAuth2DeploymentInput {
        credential: Some("id:role-secret"),
        token: Some("configured-token"),
        ..Default::default()
    };
    let fe = owner(ClusterRole::Coordinator, &server, input());
    let be = owner(ClusterRole::Worker, &server, input());

    assert_eq!(authorization(&be).await, "Bearer coordinator-session");
    assert_eq!(authorization(&fe).await, "Bearer coordinator-session");
    assert_eq!(authorization(&fe).await, "Bearer coordinator-session");
    assert_eq!(authorization(&be).await, "Bearer coordinator-session");

    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 2);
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

// Seed an established session, since initial acquisition now uses the
// configured credential on both roles, independently of renewal policy.
async fn seed_previous(owner: &RestAuthOwner, value: &str) {
    let super::super::Credential::Deployment(role) = &owner.credential else {
        panic!("missing deployment")
    };
    let token = Token::new(
        SecretValue::new(value),
        ACCESS_TOKEN_TYPE.into(),
        Instant::now(),
        None,
    )
    .unwrap();
    role.token
        .get_or_attempt(|_| async move { Ok(token) }.boxed())
        .await
        .unwrap();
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
        seed_previous(&owner, &expired).await;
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
        seed_previous(&owner, &expired).await;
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
    seed_previous(&owner, &expired).await;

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

#[tokio::test]
async fn discovery_applies_defaults_overrides_and_nulls_only_after_bootstrap() {
    let server=TestServer::start(Script::new()
        .on("POST",PATH,Reply::token("opaque-parent"))
        .on("GET","/v1/config",Reply::json(200,&serde_json::json!({
            "defaults":{"oauth2-server-uri":"https://unused.invalid/token","scope":"server","token-refresh-enabled":"false","resource":"unused"},
            "overrides":{"auth.session-timeout-ms":"0","token-exchange-enabled":"false","resource":null,"audience":"next"}
        }))));
    let fe = owner(
        ClusterRole::Coordinator,
        &server,
        IcebergOAuth2DeploymentInput {
            credential: Some("id:secret"),
            token: Some("configured"),
            ..Default::default()
        },
    );
    crate::rest_protocol::configuration::establish(&fe, &Default::default())
        .await
        .unwrap();
    let (policy, config) = fe.effective.get().unwrap();
    assert!(policy.refresh);
    assert!(!policy.exchange);
    assert_eq!(policy.timeout_ms, 0);
    assert_eq!(config.scope.expose_secret(), "server");
    assert_eq!(config.audience.as_deref(), Some("next"));
    assert!(config.resource.is_none());
    assert_eq!(
        server.requests_to("GET", "/v1/config")[0].header("authorization"),
        Some("Bearer opaque-parent")
    );
    assert_eq!(authorization(&fe).await, "Bearer configured");
    let initial = &server.requests_to("POST", PATH)[0];
    assert_eq!(field(&initial.form(), "scope").as_deref(), Some("catalog"));
    assert_eq!(initial.header("x-iceberg-access-delegation"), None);
}

#[tokio::test]
async fn discovery_cannot_redirect_an_oauth_credential() {
    let server=TestServer::start(Script::new().on("GET","/v1/config",
        Reply::json(200,&serde_json::json!({"defaults":{},"overrides":{"oauth2-server-uri":"https://elsewhere.invalid/token"}}))));
    let fe = owner(
        ClusterRole::Coordinator,
        &server,
        IcebergOAuth2DeploymentInput {
            token: Some("configured"),
            ..Default::default()
        },
    );
    assert!(
        crate::rest_protocol::configuration::establish(&fe, &Default::default())
            .await
            .is_err()
    );
    assert!(fe.effective.get().is_none());
}

#[tokio::test]
async fn user_requests_exchange_the_service_actor_and_keep_definer_authority_separate() {
    use novarocks_connector_api::connector::{
        ConnectorRequestContext, read_stack::ConnectorSession,
    };
    use novarocks_resource_api::stop::StopSource;
    let server = TestServer::start(
        Script::new()
            .on_sequence(
                "POST",
                PATH,
                vec![
                    Reply::token("service"),
                    Reply::token("reader"),
                    Reply::token("owner"),
                    Reply::json(403, &serde_json::json!({})),
                ],
            )
            .on(
                "GET",
                "/v1/config",
                Reply::json(
                    200,
                    &serde_json::json!({
                        "defaults":{},"overrides":{"scope":"warehouse:read"}
                    }),
                ),
            ),
    );
    let fe = session_owner(
        ClusterRole::Coordinator,
        &server,
        IcebergOAuth2DeploymentInput {
            credential: Some("role:secret"),
            token: Some("bootstrap"),
            ..Default::default()
        },
        Some("USER"),
    );
    crate::rest_protocol::configuration::establish(&fe, &Default::default())
        .await
        .unwrap();
    assert!(fe.authorization().await.is_err());
    let stop = StopSource::new();
    let caller = ConnectorRequestContext::try_new(
        std::time::Instant::now() + Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_statement_session(
        ConnectorSession::try_new("q-1", "test-user", "UTC", "en", SystemTime::now())
            .unwrap()
            .with_source("cli")
            .with_node_version("reported".into()),
        Arc::new(|_, _| Default::default()),
    );
    let definer = |user: &str| {
        caller
            .clone()
            .with_definer(novarocks_connector_types::ConnectorIdentity::new(user, vec![]).unwrap())
    };
    let owner = definer("owner");
    for (input, expected) in [
        (&caller, "Bearer reader"),
        (&owner, "Bearer owner"),
        (&caller, "Bearer reader"),
    ] {
        let ctx = RequestContext::from_connector(input);
        assert_eq!(fe.authorization_in(&ctx).await.unwrap().unwrap(), expected);
    }
    assert!(
        fe.authorization_in(&RequestContext::from_connector(&definer("denied")))
            .await
            .is_err()
    );
    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[0].header("authorization"),
        Some("Bearer bootstrap")
    );
    for (request, user) in requests[1..].iter().zip(["test-user", "owner", "denied"]) {
        assert_eq!(request.header("authorization"), Some("Bearer service"));
        let form = request.form();
        assert_eq!(field(&form, "actor_token").as_deref(), Some("service"));
        assert_eq!(field(&form, "scope").as_deref(), Some("warehouse:read"));
        let jwt = field(&form, "subject_token").unwrap();
        let payload = URL_SAFE_NO_PAD
            .decode(jwt.split('.').nth(1).unwrap())
            .unwrap();
        let claims: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(claims["sub"], user);
        assert_eq!(claims["source"], "cli");
        assert_eq!(claims["trinoCatalog"], "warehouse");
        assert_eq!(claims["trinoVersion"], "reported");
    }
}
