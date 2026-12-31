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
use crate::rest_protocol::configuration::{establish, establish_in};
use novarocks_connector_api::connector::{ConnectorRequestContext, read_stack::ConnectorSession};
use novarocks_connector_types::{CatalogCredentials, ExtraCredentials};
use novarocks_resource_api::stop::StopSource;

const ID_TOKEN: &str = "urn:ietf:params:oauth:token-type:id_token";

fn credentials(items: &[(&str, &str)]) -> CatalogCredentials {
    let mut fields = ExtraCredentials::default();
    for (key, value) in items {
        fields.insert((*key).into(), (*value).into());
    }
    fields.catalog_credentials().unwrap()
}

fn caller(stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + Duration::from_secs(600),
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
    )
}

fn script() -> Script {
    Script::new().on(
        "GET",
        "/v1/config",
        Reply::config(
            &[],
            &[
                ("scope", "warehouse:read"),
                ("audience", "catalog-service"),
                ("resource", "warehouse"),
            ],
            None,
        ),
    )
}

fn expiring() -> Reply {
    Reply::json(
        200,
        &serde_json::json!({
            "access_token": "first-client-grant",
            "token_type": "bearer",
            "expires_in": 100,
        }),
    )
}

// Advance only between requests, keeping the loopback server on real time.
async fn elapse(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

fn deployment(exchange: bool) -> IcebergOAuth2DeploymentInput<'static> {
    IcebergOAuth2DeploymentInput {
        token: Some("parent"),
        token_exchange_enabled: Some(exchange),
        ..Default::default()
    }
}

async fn user(server: &TestServer, exchange: bool) -> Arc<RestAuthOwner> {
    let owner = session_owner(
        ClusterRole::Coordinator,
        server,
        deployment(exchange),
        Some("USER"),
    );
    establish(&owner, &Default::default()).await.unwrap();
    owner
}

#[tokio::test]
async fn generated_jwt_collision_is_a_user_context_error_even_with_anonymous_auth() {
    let server = TestServer::start(script());
    let stop = StopSource::new();
    let original = caller(&stop).with_catalog_credentials(Some(credentials(&[
        ("token", "not-selected"),
        (JWT_TYPE, "conflicting-value"),
    ])));
    for session in ["USER", "NONE"] {
        for oauth in [false, true] {
            let owner = if oauth {
                session_owner(
                    ClusterRole::Coordinator,
                    &server,
                    deployment(true),
                    Some(session),
                )
            } else {
                deployment_owner(
                    ClusterRole::Coordinator,
                    &server,
                    IcebergRestDeploymentAuthentication::None,
                    Some(session),
                )
            };
            let ctx = RequestContext::from_connector(&original);
            establish_in(&owner, &Default::default(), &ctx)
                .await
                .unwrap();
            let result = owner.authorization_in(&ctx).await;
            if session == "USER" {
                let error = result.unwrap_err().original.unwrap();
                assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
                assert!(!error.message().contains("conflicting-value"));
            } else {
                assert_eq!(
                    result.unwrap().as_ref().map(|v| v.to_str().unwrap()),
                    oauth.then_some("Bearer parent")
                );
            }
        }
    }
    assert_eq!(server.count("POST", PATH), 0);
}

#[tokio::test]
async fn direct_grant_does_not_require_a_live_catalog_parent_or_try_lower_priority_keys() {
    let server = TestServer::start(Script::new().on(
        "GET",
        "/v1/config",
        Reply::config(&[], &[("token-expires-in-ms", "0")], None),
    ));
    let owner = user(&server, true).await;
    let stop = StopSource::new();
    let original = caller(&stop);
    let ctx = |token: &str| {
        RequestContext::from_connector(&original).with_catalog_credentials(Some(credentials(&[
            ("credential", "client:secret"),
            (ID_TOKEN, "subject"),
            ("token", token),
        ])))
    };
    for (token, expected) in [("first", "Bearer first"), ("next", "Bearer next")] {
        let header = owner.authorization_in(&ctx(token)).await.unwrap().unwrap();
        assert!(header.is_sensitive());
        assert_eq!(header, expected);
    }
    for token in ["", &bearer_jwt(1)] {
        let error = owner.authorization_in(&ctx(token)).await.unwrap_err();
        assert!(
            error
                .original
                .unwrap()
                .message()
                .contains("Update Iceberg REST catalog credentials")
        );
    }
    assert!(
        owner
            .authorization_in(&RequestContext::from_connector(&original))
            .await
            .is_err()
    );
    assert_eq!(server.count("POST", PATH), 0);
}

#[tokio::test]
async fn client_inherits_parent_parameters_and_renews_only_with_its_own_credential() {
    for exchange in [false, true] {
        let server = TestServer::start(script().on_sequence(
            "POST",
            PATH,
            vec![expiring(), Reply::token("renewed")],
        ));
        let owner = user(&server, exchange).await;
        let stop = StopSource::new();
        let original = caller(&stop).with_catalog_credentials(Some(credentials(&[
            (ID_TOKEN, "unused"),
            ("credential", " client : secret:part "),
        ])));
        let ctx = RequestContext::from_connector(&original);
        let other = RequestContext::from_connector(&original);
        let (one, two) = tokio::join!(owner.authorization_in(&ctx), owner.authorization_in(&other));
        assert_eq!(one.unwrap().unwrap(), "Bearer first-client-grant");
        assert_eq!(two.unwrap().unwrap(), "Bearer first-client-grant");
        assert_eq!(server.count("POST", PATH), 1);
        drop(ctx);
        drop(other);
        elapse(101).await;
        let fresh = RequestContext::from_connector(&original);
        assert_eq!(
            owner.authorization_in(&fresh).await.unwrap().unwrap(),
            "Bearer renewed"
        );
        let requests = server.requests_to("POST", PATH);
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].header("authorization"), Some("Bearer parent"));
        for request in &requests {
            let form = request.form();
            assert_eq!(field(&form, "scope").as_deref(), Some("warehouse:read"));
            assert_eq!(field(&form, "audience").as_deref(), Some("catalog-service"));
            assert_eq!(field(&form, "resource").as_deref(), Some("warehouse"));
        }
        let first = requests[0].form();
        assert_eq!(field(&first, "client_id").as_deref(), Some("client"));
        assert_eq!(
            field(&first, "client_secret").as_deref(),
            Some("secret:part")
        );
        assert_eq!(
            field(&first, "grant_type").as_deref(),
            Some("client_credentials")
        );
        let renewal = &requests[1];
        if exchange {
            let basic = format!("Basic {}", STANDARD.encode("client:secret:part"));
            assert_eq!(renewal.header("authorization"), Some(basic.as_str()));
            assert_eq!(
                field(&renewal.form(), "subject_token").as_deref(),
                Some("first-client-grant")
            );
            assert_eq!(
                field(&renewal.form(), "grant_type").as_deref(),
                Some(TOKEN_EXCHANGE_GRANT)
            );
        } else {
            assert_eq!(renewal.header("authorization"), None);
            assert_eq!(renewal.form(), first);
        }
    }
}

#[tokio::test]
async fn typed_subject_uses_parent_actor_and_never_retries_a_rejected_choice() {
    let server = TestServer::start(script().on_sequence(
        "POST",
        PATH,
        vec![Reply::token("user"), Reply::status(403)],
    ));
    let owner = user(&server, false).await;
    let stop = StopSource::new();
    let original = caller(&stop);
    let ctx =
        RequestContext::from_connector(&original).with_catalog_credentials(Some(credentials(&[
            (ACCESS_TOKEN_TYPE, "second"),
            (ID_TOKEN, "first"),
        ])));
    assert_eq!(
        owner.authorization_in(&ctx).await.unwrap().unwrap(),
        "Bearer user"
    );
    let input = credentials(&[(ACCESS_TOKEN_TYPE, "refused")]);
    let cache = Arc::downgrade(&input.get_or_insert_with(sessions::RequestSessions::default));
    let refused = RequestContext::from_connector(&original).with_catalog_credentials(Some(input));
    let error = owner.authorization_in(&refused).await.unwrap_err();
    assert_eq!(error.step, BindingFailure::TokenRejected);
    assert!(!format!("{error:?}").contains("refused"));
    drop(refused);
    assert!(cache.upgrade().is_none());
    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 2);
    for (request, (subject, kind)) in requests
        .iter()
        .zip([("first", ID_TOKEN), ("refused", ACCESS_TOKEN_TYPE)])
    {
        assert_eq!(request.header("authorization"), Some("Bearer parent"));
        let form = request.form();
        assert_eq!(field(&form, "actor_token").as_deref(), Some("parent"));
        assert_eq!(field(&form, "subject_token").as_deref(), Some(subject));
        assert_eq!(field(&form, "subject_token_type").as_deref(), Some(kind));
    }
}

#[tokio::test]
async fn identical_extra_fields_do_not_share_a_child_across_requests_or_generations() {
    let server = TestServer::start(script().on_sequence(
        "POST",
        PATH,
        vec![
            Reply::token("one"),
            Reply::token("two"),
            Reply::token("three"),
        ],
    ));
    let owner = user(&server, true).await;
    let other = user(&server, true).await;
    let stop = StopSource::new();
    let original = caller(&stop);
    let input = || credentials(&[("credential", "secret-only")]);
    let request = RequestContext::from_connector(&original).with_catalog_credentials(Some(input()));
    let next = RequestContext::from_connector(&original).with_catalog_credentials(Some(input()));
    for (role, context, expected) in [
        (&owner, &request, "Bearer one"),
        (&other, &request, "Bearer two"),
        (&owner, &next, "Bearer three"),
        (&owner, &request, "Bearer one"),
    ] {
        assert_eq!(
            role.authorization_in(context).await.unwrap().unwrap(),
            expected
        );
    }
    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 3);
    for request in requests {
        assert!(field(&request.form(), "client_id").is_none());
        assert_eq!(
            field(&request.form(), "client_secret").as_deref(),
            Some("secret-only")
        );
    }
}

#[tokio::test]
async fn object_finalization_reuses_the_original_client_and_ignores_object_credential() {
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use crate::rest_protocol::endpoints::RestEndpoints;

    let server = TestServer::start(script().on_sequence(
        "POST",
        PATH,
        vec![expiring(), Reply::token("original-renewal")],
    ));
    let owner = user(&server, false).await;
    let endpoints = RestEndpoints::new(
        Arc::new([("uri".into(), server.url())].into()),
        owner.clone(),
        crate::iceberg::Runtime::try_current().unwrap(),
        None,
        Default::default(),
        false,
    );
    let stop = StopSource::new();
    let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    let input = credentials(&[("credential", "original:secret")]);
    let cache = Arc::downgrade(&input.get_or_insert_with(sessions::RequestSessions::default));
    let request = caller(&stop).with_catalog_credentials(Some(input));
    let ctx = RequestContext::from_connector(&request);
    owner.authorization_in(&ctx).await.unwrap();
    endpoints
        .bind_object(
            &ctx,
            &table,
            false,
            &[("credential".into(), "unrelated".into())].into(),
        )
        .await
        .unwrap();
    let session = endpoints.object_session(&ctx, &table, false).unwrap();
    drop(ctx);
    drop(request);
    assert!(cache.upgrade().is_some());
    elapse(101).await;
    let finishing = RequestContext::from_connector(&caller(&stop));
    let mut headers = HeaderMap::new();
    session
        .authorize(&owner, &finishing, &mut headers)
        .await
        .unwrap();
    assert_eq!(headers[AUTHORIZATION], "Bearer original-renewal");
    drop(session);
    drop(finishing);
    assert!(cache.upgrade().is_none());
    elapse(101).await;
    let requests = server.requests_to("POST", PATH);
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert_eq!(
            field(&request.form(), "client_id").as_deref(),
            Some("original")
        );
    }
}

#[tokio::test]
async fn abandoned_explicit_request_cannot_keep_or_repopulate_an_idle_catalog_grant() {
    let server = TestServer::start(script().on_sequence(
        "POST",
        PATH,
        vec![
            Reply::token("late").with_delay(Duration::from_millis(150)),
            Reply::token("new"),
        ],
    ));
    let owner = user(&server, true).await;
    let stop = StopSource::new();
    let original = caller(&stop);
    let input = credentials(&[("credential", "first")]);
    let cache = Arc::downgrade(&input.get_or_insert_with(sessions::RequestSessions::default));
    let request = RequestContext::from_connector(&original).with_catalog_credentials(Some(input));
    let task = tokio::spawn({
        let owner = owner.clone();
        async move { owner.authorization_in(&request).await }
    });
    wait_until_requests(&server, Duration::from_secs(2), |requests| {
        requests.iter().any(|r| r.method == "POST")
    })
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(cache.upgrade().is_none());
    let next = RequestContext::from_connector(&original)
        .with_catalog_credentials(Some(credentials(&[("credential", "second")])));
    assert_eq!(
        owner.authorization_in(&next).await.unwrap().unwrap(),
        "Bearer new"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        owner.authorization_in(&next).await.unwrap().unwrap(),
        "Bearer new"
    );
    assert_eq!(server.count("POST", PATH), 2);
}

#[tokio::test]
async fn definer_and_standalone_file_requests_do_not_build_the_invokers_user_context() {
    use crate::loaded_table::{EndpointAuth, EndpointAuthSource, EndpointAuthValue};

    let server = TestServer::start(script().on("POST", PATH, Reply::token("definer")));
    let owner = user(&server, true).await;
    let stop = StopSource::new();
    let request =
        caller(&stop).with_catalog_credentials(Some(credentials(&[(JWT_TYPE, "conflict")])));
    let file = RequestContext::from_connector(&request).for_credentials(Some(EndpointAuth {
        source: EndpointAuthSource::Prefix,
        value: EndpointAuthValue::Token(SecretValue::new("prefix")),
    }));
    assert_eq!(
        owner.authorization_in(&file).await.unwrap().unwrap(),
        "Bearer prefix"
    );
    let definer = request
        .clone()
        .with_definer(request.access_identity().unwrap().clone());
    let ctx = RequestContext::from_connector(&definer);
    assert_eq!(
        owner.authorization_in(&ctx).await.unwrap().unwrap(),
        "Bearer definer"
    );
    assert_eq!(server.count("POST", PATH), 1);
    assert!(
        owner
            .authorization_in(&RequestContext::from_connector(&request))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn disabled_refresh_does_not_reacquire_an_expired_explicit_grant() {
    let server = TestServer::start(script().on("POST", PATH, expiring()));
    let owner = session_owner(
        ClusterRole::Coordinator,
        &server,
        IcebergOAuth2DeploymentInput {
            token_refresh_enabled: Some(false),
            ..deployment(true)
        },
        Some("USER"),
    );
    establish(&owner, &Default::default()).await.unwrap();
    let stop = StopSource::new();
    let original = caller(&stop)
        .with_catalog_credentials(Some(credentials(&[("credential", "client:secret")])));
    let ctx = RequestContext::from_connector(&original);
    owner.authorization_in(&ctx).await.unwrap();
    elapse(101).await;
    let failure = owner.authorization_in(&ctx).await.unwrap_err();
    assert!(
        failure
            .original
            .unwrap()
            .message()
            .contains("Update Iceberg REST catalog credentials")
    );
    assert_eq!(server.count("POST", PATH), 1);
}

#[tokio::test]
async fn explicit_table_refusal_is_a_target_denial_without_another_grant() {
    use crate::catalog::TableLoadError;
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use crate::rest_protocol::endpoints::RestEndpoints;
    let path = "/v1/namespaces/db/tables/t";
    let server = TestServer::start(script().on("GET", path, Reply::status(401)));
    let owner = session_owner(
        ClusterRole::Coordinator,
        &server,
        deployment(true),
        Some("USER"),
    );
    let endpoints = RestEndpoints::new(
        Arc::new([("uri".into(), server.url())].into()),
        owner,
        crate::iceberg::Runtime::try_current().unwrap(),
        None,
        Default::default(),
        false,
    );
    let stop = StopSource::new();
    let request = caller(&stop).with_catalog_credentials(Some(credentials(&[
        ("token", "rejected-input"),
        ("credential", "unused"),
    ])));
    let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    let ctx = RequestContext::from_connector(&request);
    let Err(TableLoadError::Target(failure)) = endpoints
        .load_table_with_snapshots_in(&table, false, Default::default(), &ctx)
        .await
    else {
        panic!("expected a table authorization failure");
    };
    assert_eq!(failure.kind(), ConnectorErrorKind::PermissionDenied);
    assert!(
        failure
            .message()
            .contains("update the supplied catalog credentials")
    );
    assert!(!failure.message().contains("rejected-input"));
    assert_eq!(server.count("GET", path), 1);
    assert_eq!(server.count("POST", PATH), 0);
}
