// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::{ConnectorRequestContext, read_stack::ConnectorSession};
use novarocks_resource_api::stop::StopSource;
use reqwest::{Method, Url};

use crate::catalog_config::{
    IcebergDeploymentText, IcebergRestDeploymentAuthentication, IcebergRestDeploymentInput,
    declarations::RestSecurity, prepare_role_rest_deployment_configuration,
};
use crate::iceberg::{NamespaceIdent, TableIdent};
use crate::rest_protocol::auth::{PersistentRestConfig, bearer_value};
use crate::rest_protocol::endpoints::RestEndpoints;
use crate::rest_protocol::http::{RequestContext, RestHttpClient};
use crate::rest_protocol::test_server::{Reply, Script, TestServer};

const TOKEN_PATH: &str = "/v1/oauth/tokens";
const JWT: &str = "urn:ietf:params:oauth:token-type:jwt";

mod vended;

fn deployment(
    uri: &str,
    session: &str,
    role: ClusterRole,
    vending: bool,
) -> crate::catalog_config::PreparedIcebergRestDeployment {
    let mut prepared = prepare_role_rest_deployment_configuration(IcebergRestDeploymentInput {
        role,
        uri: Some(IcebergDeploymentText {
            value: uri,
            sensitive: false,
        }),
        warehouse: None,
        prefix: None,
        http_headers: None,
        server_routing_headers: None,
        allowed_credential_origins: Default::default(),
        session: Some(session),
        session_timeout: None,
        vended_credentials_enabled: vending,
        authentication: IcebergRestDeploymentAuthentication::None,
    })
    .unwrap();
    prepared
        .access
        .configure_client(RestSecurity::SigV4, |key| match key {
            "s3.aws-access-key" if role == ClusterRole::Worker => Some("worker-id"),
            "s3.aws-access-key" => Some("rest-id"),
            "s3.aws-secret-key" => Some("rest-test-secret"),
            "s3.region" => Some("us-east-1"),
            "iceberg.rest-catalog.signing-name" => Some("glue"),
            "iceberg.rest-catalog.max-retries" => Some("3"),
            _ => None,
        })
        .unwrap();
    prepared
}

fn deployed(uri: &str, session: &str) -> RestEndpoints {
    coordinator(uri, session, false)
}

fn coordinator(uri: &str, session: &str, vending: bool) -> RestEndpoints {
    let prepared = deployment(uri, session, ClusterRole::Coordinator, vending);
    let access = prepared.access.with_catalog_name("warehouse");
    let properties = prepared.catalog.properties.into_iter().collect();
    let persistent = PersistentRestConfig::from_properties(&properties).unwrap();
    let owner =
        RestAuthOwner::for_deployment(&access, persistent, RestHttpClient::new().unwrap(), None)
            .unwrap();
    RestEndpoints::new(
        Arc::new(properties),
        owner,
        crate::iceberg::Runtime::try_current().unwrap(),
        None,
        Default::default(),
        vending,
    )
    .with_deployment_access(access)
}

fn catalog_request(uri: &str) -> Request {
    Request::new(
        Method::GET,
        Url::parse(&format!("{uri}/v1/namespaces/db/tables/t")).unwrap(),
    )
}

fn caller(stop: &StopSource) -> RequestContext {
    RequestContext::from_connector(
        &ConnectorRequestContext::try_new(
            std::time::Instant::now() + Duration::from_secs(30),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_statement_session(
            ConnectorSession::try_new("q-1", "reader", "UTC", "en", SystemTime::now())
                .unwrap()
                .with_node_version("published".into()),
            Arc::new(|_, _| Default::default()),
        ),
    )
}

#[tokio::test]
async fn catalog_and_table_sessions_sign_only_their_own_bearer() {
    for user in [false, true] {
        let server =
            TestServer::start(Script::new().on("POST", TOKEN_PATH, Reply::token("user-token")));
        let uri = server.url();
        let endpoints = deployed(&uri, if user { "USER" } else { "NONE" });
        let owner = endpoints.owner();
        // Discovery is the initial session, before any user exchange.
        assert!(owner.authorization().await.unwrap().is_none());
        assert_eq!(owner.max_retries(), 3);
        assert_eq!(server.count("POST", TOKEN_PATH), 0);
        owner
            .establish_policy(
                &[("rest.client.max-retries".into(), "1".into())].into(),
                &uri,
            )
            .unwrap();
        assert_eq!(owner.max_retries(), 1);
        let stop = StopSource::new();
        let context = caller(&stop);
        let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
        for (pass, expected) in [
            user.then_some("Bearer user-token"),
            Some("Bearer table-token"),
            user.then_some("Bearer user-token"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut request = catalog_request(&uri);
            if pass == 1 {
                let session = endpoints.object_session(&context, &table, false).unwrap();
                session
                    .authorize(owner, &context, request.headers_mut())
                    .await
                    .unwrap();
            } else {
                owner
                    .authorize_in(request.headers_mut(), &context)
                    .await
                    .unwrap();
            }
            owner.sign_request(&mut request).await.unwrap();
            let headers = request.headers();
            let auth = &headers[AUTHORIZATION];
            assert!(auth.is_sensitive());
            assert!(
                auth.to_str()
                    .unwrap()
                    .contains("/us-east-1/glue/aws4_request")
            );
            assert!(auth.to_str().unwrap().contains("host"));
            assert_eq!(
                auth.to_str().unwrap().contains(ORIGINAL),
                expected.is_some()
            );
            assert_eq!(headers.get(ORIGINAL).map(|v| v.to_str().unwrap()), expected);
            assert_eq!(
                headers["x-amz-content-sha256"],
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            );
            if pass == 0 {
                endpoints
                    .bind_object(
                        &context,
                        &table,
                        false,
                        &[
                            ("token".into(), "table-token".into()),
                            (JWT.into(), "unused-subject".into()),
                            ("credential".into(), "ignored".into()),
                        ]
                        .into(),
                    )
                    .await
                    .unwrap();
            }
        }
        let tokens = server.requests_to("POST", TOKEN_PATH);
        assert_eq!(tokens.len(), usize::from(user));
        if user {
            let token = &tokens[0];
            assert!(token.header("authorization").is_none());
            assert!(token.header(ORIGINAL).is_none());
            assert!(token.header("x-amz-date").is_none());
            let form = token
                .form()
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>();
            assert!(!form.contains_key("actor_token"));
            assert!(!form.contains_key("actor_token_type"));
            assert_eq!(form["subject_token_type"], JWT);
            let payload = URL_SAFE_NO_PAD
                .decode(form["subject_token"].split('.').nth(1).unwrap())
                .unwrap();
            let claims: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            // The effective reference identity can differ from the SQL session owner.
            assert_eq!(claims["sub"], "test-user");
            assert_eq!(claims["user"], "test-user");
            assert_eq!(claims["source"], "");
            assert_eq!(claims["trinoCatalog"], "warehouse");
            assert_eq!(claims["iss"], "published");
        }
    }
}

#[tokio::test]
async fn typed_table_exchange_uses_only_an_available_parent_and_never_uses_aws_auth() {
    for user in [false, true] {
        let replies = if user {
            vec![Reply::token("user"), Reply::token("table")]
        } else {
            vec![Reply::token("table")]
        };
        let server = TestServer::start(Script::new().on_sequence("POST", TOKEN_PATH, replies));
        let uri = server.url();
        let endpoints = deployed(&uri, if user { "USER" } else { "NONE" });
        let owner = endpoints.owner();
        owner.establish_policy(&Default::default(), &uri).unwrap();
        let stop = StopSource::new();
        let context = caller(&stop);
        let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
        owner.authorization_in(&context).await.unwrap();
        endpoints
            .bind_object(
                &context,
                &table,
                false,
                &[(JWT.into(), "object-subject".into())].into(),
            )
            .await
            .unwrap();
        let requests = server.requests_to("POST", TOKEN_PATH);
        assert_eq!(requests.len(), 1 + usize::from(user));
        let exchange = requests.last().unwrap();
        assert_eq!(
            exchange.header("authorization"),
            user.then_some("Bearer user")
        );
        assert!(exchange.header(ORIGINAL).is_none());
        let form = exchange
            .form()
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(form["subject_token"], "object-subject");
        assert_eq!(
            form.get("actor_token").map(String::as_str),
            user.then_some("user")
        );
        let mut request = catalog_request(&uri);
        endpoints
            .object_session(&context, &table, false)
            .unwrap()
            .authorize(owner, &context, request.headers_mut())
            .await
            .unwrap();
        owner.sign_request(&mut request).await.unwrap();
        assert_eq!(request.headers()[ORIGINAL], "Bearer table");
    }
}

#[tokio::test]
async fn user_exchange_rejection_prevents_signing_as_the_service() {
    let server = TestServer::start(Script::new().on("POST", TOKEN_PATH, Reply::status(403)));
    let uri = server.url();
    let endpoints = deployed(&uri, "USER");
    let owner = endpoints.owner();
    owner.establish_policy(&Default::default(), &uri).unwrap();
    let stop = StopSource::new();
    let mut request = catalog_request(&uri);
    assert!(
        owner
            .authorize_in(request.headers_mut(), &caller(&stop))
            .await
            .is_err()
    );
    assert!(request.headers().is_empty());
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn signature_covers_the_frozen_body_and_uses_the_current_temporary_identity() {
    let uri = "https://catalog.example/iceberg";
    let endpoints = deployed(uri, "NONE");
    let owner = endpoints.owner();
    let signing = owner.access.as_ref().unwrap().signing.as_ref().unwrap();
    let mut previous = None;
    for (index, id) in ["attempt-one", "attempt-two"].iter().enumerate() {
        let mut request = catalog_request(uri);
        *request.method_mut() = Method::POST;
        request
            .url_mut()
            .set_query(Some("pageToken=a%2Bb&value=%20"));
        let original_url = request.url().clone();
        *request.body_mut() = Some("{}".into());
        request.headers_mut().insert(
            "idempotency-key",
            HeaderValue::from_static("same-operation"),
        );
        request
            .headers_mut()
            .insert(AUTHORIZATION, bearer_value("private").unwrap());
        let credentials = Credentials::new(
            *id,
            "test-secret",
            Some(format!("session-{index}")),
            None,
            "test",
        );
        sign_at(
            &mut request,
            signing,
            credentials,
            UNIX_EPOCH + Duration::from_secs(1_700_000_000 + index as u64),
        )
        .unwrap();
        let headers = request.headers();
        assert_eq!(request.url(), &original_url);
        assert_eq!(request.body().unwrap().as_bytes().unwrap(), b"{}");
        assert_eq!(
            headers["x-amz-content-sha256"],
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
        assert!(headers[ORIGINAL].is_sensitive());
        assert!(headers[SECURITY_TOKEN].is_sensitive());
        let auth = headers[AUTHORIZATION].to_str().unwrap();
        assert!(auth.contains(&format!("Credential={id}/")));
        assert!(auth.contains("idempotency-key"));
        assert!(auth.contains(SECURITY_TOKEN));
        if let Some(old) = previous.replace(headers["x-amz-date"].clone()) {
            assert_ne!(&old, &headers["x-amz-date"]);
        }
        let diagnostic = format!("{request:?}");
        assert!(!diagnostic.contains("Bearer private"));
        assert!(!diagnostic.contains("session-"));
        assert!(!diagnostic.contains("Signature="));
    }
}

#[tokio::test]
async fn server_cannot_change_the_signing_destination_or_token_endpoint() {
    let uri = "https://catalog.example";
    let endpoints = deployed(uri, "USER");
    let owner = endpoints.owner();
    let mut foreign = catalog_request("https://other.example");
    assert!(owner.sign_request(&mut foreign).await.is_err());
    assert!(foreign.headers().is_empty());
    assert!(
        owner
            .establish_policy(&Default::default(), "https://other.example")
            .is_err()
    );
    assert!(
        owner
            .establish_policy(
                &[("oauth2-server-uri".into(), "other/path".into())].into(),
                uri
            )
            .is_err()
    );
    assert!(
        owner
            .establish_policy(
                &[("rest.client.max-retries".into(), "0".into())].into(),
                uri
            )
            .is_err()
    );
    for name in [
        ORIGINAL,
        "host",
        "x-amz-date",
        "x-amz-content-sha256",
        SECURITY_TOKEN,
        "authorization",
    ] {
        let mut request = catalog_request(uri);
        request
            .headers_mut()
            .insert(name, HeaderValue::from_static("forged"));
        assert!(owner.sign_request(&mut request).await.is_err());
    }
}

#[tokio::test]
async fn discovery_retries_never_authorize_as_the_first_reader() {
    let server = TestServer::start(Script::new().on_sequence(
        "GET",
        "/v1/config",
        vec![Reply::status(429), Reply::config(&[], &[], None)],
    ));
    let endpoints = deployed(&server.url(), "USER");
    let owner = endpoints.owner();
    let stop = StopSource::new();
    let mut input = novarocks_connector_types::ExtraCredentials::default();
    input.insert(JWT.into(), "reserved".into());
    let context = caller(&stop).with_catalog_credentials(input.catalog_credentials());
    crate::rest_protocol::configuration::establish_in(owner, &Default::default(), &context)
        .await
        .unwrap();
    let attempts = server.requests_to("GET", "/v1/config");
    assert_eq!(attempts.len(), 2);
    for request in attempts {
        assert!(
            request
                .header("authorization")
                .unwrap()
                .starts_with("AWS4-")
        );
        assert!(request.header(ORIGINAL).is_none());
    }
    assert!(owner.authorization_in(&context).await.is_err());
    assert_eq!(server.count("POST", TOKEN_PATH), 0);
}

#[tokio::test]
async fn signed_user_exchanges_only_the_generated_subject_and_binds_the_latest_actor() {
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        TOKEN_PATH,
        vec![
            Reply::json(
                200,
                &serde_json::json!({
                    "access_token": "previous",
                    "token_type": "bearer",
                    "expires_in": 5,
                }),
            ),
            Reply::token("reader"),
            Reply::token("table"),
        ],
    ));
    let uri = server.url();
    let endpoints = deployed(&uri, "USER");
    let owner = endpoints.owner();
    owner.establish_policy(&Default::default(), &uri).unwrap();
    let stop = StopSource::new();
    let mut input = novarocks_connector_types::ExtraCredentials::default();
    input.insert("credential".into(), "ignored:secret".into());
    let context = caller(&stop).with_catalog_credentials(input.catalog_credentials());
    assert!(!owner.uses_explicit_grant(&context));
    // The next attempt replaces the actor retained from an earlier send.
    owner.authorization_in(&context).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    owner.authorization_in(&context).await.unwrap();
    let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    endpoints
        .bind_object(
            &context,
            &table,
            false,
            &[(JWT.into(), "table-subject".into())].into(),
        )
        .await
        .unwrap();
    let grants = server.requests_to("POST", TOKEN_PATH);
    assert_eq!(grants.len(), 3);
    let form = grants[0].form();
    assert!(form.contains(&("subject_token_type".into(), JWT.into())));
    assert!(form.iter().all(|(name, _)| !name.starts_with("client_")));
    assert_eq!(grants[2].header("authorization"), Some("Bearer reader"));
}
