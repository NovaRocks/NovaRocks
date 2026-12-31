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

//! Exercise the HTTP surfaces with separate driver and browser requests.
use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    response::Response,
};
use http::{Request, StatusCode, header};
use novarocks_http_access::{ForwardedPolicy, HttpAccess, HttpRole, PublicOrigin};
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

const BASE: &str = "https://sql.example:9443/lake";

async fn login(mut s: OAuth2Settings) -> (Arc<BrowserLogin>, Router) {
    s.domain_hint = Some("example.org".into());
    let provider = Arc::new(provider(s));
    provider.initialize("test-version").await.unwrap();
    let login = Arc::new(BrowserLogin::new(provider));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let router = access.finish(login.routes(access, true, None));
    (login, router)
}

fn request(path: &str) -> http::request::Builder {
    Request::get(path)
        .header(header::HOST, "node")
        .header("x-forwarded-proto", "https")
        .header("x-forwarded-host", "sql.example:9443")
        .header("x-forwarded-prefix", "/lake")
}

async fn send(app: &Router, builder: http::request::Builder, status: StatusCode) -> Response {
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    response
}

async fn poll(app: &Router, path: &str) -> Value {
    let response = send(app, request(path), StatusCode::OK).await;
    serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap()
}

fn endpoints(login: &BrowserLogin) -> (String, String) {
    let origin = PublicOrigin {
        secure: true,
        base: BASE.into(),
    };
    let challenge = login.challenge(&origin).unwrap();
    let parts = challenge.to_str().unwrap().split('"').collect::<Vec<_>>();
    assert!(
        parts[0] == "Bearer x_redirect_server="
            && parts[2] == ", x_token_server="
            && parts[4] == ", x_token_endpoint="
            && parts[6] == ", scope="
    );
    let id = parts[3]
        .strip_prefix(&format!("{BASE}/oauth2/token/"))
        .unwrap();
    assert!(Uuid::parse_str(id).is_ok());
    let key = hex::encode(ring::digest::digest(&ring::digest::SHA256, id.as_bytes()));
    let initiate = format!("/oauth2/token/initiate/{key}");
    assert!(parts[1] == format!("{BASE}{initiate}"));
    (initiate, format!("/oauth2/token/{id}"))
}

fn redirect(response: &Response) -> std::collections::HashMap<String, String> {
    let location = Url::parse(response.headers()[header::LOCATION].to_str().unwrap()).unwrap();
    let params = location
        .query_pairs()
        .into_owned()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(params["redirect_uri"], format!("{BASE}/oauth2/callback"));
    assert_eq!(params["response_type"], "code");
    assert_eq!(params["domain_hint"], "example.org");
    assert_eq!(params["prompt"], "select_account");
    params
}

#[tokio::test(start_paused = true)]
async fn pending_rejection_and_delete_are_independent_of_invalid_state() {
    let (login, app) = login(settings("https://id.example")).await;
    let (start, path) = endpoints(&login);
    let response = send(&app, request(&start), StatusCode::SEE_OTHER).await;
    let params = redirect(&response);
    let cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
    assert!(cookie.contains("Path=/lake/oauth2/callback;") && cookie.contains("Secure; HttpOnly"));
    let nonce = cookie
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("__Secure-Trino-Nonce=")
        .unwrap();
    assert!(
        params["nonce"]
            == hex::encode(ring::digest::digest(
                &ring::digest::SHA256,
                nonce.as_bytes()
            ))
    );
    let denial = format!("/oauth2/callback?error=refused&state={}", params["state"]);
    send(
        &app,
        request(&format!("{denial}bad")),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(poll(&app, &path).await == json!({"nextUri":format!("{BASE}{path}")}));
    let (declined, value) = tokio::join!(
        send(&app, request(&denial), StatusCode::OK),
        poll(&app, &path)
    );
    assert!(
        declined.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("Path=/lake/oauth2/callback; Max-Age=0;")
    );
    assert!(value.get("error").is_some());
    let (_, other) = endpoints(&login);
    let deleted = send(
        &app,
        request(&other).method(http::Method::DELETE),
        StatusCode::OK,
    )
    .await;
    assert!(to_bytes(deleted.into_body(), 0).await.unwrap().is_empty());
    assert_eq!(
        poll(&app, &other).await["error"],
        "Authentication has been finished by the client"
    );
}

#[tokio::test]
async fn public_http_conflict_refuses_handshake_even_with_tls() {
    let (login, app) = login(settings("https://id.example")).await;
    let (start, path) = endpoints(&login);
    assert!(
        login
            .challenge(&PublicOrigin {
                secure: true,
                base: "http://sql.example".into()
            })
            .is_none()
    );
    for uri in [start.as_str(), "/oauth2/callback", path.as_str()] {
        let bad = || {
            Request::get(uri)
                .header(header::HOST, "node")
                .header("x-forwarded-proto", "http")
                .extension(novarocks_http_access::ConnectionFacts {
                    peer: "127.0.0.1:1234".parse().unwrap(),
                    tls: true,
                })
        };
        send(&app, bad(), StatusCode::BAD_REQUEST).await;
        if uri == path {
            send(
                &app,
                bad().method(http::Method::DELETE),
                StatusCode::BAD_REQUEST,
            )
            .await;
        }
    }
}

pub(super) async fn grant(listener: &TcpListener, body: Value) {
    let (mut stream, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap())
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("POST /token HTTP/1.1"));
    assert!(head.contains(&format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("fe:synthetic")
    )));
    let length = head
        .lines()
        .find_map(|s| {
            s.split_once(": ")
                .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        })
        .unwrap()
        .1
        .parse::<usize>()
        .unwrap();
    let mut payload = vec![0; length];
    stream.read_exact(&mut payload).await.unwrap();
    let fields = url::form_urlencoded::parse(&payload)
        .into_owned()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(fields["redirect_uri"], format!("{BASE}/oauth2/callback"));
    assert_eq!(fields["grant_type"], "authorization_code");
    assert!(fields["code"] == "synthetic");
    let body = body.to_string();
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn callback_before_poll_delivers_without_mapping_and_cannot_be_overwritten() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", idp.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
    s.scopes = vec!["email".into()];
    let (login, app) = login(s).await;
    let (start, path) = endpoints(&login);
    let redirect_response = send(&app, request(&start), StatusCode::SEE_OTHER).await;
    let params = redirect(&redirect_response);
    assert!(
        !params.contains_key("nonce")
            && !redirect_response.headers().contains_key(header::SET_COOKIE)
    );
    let callback = format!("/oauth2/callback?code=synthetic&state={}", params["state"]);
    let serve = async {
        grant(
            &idp,
            json!({"access_token":"opaque","token_type":"Bearer","expires_in":30}),
        )
        .await;
        reply(&idp, "/info", 200, json!({"sub":"person"})).await;
    };
    let (page, _) = tokio::join!(send(&app, request(&callback), StatusCode::OK), serve);
    assert!(!page.headers().contains_key(header::SET_COOKIE));
    assert!(poll(&app, &path).await == json!({"token":"opaque"}));
    let failed = grant(&idp, json!({"error":"invalid_grant"}));
    tokio::join!(
        send(&app, request(&callback), StatusCode::BAD_REQUEST),
        failed
    );
    send(
        &app,
        request(&path).method(http::Method::DELETE),
        StatusCode::OK,
    )
    .await;
    assert!(poll(&app, &path).await == json!({"token":"opaque"}));
}

#[tokio::test]
async fn oidc_uses_signed_id_and_nonce_even_when_userinfo_supplies_access_claims() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", idp.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
    let (login, app) = login(s).await;
    let key = SigningKey::from_slice(&[7; 32]).unwrap();
    let point = key.verifying_key().to_encoded_point(false);
    let jwks = json!({"keys":[{"kid":"k","kty":"EC","crv":"P-256","x":B64.encode(point.x().unwrap()),"y":B64.encode(point.y().unwrap())}]});
    for failed_field in [
        "",
        "nonce",
        "iss",
        "aud",
        "at_hash",
        "iat",
        "exp",
        "signature",
    ] {
        let (start, path) = endpoints(&login);
        let response = send(&app, request(&start), StatusCode::SEE_OTHER).await;
        let params = redirect(&response);
        let cookie = response.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap();
        let callback = format!("/oauth2/callback?code=synthetic&state={}", params["state"]);
        let success = failed_field.is_empty();
        let serve = async {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let digest = ring::digest::digest(&ring::digest::SHA256, b"opaque");
            let mut claims = json!({"iss":issuer,"sub":"person","aud":"fe","nonce":params["nonce"],"iat":now,"exp":now+300,"at_hash":B64.encode(&digest.as_ref()[..16])});
            if !success {
                claims[failed_field] = match failed_field {
                    "exp" => json!(now - 120),
                    "iat" => json!(now + 120),
                    _ => json!("other"),
                };
            }
            let data = format!(
                "{}.{}",
                B64.encode(r#"{"alg":"ES256","kid":"k"}"#),
                B64.encode(claims.to_string())
            );
            let sig: Signature = key.sign(data.as_bytes());
            let mut bytes = sig.to_bytes();
            if failed_field == "signature" {
                bytes[0] ^= 1
            }
            let jwt = format!("{data}.{}", B64.encode(bytes));
            grant(&idp,json!({"access_token":"opaque","token_type":"Bearer","id_token":jwt,"expires_in":300})).await;
            if success {
                reply(&idp, "/keys", 200, jwks.clone()).await;
                reply(&idp, "/info", 200, json!({"sub":"person"})).await;
            }
        };
        let status = if success {
            StatusCode::OK
        } else {
            StatusCode::BAD_REQUEST
        };
        let (result, page, ()) = tokio::join!(
            poll(&app, &path),
            send(
                &app,
                request(&callback).header(header::COOKIE, cookie),
                status
            ),
            serve
        );
        assert!(
            page.headers()[header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("Max-Age=0")
        );
        if success {
            assert!(result == json!({"token":"opaque"}))
        } else {
            assert!(result.get("error").is_some())
        }
    }
}

#[tokio::test(start_paused = true)]
async fn state_requires_client_audience_handler_and_its_own_deadline() {
    use crate::jwt::SignedClaimsKey;
    use novarocks_secret::SecretValue;
    let mut s = settings("https://id.example");
    let secret = SecretValue::new("synthetic");
    s.state_key = Some(secret.clone());
    let key = SignedClaimsKey::from_secret(&secret);
    let (login, app) = login(s).await;
    let (start, path) = endpoints(&login);
    let hash = start.rsplit('/').next().unwrap();
    let future = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 90;
    for claims in [
        json!({"aud":["trino-ui"],"handler_state":hash,"exp":future}),
        json!({"aud":["trino_oauth_ui"],"exp":future}),
        json!({"aud":["trino_oauth_ui"],"handler_state":hash,"exp":1}),
    ] {
        let state = key.sign(claims);
        send(
            &app,
            request(&format!("/oauth2/callback?error=denied&state={state}")),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    assert!(poll(&app, &path).await.get("nextUri").is_some());
    let state = key.sign(json!({"aud":["trino_oauth_ui"],"handler_state":hash,"exp":future}));
    send(
        &app,
        request(&format!("/oauth2/callback?code=synthetic&state={state}")),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(poll(&app, &path).await.get("error").is_some());
}

#[tokio::test]
async fn stopping_the_role_interrupts_an_outstanding_exchange_and_poll() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut s = settings(&format!("http://{}", idp.local_addr().unwrap()));
    s.scopes.clear();
    let (login, app) = login(s).await;
    let (start, path) = endpoints(&login);
    let params = redirect(&send(&app, request(&start), StatusCode::SEE_OTHER).await);
    let callback = format!("/oauth2/callback?code=synthetic&state={}", params["state"]);
    let stop = async {
        let (mut socket, _) = idp.accept().await.unwrap();
        socket.read_u8().await.unwrap();
        login.stop();
        let mut rest = Vec::new();
        socket.read_to_end(&mut rest).await.unwrap();
    };
    let scenario = async {
        let (_, _, _, result) = tokio::join!(
            login.run(),
            stop,
            send(&app, request(&callback), StatusCode::SERVICE_UNAVAILABLE),
            poll(&app, &path)
        );
        assert!(result.get("error").is_some());
    };
    timeout(Duration::from_secs(5), scenario).await.unwrap();
}

#[tokio::test]
async fn missing_userinfo_principal_fails_at_issuance_only_when_refresh_is_enabled() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", idp.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.refresh = Some(super::session::refresh_settings());
    s.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
    s.scopes = vec!["email".into()];
    let (login, app) = login(s).await;
    let (start, path) = endpoints(&login);
    let params = redirect(&send(&app, request(&start), StatusCode::SEE_OTHER).await);
    let callback = format!("/oauth2/callback?code=synthetic&state={}", params["state"]);
    let serve = async {
        grant(
            &idp,
            json!({"access_token":"opaque","token_type":"Bearer","expires_in":120}),
        )
        .await;
        for _ in 0..2 {
            reply(&idp, "/info", 200, json!({"sub":"person"})).await;
        }
    };
    tokio::join!(
        send(&app, request(&callback), StatusCode::BAD_REQUEST),
        serve
    );
    assert!(poll(&app, &path).await.get("error").is_some());
}

#[tokio::test]
async fn client_publication_survives_failed_browser_issuance_before_or_after_poll() {
    for early in [true, false] {
        let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", idp.local_addr().unwrap());
        let mut settings = settings(&issuer);
        settings.refresh = Some(super::session::refresh_settings());
        settings.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
        settings.scopes = vec!["email".into()];
        let (login, _) = login(settings).await;
        let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
        let app = access.finish(login.routes(
            access,
            true,
            Some(|_, _, _, _| panic!("missing UI principal")),
        ));
        let (start, path) = endpoints(&login);
        let params = redirect(&send(&app, request(&start), StatusCode::SEE_OTHER).await);
        let callback = format!("/oauth2/callback?code=synthetic&state={}", params["state"]);
        let serve = async {
            grant(
                &idp,
                json!({"access_token":"opaque","token_type":"Bearer","expires_in":120}),
            )
            .await;
            for _ in 0..2 {
                reply(&idp, "/info", 200, json!({"sub":"person","email":"alice"})).await;
            }
            let first = if early {
                Some(poll(&app, &path).await)
            } else {
                None
            };
            reply(&idp, "/info", 200, json!({"sub":"person"})).await;
            first
        };
        let (page, first) = tokio::join!(
            send(&app, request(&callback), StatusCode::BAD_REQUEST),
            serve
        );
        assert!(!page.headers().contains_key(header::SET_COOKIE));
        let result = poll(&app, &path).await;
        assert!(result["token"].is_string());
        assert!(first.is_none_or(|value| value == result));
    }
}
