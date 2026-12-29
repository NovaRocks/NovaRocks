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

// Observe private endpoint selection, before identity mapping or SQL admission.
use super::*;
use crate::config::{Discovery, Mapping};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use p256::ecdsa::{Signature, SigningKey, signature::Signer};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn settings(issuer: &str) -> OAuth2Settings {
    OAuth2Settings {
        issuer: issuer.into(),
        client_id: "fe".into(),
        refresh: None,
        state_key: None,
        challenge_timeout: std::time::Duration::from_secs(900),
        domain_hint: None,
        client_secret: novarocks_secret::SecretValue::new("synthetic"),
        discovery: None,
        auth_url: Some(Url::parse(&format!("{issuer}/auth")).unwrap()),
        token_url: Some(Url::parse(&format!("{issuer}/token")).unwrap()),
        jwks_url: Some(Url::parse(&format!("{issuer}/keys")).unwrap()),
        userinfo_url: None,
        end_session_url: None,
        access_token_issuer: None,
        scopes: vec!["openid".into(), "email".into()],
        principal_field: "email".into(),
        additional_audiences: vec!["job".into()],
        jwt_type: None,
        max_clock_skew: Duration::from_secs(60),
        mapping: Mapping::Identity,
    }
}

fn provider(settings: OAuth2Settings) -> Provider {
    Provider::new(settings, UserMapping::prepare(Mapping::Identity).unwrap())
}

async fn reply(listener: &TcpListener, path: &str, status: u16, body: Value) {
    let (mut socket, _) = timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("provider request")
        .unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let byte = socket.read_u8().await.unwrap();
        request.push(byte);
    }
    let request = String::from_utf8(request).unwrap();
    assert!(request.starts_with(&format!("GET {path} HTTP/1.1")));
    assert_eq!(
        request
            .to_ascii_lowercase()
            .contains("authorization: bearer opaque"),
        path == "/info"
    );
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn discovery_keeps_the_selected_claims_source_and_explicit_token_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let path = "/.well-known/openid-configuration";
    for (enabled, logout) in [(true, true), (false, true), (true, false)] {
        let mut s = settings(&issuer);
        s.discovery = Some(Discovery {
            timeout: Duration::from_secs(10),
            use_userinfo: enabled,
        });
        let p = provider(s);
        let mut doc = json!({
            "issuer":issuer,
            "token_endpoint":format!("{issuer}/other"),
            "userinfo_endpoint":format!("{issuer}/info"),
        });
        if logout {
            doc["end_session_endpoint"] = json!(format!("{issuer}/end"));
        }
        let (result, ()) = tokio::join!(
            p.initialize("test-version"),
            reply(&listener, path, 200, doc)
        );
        result.unwrap();
        let endpoints = p.active.get().unwrap();
        assert_eq!(
            endpoints._end_session.as_ref().map(Url::path),
            logout.then_some("/end")
        );
        assert_eq!(
            endpoints.challenge.to_str().unwrap(),
            format!("Bearer x_token_endpoint=\"{issuer}/token\", scope=\"openid email\"")
        );
        if !enabled {
            assert!(matches!(endpoints.verifier, Verifier::Local { .. }));
            continue;
        }
        let (claims, ()) = tokio::join!(
            p.access_claims("opaque"),
            reply(&listener, "/info", 200, json!({"sub":"a"}))
        );
        assert!(claims.unwrap().contains_key("sub"));
        for (status, body, user) in [
            (200, json!({"sub":"a"}), None),
            (401, json!({}), None),
            (200, json!({"sub":"a","email":"etl"}), Some("etl")),
        ] {
            let (result, ()) = tokio::join!(
                p.authenticate("opaque"),
                reply(&listener, "/info", status, body)
            );
            assert_eq!(result.as_ref().map(|(u, _)| u.as_str()), user);
        }
    }
}

#[tokio::test]
async fn temporary_discovery_failure_retries_but_wrong_issuer_fails_startup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let path = "/.well-known/openid-configuration";
    let mut s = settings(&issuer);
    s.discovery = Some(Discovery {
        timeout: Duration::from_secs(10),
        use_userinfo: true,
    });
    let p = provider(s);
    let (result, ()) = tokio::join!(p.initialize("test-version"), async {
        reply(&listener, path, 429, json!({})).await;
        reply(&listener, path, 200, json!({"issuer":"wrong"})).await;
    });
    assert!(result.unwrap_err().contains("issuer"));
    assert!(p.challenge().is_none());
    let (result, ()) = tokio::join!(
        p.initialize("test-version"),
        reply(&listener, path, 403, json!({}))
    );
    assert!(result.unwrap_err().contains("403"));
    assert!(p.challenge().is_none());
    let mut init = Box::pin(p.initialize("test-version"));
    let (mut socket, _) = tokio::select! {
        connection=listener.accept()=>connection.unwrap(),
        _=&mut init=>panic!("unexpected discovery completion")
    };
    drop(init);
    let mut request = Vec::new();
    let _ = socket.read_to_end(&mut request).await;
    assert!(p.challenge().is_none());
}

#[tokio::test]
async fn discovery_timeout_never_publishes_static_overrides() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut s = settings(&format!("http://{}", listener.local_addr().unwrap()));
    s.discovery = Some(Discovery {
        timeout: Duration::from_millis(50),
        use_userinfo: true,
    });
    let p = provider(s);
    assert!(
        p.initialize("test-version")
            .await
            .unwrap_err()
            .contains("timed out")
    );
    assert!(p.challenge().is_none());
}

#[test]
fn local_claims_honor_optional_lifetimes_audience_and_required_field() {
    let s = settings("issuer:example");
    let check = |v: Value| valid_claims(v.as_object().unwrap(), &s.issuer, &s, 100.);
    let good = json!({"iss":s.issuer,"email":"a"});
    assert!(check(good.clone()));
    for aud in [json!([]), json!("fe"), json!(["other", "job"])] {
        let mut c = good.clone();
        c["aud"] = aud;
        assert!(check(c));
    }
    for (key, value) in [
        ("aud", json!("other")),
        ("nbf", json!(161)),
        ("exp", json!(40)),
        ("iss", json!("other")),
    ] {
        let mut c = good.clone();
        c[key] = value;
        assert!(!check(c));
    }
    assert!(!check(json!({"iss":s.issuer,"sub":"a"})));
}

#[tokio::test]
async fn key_rotation_and_jwt_type_are_scoped_to_the_provider() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.jwt_type = Some("at+jwt".into());
    let p = provider(s);
    p.initialize("test-version").await.unwrap();
    let mut tokens = Vec::new();
    for (n, kid) in [(1, "first"), (2, "second")] {
        let key = SigningKey::from_slice(&[n; 32]).unwrap();
        let point = key.verifying_key().to_encoded_point(false);
        let jwks = json!({"keys":[{"kid":kid,"kty":"EC","crv":"P-256","x":B64.encode(point.x().unwrap()),"y":B64.encode(point.y().unwrap())}]});
        let token = |typ: &str| {
            let header = json!({"alg":"ES256","kid":kid,"typ":typ});
            let payload = json!({"iss":issuer,"email":"etl"});
            let signed = format!(
                "{}.{}",
                B64.encode(header.to_string()),
                B64.encode(payload.to_string())
            );
            let sig: Signature = key.sign(signed.as_bytes());
            format!("{signed}.{}", B64.encode(sig.to_bytes()))
        };
        assert!(p.authenticate(&token("JWT")).await.is_none());
        let valid = token("at+JWT");
        let (result, ()) =
            tokio::join!(p.authenticate(&valid), reply(&listener, "/keys", 200, jwks));
        assert_eq!(result.unwrap(), ("etl".into(), "etl".into()));
        tokens.push(valid);
    }
    assert!(p.authenticate(&tokens[0]).await.is_none());
    assert!(p.authenticate(&tokens[1]).await.is_some());
}

mod browser;
mod refresh;
mod session;
