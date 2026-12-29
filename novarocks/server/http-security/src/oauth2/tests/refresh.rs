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

//! Observe grant validation and each independent issuance before HTTP projection.
use super::super::session::Grant;
use super::*;
use novarocks_secret::SecretValue;
use session::refresh_settings;

async fn configured(idp: &TcpListener, mapping: Mapping) -> Provider {
    let issuer = format!("http://{}", idp.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.refresh = Some(refresh_settings());
    s.scopes = vec!["email".into(), "offline_access".into()];
    s.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
    let p = Provider::new(s, UserMapping::prepare(mapping).unwrap());
    p.initialize("version").await.unwrap();
    p
}
fn access(expires: SystemTime) -> Grant {
    Grant {
        access: "opaque".into(),
        expires,
        refresh: Some("original".into()),
    }
}
fn issued(p: &Provider, grant: &Grant) -> SecretValue {
    p.active
        .get()
        .unwrap()
        .session
        .as_ref()
        .unwrap()
        .issue(grant, "old", SystemTime::now())
        .unwrap()
}
async fn renewal(p: &Provider, session: &SecretValue) -> Renewal {
    let Inspection::Renew(request) = p.inspect(session.expose_secret(), SystemTime::now()).await
    else {
        panic!("expected renewal")
    };
    request
}

#[tokio::test]
async fn only_missing_claims_or_expired_access_can_trigger_renewal() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = configured(&idp, Mapping::Pattern("^([^@]+)@example[.]com$".into())).await;
    let now = SystemTime::now();
    let token = issued(&p, &access(now + Duration::from_secs(300)));
    for (status, claims, expected) in [
        (
            200,
            json!({"sub":"alice","email":"current@example.com"}),
            "current",
        ),
        (
            200,
            json!({"sub":"alice","email":"alice@other.org"}),
            "denied",
        ),
        (200, json!({"sub":"alice"}), "renew"),
        (401, json!({"error":"revoked"}), "renew"),
    ] {
        let (result, ()) = tokio::join!(
            p.inspect(token.expose_secret(), now),
            reply(&idp, "/info", status, claims)
        );
        match result {
            Inspection::Identity(principal, user) => {
                assert_eq!(principal, "current@example.com");
                assert_eq!(user, expected);
            }
            Inspection::Login => assert_eq!(expected, "denied"),
            Inspection::Renew(_) => assert_eq!(expected, "renew"),
        }
    }
    let mut expired = access(now);
    expired.refresh = None;
    assert!(matches!(
        p.inspect(issued(&p, &expired).expose_secret(), now).await,
        Inspection::Login
    ));
    assert!(matches!(
        p.inspect(token.expose_secret(), now + Duration::from_secs(4000))
            .await,
        Inspection::Login
    ));
    let other = configured(&idp, Mapping::Identity).await;
    assert!(matches!(
        other.inspect(token.expose_secret(), now).await,
        Inspection::Login
    ));
}

async fn refresh_reply(listener: &TcpListener, status: u16, body: &str) {
    token_response(listener, status, body, "email offline_access").await;
}

async fn token_response(listener: &TcpListener, status: u16, body: &str, scope: &str) {
    let (mut socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        header.push(socket.read_u8().await.unwrap());
    }
    let header = String::from_utf8(header).unwrap().to_ascii_lowercase();
    assert!(header.starts_with("post /token http/1.1"));
    assert!(header.contains("authorization: basic "));
    let len = header
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let mut data = vec![0; len];
    socket.read_exact(&mut data).await.unwrap();
    let form = url::form_urlencoded::parse(&data).collect::<std::collections::HashMap<_, _>>();
    assert_eq!(form["grant_type"], "refresh_token");
    assert!(form["refresh_token"] == "original");
    assert_eq!(form["scope"], scope);
    if status != 0 {
        socket.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    }
}

#[tokio::test]
async fn refresh_distinguishes_protocol_rejection_transport_and_issuance_failures() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = configured(&idp, Mapping::Identity).await;
    let token = issued(&p, &access(UNIX_EPOCH));
    for (status, body, can_poll) in [
        (
            400,
            r#"{"error":"invalid_grant","error_description":"private"}"#,
            true,
        ),
        (
            200,
            r#"{"access_token":"opaque","token_type":"other"}"#,
            true,
        ),
        (200, "invalid json", false),
        (502, "unavailable", false),
        (0, "", false),
    ] {
        let request = renewal(&p, &token).await;
        let (outcome, ()) = tokio::join!(p.renew(request), refresh_reply(&idp, status, body));
        if can_poll {
            assert!(matches!(outcome, Some(Err("OAuth2 token refresh failed"))));
        } else {
            assert!(outcome.is_none());
        }
    }
    let request = renewal(&p, &token).await;
    let serve = async {
        refresh_reply(
            &idp,
            200,
            r#"{"access_token":"opaque","token_type":"Bearer","expires_in":120}"#,
        )
        .await;
        reply(&idp, "/info", 200, json!({"sub":"alice"})).await;
        reply(&idp, "/info", 200, json!({"sub":"alice"})).await;
    };
    let (outcome, ()) = tokio::join!(p.renew(request), serve);
    assert!(outcome.is_none());
}

#[tokio::test]
async fn independent_issuance_and_rotation_do_not_mutate_the_other_client() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = configured(&idp, Mapping::Identity).await;
    let grant = access(UNIX_EPOCH);
    let claims = json!({"sub":"alice","email":"alice@example.com"});
    for first in [0, 1] {
        let mut sessions = Vec::new();
        for _ in 0..2 {
            let (issued, ()) =
                tokio::join!(p.deliver(&grant), reply(&idp, "/info", 200, claims.clone()));
            sessions.push(issued.unwrap());
        }
        assert!(sessions[0].expose_secret() != sessions[1].expose_secret());
        let mut body = json!({"access_token":"opaque","token_type":"Bearer","expires_in":120});
        if first == 0 {
            body["refresh_token"] = json!("rotated");
        }
        let request = renewal(&p, &sessions[first]).await;
        let serve = async {
            refresh_reply(&idp, 200, &body.to_string()).await;
            for _ in 0..2 {
                reply(&idp, "/info", 200, claims.clone()).await;
            }
        };
        let (outcome, ()) = tokio::join!(p.renew(request), serve);
        let updated = outcome.unwrap().unwrap();
        let token = updated.expose_secret();
        let new = p
            .active
            .get()
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .open(
                token,
                &super::super::session::protected_header(token).unwrap(),
                SystemTime::now(),
            )
            .unwrap();
        assert!(new.expires > SystemTime::now());
        assert!(new.refresh.as_deref() == Some(if first == 0 { "rotated" } else { "original" }));
        let request = renewal(&p, &sessions[1 - first]).await;
        let (outcome, ()) = tokio::join!(
            p.renew(request),
            refresh_reply(&idp, 400, r#"{"error":"invalid_grant"}"#)
        );
        assert!(matches!(outcome, Some(Err(_))));
    }
}

#[tokio::test]
async fn a_later_issuance_failure_does_not_replace_the_already_published_session() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = configured(&idp, Mapping::Identity).await;
    let serve = async {
        browser::grant(&idp,json!({"access_token":"opaque","token_type":"Bearer","expires_in":120,"refresh_token":"original"})).await;
        for _ in 0..2 {
            reply(
                &idp,
                "/info",
                200,
                json!({"sub":"alice","email":"alice@example.com"}),
            )
            .await;
        }
        reply(&idp, "/info", 503, json!({"error":"unavailable"})).await;
    };
    let issue = async {
        let grant = p
            .redeem(
                "synthetic",
                "https://sql.example:9443/lake/oauth2/callback",
                None,
            )
            .await
            .unwrap();
        let results = super::super::results::LoginResults::new(Duration::from_secs(60));
        let first = p.deliver(&grant).await.unwrap();
        results.publish("client", Ok(first.clone()));
        assert!(p.deliver(&grant).await.is_none());
        let observed = results.poll("client").await.unwrap().unwrap();
        assert!(first.expose_secret() == observed.expose_secret());
    };
    tokio::join!(issue, serve);
}

#[tokio::test]
async fn oidc_refresh_checks_the_new_id_token_without_a_browser_nonce() {
    let idp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", idp.local_addr().unwrap());
    let mut s = settings(&issuer);
    s.refresh = Some(refresh_settings());
    s.userinfo_url = Some(Url::parse(&format!("{issuer}/info")).unwrap());
    let p = provider(s);
    p.initialize("version").await.unwrap();
    let key = SigningKey::from_slice(&[7; 32]).unwrap();
    let point = key.verifying_key().to_encoded_point(false);
    let keys = json!({"keys":[{"kid":"k","kty":"EC","crv":"P-256","x":B64.encode(point.x().unwrap()),"y":B64.encode(point.y().unwrap())}]});
    let old = issued(&p, &access(UNIX_EPOCH));
    for (index, audience) in ["fe", "other"].into_iter().enumerate() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let digest = ring::digest::digest(&ring::digest::SHA256, b"opaque");
        let claims = json!({"iss":issuer,"sub":"person","aud":audience,"iat":now,"exp":now+300,"at_hash":B64.encode(&digest.as_ref()[..16])});
        let data = format!(
            "{}.{}",
            B64.encode(r#"{"alg":"ES256","kid":"k"}"#),
            B64.encode(claims.to_string())
        );
        let signature: Signature = key.sign(data.as_bytes());
        let jwt = format!("{data}.{}", B64.encode(signature.to_bytes()));
        let body =
            json!({"token_type":"Bearer","access_token":"opaque","expires_in":120,"id_token":jwt});
        let serve = async {
            token_response(&idp, 200, &body.to_string(), "openid email").await;
            if index == 0 {
                reply(&idp, "/keys", 200, keys.clone()).await;
                for _ in 0..2 {
                    reply(&idp, "/info", 200, json!({"sub":"person","email":"alice"})).await;
                }
            }
        };
        let request = renewal(&p, &old).await;
        let (outcome, ()) = tokio::join!(p.renew(request), serve);
        assert_eq!(outcome.unwrap().is_ok(), index == 0);
    }
}
