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

//! This module checks key selection, publication, and clock boundaries
//! that the HTTP contract cannot observe directly.

use super::*;
use crate::config::Mapping;
use base64::engine::general_purpose::STANDARD;
use ring::hmac;
use serde_json::json;
use std::{fs, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn config(key: JwtKeySource) -> JwtConfig {
    JwtConfig {
        key,
        principal_field: "sub".into(),
        required_issuer: None,
        required_audience: None,
        mapping: Mapping::Identity,
    }
}

fn sign(alg: &str, key: &[u8], claims: &Value, kid: Option<&str>) -> String {
    let mac = match alg {
        "HS256" => hmac::HMAC_SHA256,
        "HS384" => hmac::HMAC_SHA384,
        "HS512" => hmac::HMAC_SHA512,
        _ => panic!("unexpected test algorithm"),
    };
    let mut header = json!({"alg":alg});
    if let Some(id) = kid {
        header["kid"] = id.into();
    }
    let header = URL_SAFE_NO_PAD.encode(header.to_string());
    let body = URL_SAFE_NO_PAD.encode(claims.to_string());
    let signed = format!("{header}.{body}");
    let sig = hmac::sign(&hmac::Key::new(mac, key), signed.as_bytes());
    format!("{signed}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

#[tokio::test]
async fn static_keys_ignore_kid_but_enforce_decoded_mac_length_and_algorithm() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key");
    let files = Arc::new(FileTasks::new());
    let cfg = config(JwtKeySource::Static(path.clone()));
    // Detached tags from Python hmac.digest(bytes(range(n)), message, hash).
    for (alg, method, bytes, expected) in [
        (
            "HS256",
            Algorithm::Hs256,
            32,
            "7DFTBrcwa/5Qvd0voI0HVFpL+N6DCm8RyY1bp10Vwi4=",
        ),
        (
            "HS384",
            Algorithm::Hs384,
            48,
            "hLk6cUWW3M1bb+wR/f87xHnR7Fi0YM7pquqbqQGno6un5XeM5LXG2gVkYnLPn06T",
        ),
        (
            "HS512",
            Algorithm::Hs512,
            64,
            "pY5nYHMYSKP1vgcpWlliR/kf8VOs6i/4cL+W+ZJt/CqMuwwqjKEnVgxD+fQEVHmR2CaTIDwXuZjoYtL344HpAA==",
        ),
    ] {
        for n in [bytes - 1, bytes] {
            let key = (0..n).collect::<Vec<u8>>();
            fs::write(&path, format!("{}\n", STANDARD.encode(&key))).unwrap();
            let result = JwtAuthenticator::prepare(cfg.clone());
            if n < 32 {
                assert!(result.is_err());
                continue;
            }
            let auth = result.unwrap();
            fs::remove_file(&path).unwrap();
            let Source::Static(loaded) = &auth.source else {
                unreachable!()
            };
            assert_eq!(
                loaded.verify(
                    method,
                    b"JWT verifier example",
                    &STANDARD.decode(expected).unwrap()
                ),
                n == bytes
            );
            assert!(auth.ready());
            assert!(auth.next_refresh().is_none());
            let claims = json!({"sub":"alice"});
            let token = sign(alg, &key, &claims, Some("other"));
            let user = auth.authenticate(&token, &files).await.unwrap();
            assert_eq!(user.as_deref(), (n == bytes).then_some("alice"));
            let token = sign(alg, &[88; 64], &claims, None);
            assert_eq!(auth.authenticate(&token, &files).await.unwrap(), None);
        }
    }
    files.shutdown().await;
}

#[test]
fn protected_headers_must_name_a_supported_algorithm_and_no_critical_extensions() {
    for invalid in [
        json!({"alg":"none"}),
        json!({"alg":{"HS256":null}}),
        json!(["HS256", null, null, null]),
        json!({"alg":"HS256","crit":["example"],"example":true}),
        json!({"alg":"HS256","b64":false}),
    ] {
        let token = format!("{}.e30.AA", URL_SAFE_NO_PAD.encode(invalid.to_string()));
        assert!(Jws::parse(&token).is_none(), "{invalid}");
    }
}

#[test]
fn signed_claims_respect_configured_fields_optional_times_and_exact_boundaries() {
    let key = Key::Mac(vec![0; 32]);
    let mut auth =
        JwtAuthenticator::prepare(config(JwtKeySource::Template("key-${KID}".into()))).unwrap();
    let check = |auth: &JwtAuthenticator, claims: Value, sec| {
        let token = sign("HS256", &[0; 32], &claims, None);
        auth.verify(
            &Jws::parse(&token).unwrap(),
            &key,
            UNIX_EPOCH + Duration::from_secs(sec),
        )
    };
    for exp in [false, true] {
        for nbf in [false, true] {
            let mut payload = json!({"sub":"alice","aud":"additional"});
            if exp {
                payload["exp"] = 20.into();
            }
            if nbf {
                payload["nbf"] = 10.into();
            }
            for time in [9, 10, 20, 21] {
                let valid = (!nbf || time >= 10) && (!exp || time <= 20);
                assert_eq!(
                    check(&auth, payload.clone(), time).as_deref(),
                    valid.then_some("alice")
                );
            }
        }
    }
    auth.issuer = Some("company".into());
    auth.audience = Some("sql".into());
    auth.principal = "account".into();
    for aud in [json!("sql"), json!(["data", "sql"])] {
        let claims = json!({"iss":"company","aud":aud,"sub":"other","account":"bob"});
        assert_eq!(check(&auth, claims, 5).as_deref(), Some("bob"));
    }
    for invalid in [
        json!({"iss":"company","aud":"sql"}),
        json!({"iss":"company","aud":"sql","account":3}),
        json!({"iss":"other","aud":"sql","account":"bob"}),
        json!({"aud":"sql","account":"bob"}),
        json!({"iss":"company","aud":["data"],"account":"bob"}),
        json!({"iss":"company","account":"bob"}),
        json!({"iss":"company","aud":"sql","account":"bob","exp":"invalid"}),
    ] {
        assert_eq!(check(&auth, invalid, 5), None);
    }
}

#[test]
fn ui_sessions_require_their_key_audience_subject_and_unexpired_lifetime() {
    // SHA-256 of the UTF-8 secret, computed with Python hashlib.
    const DIGEST: &str = "ac54297f0e96ea922a1694961c5d7e3a3da3c9891c4f45473d7df29d64242570";
    let key = UiSessionKey::from_secret(&novarocks_secret::SecretValue::new("gemeinsam-schlüssel"));
    let raw = hex::decode(DIGEST).unwrap();
    let at = |sec| UNIX_EPOCH + Duration::from_secs(sec);
    let valid = json!({"sub":"alice","aud":["trino-ui"],"exp":20});
    let verify = |claims: &Value, sec| key.verify(&sign("HS256", &raw, claims, None), at(sec));
    for (time, live) in [(0, true), (19, true), (20, false), (21, false)] {
        assert_eq!(verify(&valid, time).as_deref(), live.then_some("alice"));
    }
    let mut single = valid.clone();
    single["aud"] = "trino-ui".into();
    assert_eq!(verify(&single, 5).as_deref(), Some("alice"));
    for (field, value) in [
        ("exp", Value::Null),
        ("exp", json!("20")),
        ("aud", Value::Null),
        ("aud", json!(["sql"])),
        ("sub", Value::Null),
        ("sub", json!("")),
        ("sub", json!(3)),
    ] {
        let mut claims = valid.clone();
        claims[field] = value;
        assert_eq!(verify(&claims, 5), None, "{claims}");
        claims.as_object_mut().unwrap().remove(field);
        assert_eq!(verify(&claims, 5), None, "{claims}");
    }
    assert_eq!(
        key.verify(&sign("HS256", &[7; 32], &valid, None), at(5)),
        None
    );
    assert_eq!(key.verify(&sign("HS512", &raw, &valid, None), at(5)), None);

    let token = key.issue("josé@corp", at(100), Duration::from_secs(60));
    let same =
        UiSessionKey::from_secret(&novarocks_secret::SecretValue::new("gemeinsam-schlüssel"));
    let (left, right) = (UiSessionKey::random(), UiSessionKey::random());
    assert_eq!(same.verify(&token, at(159)).as_deref(), Some("josé@corp"));
    assert_eq!(same.verify(&token, at(160)), None);
    assert_eq!(left.verify(&token, at(159)), None);
    let token = left.issue("bob", at(100), Duration::MAX);
    assert_eq!(left.verify(&token, at(1 << 40)).as_deref(), Some("bob"));
    assert_eq!(right.verify(&token, at(101)), None);

    // A SQL key and a UI key made of the same bytes still separate their uses.
    let mut sql =
        JwtAuthenticator::prepare(config(JwtKeySource::Template("key-${KID}".into()))).unwrap();
    sql.audience = Some("sql".into());
    let session = same.issue("alice", at(0), Duration::from_secs(20));
    let jws = Jws::parse(&session).unwrap();
    assert_eq!(sql.verify(&jws, &Key::Mac(raw), at(5)), None);
}

#[tokio::test]
async fn template_joins_normalized_names_and_retries_missing_keys() {
    let dir = tempfile::tempdir().unwrap();
    let files = FileTasks::new();
    let template = Template::new(dir.path().join("${KID}.key").to_str().unwrap().into());
    assert!(template.locate(None, &files).await.unwrap().is_none());
    fs::write(dir.path().join("default-key.key"), STANDARD.encode([1; 32])).unwrap();
    assert!(template.locate(None, &files).await.unwrap().is_some());
    let path = dir.path().join("____a_0-.key");
    fs::write(&path, STANDARD.encode([2; 32])).unwrap();
    let (a, b) = tokio::join!(
        template.locate(Some("../+a_0-"), &files),
        template.locate(Some("____a_0-"), &files)
    );
    let a = a.unwrap().unwrap();
    assert!(Arc::ptr_eq(&a, &b.unwrap().unwrap()));
    fs::remove_file(&path).unwrap();
    assert!(Arc::ptr_eq(
        &a,
        &template
            .locate(Some("💡..a_0-"), &files)
            .await
            .unwrap()
            .unwrap()
    ));
    files.shutdown().await;
    assert!(matches!(
        template.locate(Some("cold"), &files).await,
        Err(AuthenticationError::Unavailable)
    ));
}

// Independent test vectors from Trino 484 core/trino-main/src/test/resources/jwk.
// Signatures cover the ASCII text below with JDK 21 SHA256withRSA,
// RSASSA-PSS (SHA-512, MGF1/SHA-512, 64-byte salt), and SHA{256,384,512}
// with ECDSA in P1363 format. No private keys or bearer tokens are stored.
const PUBLIC_KEYS: &str = r#"{
    "keys": [
        {
            "kty": "RSA",
            "e": "AQAB",
            "use": "sig",
            "kid": "test-rsa",
            "alg": "RS256",
            "n": "uvTFf_FkFLq098vrtq4OZTbCDjhYe3VoD8ADG6TjN7qe8izEtuqvm5W6xqo31UAIgkRpi7hxnWBLflD0-xKFhxod8UhUriTAOzfYSe3qgaTT_0WM167BjdItWaB3iIdyiMwsR0i-dnkvFdDJAb_7sPteJpvguVZg-AaKvgWntRMKoR0OcbnmxtizSpTMn6TRsNv-Se32wB46xMMftUlHulYrPlmyBURts_-nAGXGyh4yV5pN0cTUeqMqebmSDijJ3AItTejD-TjoroJq-DfwPmQNxXgUt6rFyCAOor_DSvcTnlnggrlcBK9fSn2pvkhQdqku7xKKzvk0axG2ZzeY8Q"
        },
        {
            "kty": "EC",
            "use": "sig",
            "crv": "P-256",
            "kid": "jwk-ec-p256",
            "x": "W9pnAHwUz81LldKjL3BzxO1iHe1Pc0fO6rHkrybVy6Y",
            "y": "XKSNmn_xajgOvWuAiJnWx5I46IwPVJJYPaEpsX3NPZg",
            "alg": "ES256"
        },
        {
            "kty": "EC",
            "use": "sig",
            "crv": "P-384",
            "kid": "jwk-ec-p384",
            "x": "fTGlHztvxJ8b_ChjLNl77g2F6WY78QJXiogLEeE3izfeOr3k-kTK2VVXYK6haEuO",
            "y": "8cMxIwBj5zE4WxQpCgkVQ7ucMNjC0Lq0K5XX2EHj1R1n6RTr4VRT24e-KSpWwlDr",
            "alg": "ES384"
        },
        {
            "kty": "EC",
            "use": "sig",
            "crv": "P-521",
            "kid": "jwk-ec-p512",
            "x": "ANr-nucxV_8z3ZGuRrgJGisymhOWEZVcjoGvbk4JJYa5bfEUTWOSlJxrMZ_MQYrsdhHlxqnKpeS4EvLodK1trClf",
            "y": "Adl_hXw8Y2ekgFHarDGOt3QbbiBCvLW0zwphKEil7bxr0vKQrxQ6rnRv60j2Rlfyk2vnRlIMVC288J4pjnOwf7IR",
            "alg": "ES512"
        },
        {
            "kty": "EC",
            "use": "sig",
            "crv": "secp256k1",
            "kid": "jwk-ec-secp256k1",
            "x": "iOBYk6jcHl3RG-lTTKMlCgaO8r1qFVWSTONrfuqITq8",
            "y": "u5VPPt5jWYVUFVAVVFf2uTq05XAfNwce5xhGc_MovbU",
            "alg": "ES256K"
        }
    ]
}
"#;

#[test]
fn trino_jwk_and_pem_verify_the_same_rsa_pss_and_ecdsa_signatures() {
    let keys = key::decode_set(PUBLIC_KEYS.as_bytes()).unwrap();
    assert_eq!(keys.len(), 4);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("public.pem");
    for (id, alg, der, signature) in [
        (
            "test-rsa",
            Algorithm::Rs256,
            "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAuvTFf/FkFLq098vrtq4OZTbCDjhYe3VoD8ADG6TjN7qe8izEtuqvm5W6xqo31UAIgkRpi7hxnWBLflD0+xKFhxod8UhUriTAOzfYSe3qgaTT/0WM167BjdItWaB3iIdyiMwsR0i+dnkvFdDJAb/7sPteJpvguVZg+AaKvgWntRMKoR0OcbnmxtizSpTMn6TRsNv+Se32wB46xMMftUlHulYrPlmyBURts/+nAGXGyh4yV5pN0cTUeqMqebmSDijJ3AItTejD+TjoroJq+DfwPmQNxXgUt6rFyCAOor/DSvcTnlnggrlcBK9fSn2pvkhQdqku7xKKzvk0axG2ZzeY8QIDAQAB",
            "SOqOt7eZp+Oz0GigOZXhrG7Lvsag86wU9cbjkGAGkzUEOISHOAV1N6E4W/xIQZshP6CMUZcsZAAwBuQBAsDSD0oD1Kk2gV9lvEnrxMrGajLSySA00Yggmm5si9yPNk0pN2aP78E6RWzG4K4Adlk8Q6YxVb/gJCy/l5EXLSb1QQuaDIeLjR37wqGwKvuaoPqbOWSF7P3ij6T3BBwiLtACawMdIAEL6PK5GRJVoVzqNqt5C+nkLJy8ZSNno9kMnMZcHoTEu73vsxm4wMmUFoJeHy7Qcdedz5XbYdlj+UUMi4C6ClyAAN5aig6xT5UjZLfm6+saomdcrAWM+STsvgopaA==",
        ),
        (
            "test-rsa",
            Algorithm::Ps512,
            "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAuvTFf/FkFLq098vrtq4OZTbCDjhYe3VoD8ADG6TjN7qe8izEtuqvm5W6xqo31UAIgkRpi7hxnWBLflD0+xKFhxod8UhUriTAOzfYSe3qgaTT/0WM167BjdItWaB3iIdyiMwsR0i+dnkvFdDJAb/7sPteJpvguVZg+AaKvgWntRMKoR0OcbnmxtizSpTMn6TRsNv+Se32wB46xMMftUlHulYrPlmyBURts/+nAGXGyh4yV5pN0cTUeqMqebmSDijJ3AItTejD+TjoroJq+DfwPmQNxXgUt6rFyCAOor/DSvcTnlnggrlcBK9fSn2pvkhQdqku7xKKzvk0axG2ZzeY8QIDAQAB",
            "NM7Cli3zakaf6kPD0A9rFPH44t7NFb1skhpq5QLKYhO2+7e9pzMwxkUXZWzedoA350Apkt4mf5UMWH2pQzOY6fXri2Ri1hLXWWa1cRuPGdnhq4DFH4ZZCP7oe4hYbnT0Nyx5/hTmipfpobrstMGN/ObSufygxuaySkGTLXOwoOixxpp+FmbbJFCF5yAEJeSU2u7c45gQuybmFRlmi/6/Tg45QqStzIWb6KE4kZhYEKI9mZXBgMMOujOTZWl0fCtA/ic298MdgRC93Invy96Ke2yqiXek1gTjkbdSo+F4p1eHyKC+7ZLDmVivHk6pmjEFasRQWZ7DzkT233s2aviAdA==",
        ),
        (
            "jwk-ec-p256",
            Algorithm::Es256,
            "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEW9pnAHwUz81LldKjL3BzxO1iHe1Pc0fO6rHkrybVy6ZcpI2af/FqOA69a4CImdbHkjjojA9Uklg9oSmxfc09mA==",
            "yJNSV2pMKf/dEZzytrdKERTuCS0h/dKkuaqlM0fqkZs5uGjC29kkWhm3GJxRXATHhLoi/ZdM+KI6T//PMS1YuA==",
        ),
        (
            "jwk-ec-p384",
            Algorithm::Es384,
            "MHYwEAYHKoZIzj0CAQYFK4EEACIDYgAEfTGlHztvxJ8b/ChjLNl77g2F6WY78QJXiogLEeE3izfeOr3k+kTK2VVXYK6haEuO8cMxIwBj5zE4WxQpCgkVQ7ucMNjC0Lq0K5XX2EHj1R1n6RTr4VRT24e+KSpWwlDr",
            "W5TcfWMKw7RBPYnqvi4c11/8ZJrtVOlL5IDCPLi9qey5alRRlP9aQ8/ZPip7fOPwR2ET0IasIyEEu0IpIQgZAX+ZgFKLg4XUF/FqNmh2Tn6XNpzhkBAJ/SotqCHit6ko",
        ),
        (
            "jwk-ec-p512",
            Algorithm::Es512,
            "MIGbMBAGByqGSM49AgEGBSuBBAAjA4GGAAQA2v6e5zFX/zPdka5GuAkaKzKaE5YRlVyOga9uTgklhrlt8RRNY5KUnGsxn8xBiux2EeXGqcql5LgS8uh0rW2sKV8B2X+FfDxjZ6SAUdqsMY63dBtuIEK8tbTPCmEoSKXtvGvS8pCvFDqudG/rSPZGV/KTa+dGUgxULbzwnimOc7B/shE=",
            "AfY92djV7eXeCKgTnh8HA1rhrRVQeyOLuNeNRE8f6gox0gSzHfjU/Op1lrZIpgSTQQZ6qTWpy8lCigdH92PyOnmdAbDQGWpTeIL650gh2cfQhcaMmKiJCguy6rHQqIkUHNv9/kuSUYVQ4pllnxi5CSEF0K8ubFqUr+cfnAQD+e02+q+M",
        ),
    ] {
        fs::write(
            &path,
            format!("-----BEGIN PUBLIC KEY-----\n{der}\n-----END PUBLIC KEY-----\n"),
        )
        .unwrap();
        let decoded = Key::load(&path).unwrap();
        let sig = STANDARD.decode(signature).unwrap();
        for key in [keys[id].as_ref(), &decoded] {
            assert!(key.verify(alg, b"JWT verifier example", &sig), "{id}");
            assert!(!key.verify(alg, b"other message", &sig));
            assert!(!key.verify(Algorithm::Hs256, b"JWT verifier example", &sig));
        }
    }
}

async fn endpoint() -> (JwtAuthenticator, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/private?access=redact",
        listener.local_addr().unwrap()
    )
    .parse()
    .unwrap();
    let auth = JwtAuthenticator::prepare(config(JwtKeySource::Remote(url))).unwrap();
    (auth, listener)
}

async fn request(listener: &TcpListener) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
    stream
}

async fn respond(listener: &TcpListener, status: &str, body: &str) {
    let mut stream = request(listener).await;
    let headers = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
}

async fn round(auth: &JwtAuthenticator, listener: &TcpListener, body: &str) -> Result<(), String> {
    let (result, ()) = tokio::join!(auth.refresh(), respond(listener, "200 OK", body));
    result
}

#[tokio::test]
async fn only_successful_rounds_replace_the_entire_published_set() {
    let (auth, listener) = endpoint().await;
    let Source::Remote(remote) = &auth.source else {
        unreachable!()
    };
    assert!(!auth.ready());
    let (result, ()) = tokio::join!(
        auth.initialize(),
        respond(&listener, "503 Unavailable", "sensitive response")
    );
    let error = result.unwrap_err();
    assert!(
        !error.contains("private") && !error.contains("redact") && !error.contains("sensitive")
    );
    assert!(!auth.ready());
    assert!(auth.refresh_status().unwrap().last_success.is_none());
    let mut doc: Value = serde_json::from_str(PUBLIC_KEYS).unwrap();
    let mut rsa = doc["keys"][0].take();
    rsa["kid"] = "a/b".into();
    let p521 = doc["keys"][3].take();
    let okp = json!({"kty":"OKP","kid":"x"});
    let mixed = json!({"keys":[rsa,okp,{"kty":"EC","kid":"a/b"},{"kty":"RSA"}]});
    let (result, ()) = tokio::join!(auth.initialize(), async {
        respond(&listener, "302 Found\r\nLocation: /new", "").await;
        respond(&listener, "200 OK", &mixed.to_string()).await;
    });
    result.unwrap();
    assert!(auth.ready());
    let first = auth.refresh_status().unwrap();
    assert_eq!(first.attempt, 2);
    assert_eq!(first.last_success, Some(first.last_attempt));
    assert!(remote.locate("a/b").is_some());
    assert!(remote.locate("a_b").is_none());
    assert!(remote.locate("x").is_none());
    let files = Arc::new(FileTasks::new());
    for kid in [None, Some("missing"), Some("a_b")] {
        let token = sign("HS256", &[7; 32], &json!({"sub":"alice"}), kid);
        assert!(auth.authenticate(&token, &files).await.unwrap().is_none());
    }
    assert_eq!(auth.refresh_status().unwrap().attempt, 2);
    for invalid in [
        "invalid".to_owned(),
        "[[]]".to_owned(),
        json!({"keys":[rsa,rsa]}).to_string(),
    ] {
        let start = Instant::now();
        assert!(round(&auth, &listener, &invalid).await.is_err());
        let status = auth.refresh_status().unwrap();
        assert!(status.failure.is_some());
        assert_eq!(status.last_success, first.last_success);
        assert!(remote.locate("a/b").is_some());
        let next = auth.next_refresh().unwrap();
        let interval = Duration::from_secs(900);
        assert!(next >= start + interval && next <= Instant::now() + interval);
    }
    let (result, ()) = tokio::join!(auth.refresh(), async {
        respond(&listener, "307 Temporary Redirect\r\nLocation: /new", "").await;
        respond(&listener, "204 No Content", "").await;
    });
    assert!(result.is_err());
    assert!(remote.locate("a/b").is_some());
    for empty in [json!({"keys":[okp]}), json!({"keys":[]})] {
        round(&auth, &listener, &json!({"keys":[p521]}).to_string())
            .await
            .unwrap();
        assert!(remote.locate("a/b").is_none());
        assert!(remote.locate("jwk-ec-p512").is_some());
        round(&auth, &listener, &empty.to_string()).await.unwrap();
        assert!(remote.locate("jwk-ec-p512").is_none());
        assert!(auth.refresh_status().unwrap().failure.is_none());
    }
    round(&auth, &listener, PUBLIC_KEYS).await.unwrap();
    assert!(remote.locate("test-rsa").is_some());
    files.shutdown().await;
}

const CHUNKED: &[u8] =
    b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n";

#[tokio::test]
async fn body_limit_is_inclusive_and_counts_actual_chunks() {
    let (auth, listener) = endpoint().await;
    for extra in [false, true] {
        let (result, ()) = tokio::join!(auth.refresh(), async {
            let mut stream = request(&listener).await;
            stream.write_all(CHUNKED).await.unwrap();
            let mut body = br#"{"keys":[]}"#.to_vec();
            body.resize(fetch::MAX_BODY, b' ');
            for chunk in body.chunks(65536) {
                stream
                    .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                    .await
                    .unwrap();
                stream.write_all(chunk).await.unwrap();
                stream.write_all(b"\r\n").await.unwrap();
            }
            let end = if extra {
                "1\r\n \r\n0\r\n\r\n"
            } else {
                "0\r\n\r\n"
            };
            stream.write_all(end.as_bytes()).await.unwrap();
        });
        assert_eq!(result.is_err(), extra);
        assert!(auth.ready());
        if extra {
            assert_eq!(
                auth.refresh_status().unwrap().failure,
                Some("response too large")
            );
        }
    }
}

#[tokio::test]
async fn stalled_read_times_out_and_leaves_the_prior_set_installed() {
    let (auth, listener) = endpoint().await;
    round(&auth, &listener, PUBLIC_KEYS).await.unwrap();
    let first = auth.refresh_status().unwrap();
    let (result, _stream) = tokio::join!(auth.refresh(), async {
        let mut stream = request(&listener).await;
        stream.write_all(CHUNKED).await.unwrap();
        stream.write_all(b"1\r\n{\r\n").await.unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        stream
    });
    assert!(result.is_err());
    let status = auth.refresh_status().unwrap();
    assert_eq!(status.failure, Some("transport timeout"));
    assert_eq!(status.last_success, first.last_success);
}

#[tokio::test]
async fn cancelling_startup_or_refresh_drops_the_connection_and_does_not_publish() {
    let (auth, listener) = endpoint().await;
    for initial in [true, false] {
        if !initial {
            round(&auth, &listener, PUBLIC_KEYS).await.unwrap();
        }
        let mut stream = tokio::select! {
            _ = async { if initial {auth.initialize().await} else {auth.refresh().await} } => panic!("unexpected completion"),
            stream = request(&listener) => stream,
        };
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        assert_eq!(auth.ready(), !initial);
        assert_eq!(
            auth.refresh_status().map(|s| s.attempt),
            (!initial).then_some(1)
        );
    }
}

// Advance the client clock between transfers, keeping normal reactor time
// while establishing connections or waiting for a peer.
async fn elapse(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn partial_headers_refresh_the_idle_clock_but_redirects_share_one_deadline() {
    let (auth, listener) = endpoint().await;
    let (result, ()) = tokio::join!(auth.initialize(), async {
        let mut stream = request(&listener).await;
        stream.set_nodelay(true).unwrap();
        elapse(40).await;
        stream.write_all(b"HTTP/1.1 200 OK\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        elapse(40).await;
        stream
            .write_all(b"Content-Length: 11\r\n\r\n{\"keys\":[]}")
            .await
            .unwrap();
    });
    result.unwrap();

    let (result, _stream) = tokio::join!(auth.refresh(), async {
        for _ in 0..6 {
            let mut stream = request(&listener).await;
            elapse(45).await;
            stream
                .write_all(b"HTTP/1.1 302 Found\r\nLocation: /next\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        }
        let stream = request(&listener).await;
        elapse(45).await;
        stream
    });
    assert!(result.is_err());
    assert_eq!(
        auth.refresh_status().unwrap().failure,
        Some("request timeout")
    );
}

#[tokio::test]
async fn https_checks_the_configured_root_and_times_out_an_unfinished_handshake() {
    use crate::{outbound::client_tls, tls::HttpTls};
    use tokio_rustls::TlsAcceptor;

    let dir = tempfile::tempdir().unwrap();
    let pem = dir.path().join("server.pem");
    let trusted = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let unrelated = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    fs::write(&pem, trusted.cert.pem() + &trusted.key_pair.serialize_pem()).unwrap();
    let server = HttpTls::prepare(None, Some(pem), Duration::from_secs(60)).unwrap();
    let acceptor = TlsAcceptor::from(server.server_config());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://{}/keys?param=test#fragment",
        listener.local_addr().unwrap()
    )
    .parse()
    .unwrap();
    let roots = dir.path().join("roots.pem");

    for (root, valid) in [(&unrelated, false), (&trusted, true)] {
        fs::write(&roots, root.cert.pem()).unwrap();
        let config = Arc::new(client_tls(Some(&roots), None).unwrap());
        let (result, ()) = tokio::join!(fetch::fetch(&url, Some(config)), async {
            let (tcp, _) = listener.accept().await.unwrap();
            let stream = acceptor.accept(tcp).await;
            if valid {
                let mut stream = stream.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                assert!(request.starts_with(b"GET /keys?param=test HTTP/1.1\r\n"));
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"keys\":[]}")
                    .await
                    .unwrap();
                stream.shutdown().await.unwrap();
            } else {
                assert!(stream.is_err());
            }
        });
        if valid {
            assert_eq!(result.unwrap(), br#"{"keys":[]}"#);
        } else {
            assert_eq!(result.unwrap_err(), "TLS failure");
        }
    }
    let config = Arc::new(client_tls(Some(&roots), None).unwrap());
    let (result, _stream) = tokio::join!(fetch::fetch(&url, Some(config)), async {
        let (mut tcp, _) = listener.accept().await.unwrap();
        tcp.read_u8().await.unwrap();
        elapse(6).await;
        tcp
    });
    assert_eq!(result.unwrap_err(), "connection timeout");
}
