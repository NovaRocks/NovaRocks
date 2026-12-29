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

// This test holds the private password pool to observe independent JWT progress.
use super::*;
#[tokio::test]
async fn jwt_login_progresses_with_the_only_password_worker_occupied() {
    use crate::config::{JwtConfig, JwtKeySource, Mapping, PasswordFile};
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as url};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let secret = [42; 32];
    let key = dir.path().join("key");
    let file = dir.path().join("passwords");
    std::fs::write(&key, STANDARD.encode(secret)).unwrap();
    std::fs::write(
        &file,
        "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n",
    )
    .unwrap();
    let role = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![Method::Password, Method::Jwt],
        allow_insecure_http: false,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        passwords: vec![
            PasswordFile {
                path: file,
                refresh: Duration::from_secs(30),
                cache_size: 1,
            }
            .into(),
        ],
        oauth2: None,
        jwt: Some(JwtConfig {
            key: JwtKeySource::Static(key),
            required_issuer: None,
            required_audience: None,
            principal_field: "sub".into(),
            mapping: Mapping::Identity,
        }),
        groups: None,
    })
    .unwrap()
    .start(1)
    .unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let busy = role.pool.as_ref().unwrap().run(move || {
        started.send(()).unwrap();
        blocked.recv_timeout(Duration::from_secs(5))
    });
    let login = async {
        ready.await.unwrap();
        let data = format!(
            "{}.{}",
            url.encode(br#"{"alg":"HS256"}"#),
            url.encode(br#"{"sub":"alice"}"#)
        );
        let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &secret), data.as_bytes());
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {data}.{}", url.encode(signature))
                .parse()
                .unwrap(),
        );
        let id = role
            .authenticate(
                &headers,
                &novarocks_http_access::PublicOrigin {
                    secure: true,
                    base: "https://example.org".into(),
                },
                IdentityUse::Statement,
            )
            .await
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(id.method, Method::Jwt);
    };
    let (work, ()) = tokio::join!(busy, login);
    work.unwrap().unwrap();
    role.shutdown().await;
}
