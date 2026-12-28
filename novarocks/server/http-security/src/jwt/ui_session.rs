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

//! Browser sessions of the web UI. They share the compact JWS form with SQL
//! tokens but use their own key, audience and mandatory lifetime.

use super::{
    Jws,
    key::{Algorithm, Key},
    names_audience,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use novarocks_secret::SecretValue;
use ring::{digest, hmac};
use serde_json::json;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const AUDIENCE: &str = "trino-ui";

pub struct UiSessionKey {
    signing: hmac::Key,
    verification: Key,
}

impl UiSessionKey {
    /// Trino 484 signs with the SHA-256 digest of the configured UTF-8 secret.
    pub fn from_secret(secret: &SecretValue) -> Self {
        Self::new(digest::digest(&digest::SHA256, secret.expose_secret().as_bytes()).as_ref())
    }

    pub fn random() -> Self {
        Self::new(&rand::random::<[u8; 32]>())
    }

    fn new(raw: &[u8]) -> Self {
        Self {
            signing: hmac::Key::new(hmac::HMAC_SHA256, raw),
            verification: Key::Mac(raw.to_vec()),
        }
    }

    pub fn issue(&self, user: &str, now: SystemTime, timeout: Duration) -> String {
        let issued = now.duration_since(UNIX_EPOCH).unwrap_or_default();
        let claims = json!({
            "sub": user,
            "aud": [AUDIENCE],
            "exp": issued.saturating_add(timeout).as_secs(),
        });
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let signature = hmac::sign(&self.signing, signed.as_bytes());
        format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    /// The session ends at its expiration instant.
    pub fn verify(&self, token: &str, now: SystemTime) -> Option<String> {
        let jws = Jws::parse(token)?;
        if !matches!(jws.header.alg, Algorithm::Hs256) {
            return None;
        }
        let claims = jws.claims(&self.verification)?;
        let now = now.duration_since(UNIX_EPOCH).ok()?.as_secs_f64();
        if now >= claims.get("exp")?.as_f64()? || !names_audience(&claims, AUDIENCE) {
            return None;
        }
        let user = claims.get("sub")?.as_str()?;
        (!user.is_empty()).then(|| user.to_owned())
    }
}
