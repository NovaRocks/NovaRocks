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

//! Access tokens reuse the role's JOSE verification primitives. Unlike the SQL
//! JWT authenticator, a provider can publish multiple matching keys or omit kid.
use super::{
    Jws,
    fetch::fetch,
    key::{Algorithm, Document, Key},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::digest;
use serde_json::{Map, Value};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};
use url::Url;

// Nimbus JWKSourceBuilder defaults used by Trino 484.
const TTL: Duration = Duration::from_secs(300);
const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

struct Candidate {
    key: Key,
    kid: Option<String>,
    alg: Option<Algorithm>,
}
impl Candidate {
    fn matches(&self, jws: &Jws<'_>) -> bool {
        self.alg.is_none_or(|alg| alg == jws.header.alg)
            && jws
                .header
                .kid
                .as_ref()
                .is_none_or(|kid| self.kid.as_ref() == Some(kid))
    }
}

fn decode(body: &[u8]) -> Option<Vec<Candidate>> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return None;
    }
    let document: Document = serde_json::from_slice(body).ok()?;
    Some(
        document
            .keys
            .into_iter()
            .filter_map(|jwk| {
                if jwk.parameters.get("use").is_some_and(|v| v != "sig") {
                    return None;
                }
                let alg = match jwk.parameters.get("alg") {
                    Some(value) => Some(
                        serde_json::from_value(Value::String(value.as_str()?.to_owned())).ok()?,
                    ),
                    None => None,
                };
                Some(Candidate {
                    key: jwk.decode()?,
                    kid: jwk.kid,
                    alg,
                })
            })
            .collect(),
    )
}

#[derive(Default)]
struct Cache {
    current: Option<(Instant, Arc<Vec<Candidate>>)>,
    // Nimbus permits two retrievals per interval, including an initial load.
    previous: Option<Instant>,
    last: Option<Instant>,
}
pub(crate) struct AccessKeys {
    url: Url,
    cache: Mutex<Cache>,
}

impl AccessKeys {
    pub(crate) fn new(url: Url) -> Self {
        Self {
            url,
            cache: Mutex::default(),
        }
    }

    async fn select(&self, jws: &Jws<'_>) -> Option<Arc<Vec<Candidate>>> {
        let mut cache = self.cache.lock().await;
        if let Some((at, keys)) = &cache.current
            && at.elapsed() < TTL
            && keys.iter().any(|key| key.matches(jws))
        {
            return Some(keys.clone());
        }
        if cache
            .previous
            .is_some_and(|at| at.elapsed() < REFRESH_INTERVAL)
        {
            return None;
        }
        cache.previous = cache.last.replace(Instant::now());
        let body = fetch(&self.url, None)
            .await
            .inspect_err(|_| tracing::warn!("OAuth2 key retrieval failed"))
            .ok()?;
        let keys = Arc::new(decode(&body)?);
        cache.current = Some((Instant::now(), keys.clone()));
        Some(keys)
    }

    pub(crate) async fn claims(
        &self,
        token: &str,
        typ: Option<&str>,
    ) -> Option<Map<String, Value>> {
        self.verify(&Jws::parse(token)?, typ).await
    }

    /// OIDC Core 3.1.3.8 binds the returned access token to the verified JWS algorithm.
    pub(crate) async fn id_claims(&self, token: &str, access: &str) -> Option<Map<String, Value>> {
        let jws = Jws::parse(token)?;
        let claims = self.verify(&jws, None).await?;
        if let Some(hash) = claims.get("at_hash") {
            use Algorithm::*;
            let algorithm = match jws.header.alg {
                Rs256 | Ps256 | Es256 => &digest::SHA256,
                Rs384 | Ps384 | Es384 => &digest::SHA384,
                Rs512 | Ps512 | Es512 => &digest::SHA512,
                Hs256 | Hs384 | Hs512 => return None,
            };
            let full = digest::digest(algorithm, access.as_bytes());
            if hash.as_str()?
                != URL_SAFE_NO_PAD.encode(&full.as_ref()[..algorithm.output_len() / 2])
            {
                return None;
            }
        }
        Some(claims)
    }

    async fn verify(&self, jws: &Jws<'_>, typ: Option<&str>) -> Option<Map<String, Value>> {
        match &jws.header.typ {
            None if typ.is_none() => {}
            Some(Value::String(actual)) if actual.eq_ignore_ascii_case(typ.unwrap_or("JWT")) => {}
            _ => return None,
        }
        if matches!(
            jws.header.alg,
            Algorithm::Hs256 | Algorithm::Hs384 | Algorithm::Hs512
        ) {
            return None;
        }
        self.select(jws)
            .await?
            .iter()
            .filter(|key| key.matches(jws))
            .find_map(|key| jws.claims(&key.key))
    }
}
