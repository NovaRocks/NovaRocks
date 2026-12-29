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
//! Bearer authentication verifies one compact JWS against a configured key
//! source. Mapping, authorization and refresh scheduling belong to the caller.

pub(crate) mod fetch;
mod key;
pub(crate) mod oauth_keys;
mod remote;
mod template;
mod ui_session;
pub(crate) use ui_session::SignedClaimsKey;
pub use ui_session::UiSessionKey;

use crate::{
    config::{JwtConfig, JwtKeySource},
    files::FileTasks,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use key::{Algorithm, Key};
use novarocks_http_access::AuthenticationError;
use remote::Remote;
use serde::{Deserialize, Deserializer, de::IntoDeserializer};
use serde_json::{Map, Value};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use template::Template;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct RefreshStatus {
    pub attempt: u64,
    pub last_attempt: SystemTime,
    pub last_success: Option<SystemTime>,
    pub failure: Option<&'static str>,
}

pub(crate) struct JwtAuthenticator {
    source: Source,
    issuer: Option<String>,
    audience: Option<String>,
    principal: String,
}

enum Source {
    Static(Arc<Key>),
    Template(Template),
    Remote(Box<Remote>),
}

impl JwtAuthenticator {
    pub(crate) fn prepare(config: JwtConfig) -> Result<Self, String> {
        let source = match config.key {
            JwtKeySource::Static(path) => Source::Static(Arc::new(
                Key::load(&path).ok_or("Cannot load JWT verification key")?,
            )),
            JwtKeySource::Template(path) => Source::Template(Template::new(
                path.into_os_string()
                    .into_string()
                    .map_err(|_| "Expected a UTF-8 JWT key template")?,
            )),
            JwtKeySource::Remote(url) => Source::Remote(Box::new(Remote::prepare(url)?)),
        };
        Ok(Self {
            source,
            issuer: config.required_issuer,
            audience: config.required_audience,
            principal: config.principal_field,
        })
    }

    pub(crate) fn ready(&self) -> bool {
        match &self.source {
            Source::Remote(remote) => remote.status().is_some_and(|s| s.last_success.is_some()),
            _ => true,
        }
    }

    pub(crate) async fn initialize(&self) -> Result<(), String> {
        if self.ready() {
            return Ok(());
        }
        self.refresh().await
    }

    pub(crate) fn next_refresh(&self) -> Option<Instant> {
        match &self.source {
            Source::Remote(remote) => remote.next_refresh(),
            _ => None,
        }
    }

    pub(crate) fn refresh_status(&self) -> Option<RefreshStatus> {
        match &self.source {
            Source::Remote(remote) => remote.status(),
            _ => None,
        }
    }

    pub(crate) async fn refresh(&self) -> Result<(), String> {
        match &self.source {
            Source::Remote(remote) => remote.refresh().await,
            _ => Err("JWT verification keys are local".into()),
        }
    }

    pub(crate) async fn authenticate(
        &self,
        token: &str,
        files: &Arc<FileTasks>,
    ) -> Result<Option<String>, AuthenticationError> {
        let Some(jws) = Jws::parse(token) else {
            return Ok(None);
        };
        let id = jws.header.kid.as_deref();
        let key = match &self.source {
            Source::Static(key) => Some(key.clone()),
            Source::Template(template) => template.locate(id, files).await?,
            Source::Remote(remote) => id.and_then(|id| remote.locate(id)),
        };
        Ok(key.and_then(|key| self.verify(&jws, &key, SystemTime::now())))
    }

    fn verify(&self, jws: &Jws<'_>, key: &Key, now: SystemTime) -> Option<String> {
        let claims = jws.claims(key)?;
        let now = now.duration_since(UNIX_EPOCH).ok()?.as_secs_f64();
        if let Some(exp) = claims.get("exp")
            && now > exp.as_f64()?
        {
            return None;
        }
        if let Some(nbf) = claims.get("nbf")
            && now < nbf.as_f64()?
        {
            return None;
        }
        if let Some(issuer) = &self.issuer
            && claims.get("iss")?.as_str()? != issuer
        {
            return None;
        }
        if let Some(audience) = &self.audience
            && !names_audience(&claims, audience)
        {
            return None;
        }
        claims.get(&self.principal)?.as_str().map(str::to_owned)
    }
}

#[derive(Deserialize)]
struct Header {
    #[serde(deserialize_with = "algorithm_name")]
    alg: Algorithm,
    kid: Option<String>,
    typ: Option<Value>,
    crit: Option<Vec<String>>,
    b64: Option<bool>,
}

// JOSE requires a string. Serde also accepts object-shaped enum variants.
fn algorithm_name<'de, D: Deserializer<'de>>(input: D) -> Result<Algorithm, D::Error> {
    Algorithm::deserialize(String::deserialize(input)?.into_deserializer())
}

struct Jws<'a> {
    header: Header,
    signed: &'a str,
    payload: &'a str,
    signature: Vec<u8>,
}

impl<'a> Jws<'a> {
    fn parse(token: &'a str) -> Option<Self> {
        let (signed, encoded) = token.rsplit_once('.')?;
        let (protected, payload) = signed.split_once('.')?;
        if encoded.is_empty() || payload.is_empty() || payload.contains('.') {
            return None;
        }
        let protected = URL_SAFE_NO_PAD.decode(protected).ok()?;
        // Serde struct deserializers also accept positional arrays.
        if !protected.trim_ascii_start().starts_with(b"{") {
            return None;
        }
        let header: Header = serde_json::from_slice(&protected).ok()?;
        // No critical extensions or unencoded payloads are supported for JWTs.
        if header.crit.is_some() || header.b64 == Some(false) {
            return None;
        }
        let signature = URL_SAFE_NO_PAD.decode(encoded).ok()?;
        Some(Self {
            header,
            signed,
            payload,
            signature,
        })
    }

    /// Claims are read only after the selected key verified the signature.
    fn claims(&self, key: &Key) -> Option<Map<String, Value>> {
        if !key.verify(self.header.alg, self.signed.as_bytes(), &self.signature) {
            return None;
        }
        let payload = URL_SAFE_NO_PAD.decode(self.payload).ok()?;
        serde_json::from_slice(&payload).ok()
    }
}

fn names_audience(claims: &Map<String, Value>, audience: &str) -> bool {
    match claims.get("aud") {
        Some(Value::String(s)) => s == audience,
        Some(Value::Array(list)) => list.iter().any(|v| v.as_str() == Some(audience)),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
