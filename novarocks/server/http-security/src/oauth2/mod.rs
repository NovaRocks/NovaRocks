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

//! Provider lifetime follows the FE role. Discovery publishes all endpoints together.
mod callback;
mod exchange;
mod refresh;
mod results;
pub(crate) use refresh::{Inspection, Renewal};
mod session;
use crate::{
    config::OAuth2Settings,
    jwt::{fetch::get, oauth_keys::AccessKeys},
    mapping::UserMapping,
};
pub(crate) use callback::BrowserLogin;
pub use callback::OAuth2CookieIssuer;
use http::HeaderValue;
pub use refresh::OAuth2UiAccess;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::{
    sync::OnceCell,
    time::{sleep, timeout},
};
use url::Url;

pub(crate) struct Provider {
    settings: OAuth2Settings,
    mapping: UserMapping,
    active: OnceCell<Endpoints>,
}

struct Endpoints {
    session: Option<session::SessionCodec>,
    challenge: HeaderValue,
    verifier: Verifier,
    // Retain the resolved addresses for subsequent authorization and logout consumers.
    authorization: Url,
    token: Url,
    keys: AccessKeys,
    end_session: Option<Url>,
}

enum Verifier {
    UserInfo(Url),
    Local { issuer: String },
}

#[derive(Default, Deserialize)]
struct Metadata {
    issuer: Option<String>,
    authorization_endpoint: Option<String>,
    token_endpoint: Option<String>,
    jwks_uri: Option<String>,
    userinfo_endpoint: Option<String>,
    end_session_endpoint: Option<String>,
    access_token_issuer: Option<String>,
}

async fn discover(issuer: &str, window: Duration) -> Result<Metadata, String> {
    let url = Url::parse(&format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    ))
    .map_err(|_| "Invalid OAuth2 issuer")?;
    timeout(window, read_metadata(&url, issuer))
        .await
        .map_err(|_| "OAuth2 discovery timed out")?
}

async fn read_metadata(url: &Url, issuer: &str) -> Result<Metadata, String> {
    loop {
        match get(url, None, None).await {
            Ok((status, body)) if status == http::StatusCode::OK => {
                let metadata: Metadata = serde_json::from_slice(&body)
                    .map_err(|_| "Invalid OAuth2 discovery metadata")?;
                if metadata.issuer.as_deref() != Some(issuer) {
                    return Err("OAuth2 discovery issuer does not match http-server.authentication.oauth2.issuer".into());
                }
                return Ok(metadata);
            }
            Ok((status, _))
                if status.is_client_error() && !matches!(status.as_u16(), 408 | 429) =>
            {
                return Err(format!("OAuth2 discovery failed with HTTP {status}"));
            }
            _ => sleep(Duration::from_secs(1)).await,
        }
    }
}

fn endpoint(
    key: &str,
    explicit: Option<&Url>,
    discovered: Option<String>,
) -> Result<Option<Url>, String> {
    if let Some(url) = explicit {
        if discovered.as_deref().is_some_and(|s| s != url.as_str()) {
            tracing::warn!(
                property = key,
                "Explicit OAuth2 property overrides discovery metadata"
            );
        }
        return Ok(Some(url.clone()));
    }
    discovered
        .map(|value| Url::parse(&value).map_err(|_| format!("Invalid OAuth2 endpoint for {key}")))
        .transpose()
}

fn challenge(token: &Url, scopes: &[String]) -> Result<HeaderValue, String> {
    let scope = scopes.join(" ").replace('\\', "\\\\").replace('"', "\\\"");
    HeaderValue::from_str(&format!(
        "Bearer x_token_endpoint=\"{token}\", scope=\"{scope}\""
    ))
    .map_err(|_| "Invalid OAuth2 challenge parameters".into())
}

impl Provider {
    pub(crate) fn new(settings: OAuth2Settings, mapping: UserMapping) -> Self {
        Self {
            settings,
            mapping,
            active: OnceCell::new(),
        }
    }

    pub(crate) async fn initialize(&self, node_version: &str) -> Result<(), String> {
        self.active
            .get_or_try_init(|| async {
                let s = &self.settings;
                let metadata = match &s.discovery {
                    Some(d) => discover(&s.issuer, d.timeout).await?,
                    None => Metadata::default(),
                };
                let authorization = endpoint(
                    "auth-url",
                    s.auth_url.as_ref(),
                    metadata.authorization_endpoint,
                )?
                .ok_or("Missing OAuth2 auth-url")?;
                let token = endpoint("token-url", s.token_url.as_ref(), metadata.token_endpoint)?
                    .ok_or("Missing OAuth2 token-url")?;
                let jwks = endpoint("jwks-url", s.jwks_url.as_ref(), metadata.jwks_uri)?
                    .ok_or("Missing OAuth2 jwks-url")?;
                let end_session = endpoint(
                    "end-session-url",
                    s.end_session_url.as_ref(),
                    metadata.end_session_endpoint,
                )?;
                let info = if s.discovery.as_ref().is_none_or(|d| d.use_userinfo) {
                    endpoint(
                        "userinfo-url",
                        s.userinfo_url.as_ref(),
                        metadata.userinfo_endpoint,
                    )?
                } else {
                    None
                };
                let verifier = match info {
                    Some(url) => Verifier::UserInfo(url),
                    None => Verifier::Local {
                        issuer: s
                            .access_token_issuer
                            .clone()
                            .or(metadata.access_token_issuer)
                            .unwrap_or_else(|| s.issuer.clone()),
                    },
                };
                Ok::<_, String>(Endpoints {
                    session: s
                        .refresh
                        .as_ref()
                        .map(|r| session::SessionCodec::new(r, node_version))
                        .transpose()?,
                    challenge: challenge(&token, &s.scopes)?,
                    verifier,
                    authorization,
                    token,
                    keys: AccessKeys::new(jwks),
                    end_session,
                })
            })
            .await
            .map(|_| ())
    }

    pub(crate) fn challenge(&self) -> Option<&HeaderValue> {
        self.active.get().map(|p| &p.challenge)
    }

    async fn access_claims(&self, token: &str) -> Option<Map<String, Value>> {
        if token.is_empty() {
            return None;
        }
        let endpoints = self.active.get()?;
        match &endpoints.verifier {
            Verifier::UserInfo(url) => {
                let (status, body) = get(url, None, Some(token))
                    .await
                    .inspect_err(|_| tracing::warn!("OAuth2 UserInfo request failed"))
                    .ok()?;
                if status.as_u16() != 200 {
                    tracing::warn!(%status, "OAuth2 UserInfo request rejected");
                    return None;
                }
                let claims: Map<String, Value> = serde_json::from_slice(&body)
                    .inspect_err(|_| tracing::warn!("Invalid OAuth2 UserInfo response"))
                    .ok()?;
                if !claims.get("sub").is_some_and(Value::is_string) {
                    tracing::warn!("Missing OAuth2 UserInfo subject");
                    return None;
                }
                Some(claims)
            }
            Verifier::Local { issuer } => {
                let claims = endpoints
                    .keys
                    .claims(token, self.settings.jwt_type.as_deref())
                    .await?;
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .ok()?
                    .as_secs_f64();
                valid_claims(&claims, issuer, &self.settings, now).then_some(claims)
            }
        }
    }

    pub(crate) async fn authenticate(&self, token: &str) -> Option<(String, String)> {
        let claims = self.access_claims(token).await?;
        let principal = claims.get(&self.settings.principal_field)?.as_str()?;
        Some((principal.to_owned(), self.mapping.apply(principal)?))
    }
}

fn valid_claims(c: &Map<String, Value>, issuer: &str, s: &OAuth2Settings, now: f64) -> bool {
    let skew = s.max_clock_skew.as_secs_f64().round();
    if c.get("iss").and_then(Value::as_str) != Some(issuer)
        || !c.contains_key(&s.principal_field)
        || c.get("exp")
            .is_some_and(|v| v.as_f64().is_none_or(|exp| now - skew >= exp))
        || c.get("nbf")
            .is_some_and(|v| v.as_f64().is_none_or(|nbf| now + skew < nbf))
    {
        return false;
    }
    let trusted = |aud: &str| aud == s.client_id || s.additional_audiences.iter().any(|a| a == aud);
    match c.get("aud") {
        None => true,
        Some(Value::String(a)) => trusted(a),
        Some(Value::Array(a)) => {
            a.is_empty()
                || (a.iter().all(Value::is_string)
                    && a.iter().any(|v| v.as_str().is_some_and(trusted)))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
