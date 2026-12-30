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

//! Exchange the code and validate the provider response before any SQL identity mapping.
use super::session::Grant;
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use url::form_urlencoded::Serializer;

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    id_token: Option<String>,
    refresh_token: Option<String>,
    expires_in: Option<Value>,
}

/// Only the authorization response can supply the UI's logout hint.
/// The ID token never enters the serialized grant.
pub(super) struct Authorization {
    pub grant: Grant,
    pub id: Option<String>,
}

fn component(value: &str) -> String {
    Serializer::new(String::new())
        .append_key_only(value)
        .finish()
}

fn expiration(
    lifetime: Option<&Value>,
    claims: &Map<String, Value>,
    now: SystemTime,
) -> Option<SystemTime> {
    let lifetime = match lifetime {
        Some(Value::String(value)) => value.parse::<u64>().ok()?,
        Some(value) => value.as_u64()?,
        None => 0,
    };
    let from_provider = (lifetime != 0)
        .then(|| now.checked_add(Duration::from_secs(lifetime)))
        .flatten();
    let from_claims = match claims.get("exp") {
        Some(value) => {
            Some(UNIX_EPOCH.checked_add(Duration::try_from_secs_f64(value.as_f64()?).ok()?)?)
        }
        None => None,
    };
    from_provider.into_iter().chain(from_claims).min()
}

fn valid_id(
    c: &Map<String, Value>,
    s: &OAuth2Settings,
    nonce: Option<&str>,
    now: f64,
) -> Option<()> {
    let client = s.client_id.as_str();
    let skew = s.max_clock_skew.as_secs_f64().round();
    let audience = match c.get("aud")? {
        Value::String(a) => a == client,
        Value::Array(list) => list.iter().all(Value::is_string) && list.iter().any(|a| a == client),
        _ => false,
    };
    (audience
        && c.get("iss")?.as_str()? == s.issuer
        && !c.get("sub")?.as_str()?.is_empty()
        && nonce.is_none_or(|expected| c.get("nonce").and_then(Value::as_str) == Some(expected))
        && c.get("azp").is_none_or(|azp| azp == client)
        && c.get("iat")?.as_f64()? <= now + skew
        && c.get("exp")?.as_f64()? > now - skew
        && c.get("nbf")
            .is_none_or(|nbf| nbf.as_f64().is_some_and(|t| t <= now + skew)))
    .then_some(())
}

pub(super) enum ExchangeFailure {
    /// No parsed OAuth response to deliver. The client can log in again.
    Unavailable,
    /// The provider denied this grant or the returned tokens failed validation.
    Rejected,
}

impl Provider {
    pub(super) fn oidc(&self) -> bool {
        self.settings.scopes.iter().any(|scope| scope == "openid")
    }

    pub(super) async fn redeem(
        &self,
        code: &str,
        callback: &str,
        nonce: Option<&str>,
    ) -> Option<Authorization> {
        let form = Serializer::new(String::new())
            .append_pair("grant_type", "authorization_code")
            .append_pair("code", code)
            .append_pair("redirect_uri", callback)
            .finish();
        if self.oidc() && nonce.is_none() {
            return None;
        }
        self.exchange(form, nonce).await.ok()
    }

    pub(super) async fn refresh_grant(&self, refresh: &str) -> Result<Grant, ExchangeFailure> {
        let form = Serializer::new(String::new())
            .append_pair("grant_type", "refresh_token")
            .append_pair("refresh_token", refresh)
            .append_pair("scope", &self.settings.scopes.join(" "))
            .finish();
        let mut grant = self.exchange(form, None).await?.grant;
        if grant.refresh.is_none() {
            grant.refresh = Some(refresh.to_owned());
        }
        Ok(grant)
    }

    async fn exchange(
        &self,
        form: String,
        nonce: Option<&str>,
    ) -> Result<Authorization, ExchangeFailure> {
        use ExchangeFailure::{Rejected, Unavailable};
        let endpoints = self.active.get().ok_or(Unavailable)?;
        let settings = &self.settings;
        let basic = STANDARD.encode(format!(
            "{}:{}",
            component(&settings.client_id),
            component(settings.client_secret.expose_secret())
        ));
        let (status, body) = crate::jwt::fetch::token_response(&endpoints.token, &basic, &form)
            .await
            .map_err(|_| Unavailable)?;
        let mut json: Map<String, Value> =
            serde_json::from_slice(&body).map_err(|_| Unavailable)?;
        if json
            .get("error")
            .and_then(Value::as_str)
            .is_some_and(|e| !e.is_empty())
        {
            return Err(Rejected);
        }
        if status != http::StatusCode::OK {
            return Err(Unavailable);
        }
        if settings.refresh.is_none() {
            json.remove("refresh_token");
        }
        let response: TokenResponse =
            serde_json::from_value(Value::Object(json)).map_err(|_| Unavailable)?;
        self.validate_grant(endpoints, response, nonce)
            .await
            .ok_or(Rejected)
    }

    async fn validate_grant(
        &self,
        endpoints: &Endpoints,
        response: TokenResponse,
        nonce: Option<&str>,
    ) -> Option<Authorization> {
        let settings = &self.settings;
        let now = SystemTime::now();
        let access = response.access_token;
        if !response.token_type.eq_ignore_ascii_case("Bearer") || access.is_empty() {
            return None;
        }
        if self.oidc() {
            let claims = endpoints
                .keys
                .id_claims(response.id_token.as_deref()?, &access)
                .await?;
            valid_id(
                &claims,
                settings,
                nonce,
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .ok()?
                    .as_secs_f64(),
            )?;
        }
        let claims = self.access_claims(&access).await?;
        let expires = expiration(response.expires_in.as_ref(), &claims, now)?;
        Some(Authorization {
            id: if self.oidc() { response.id_token } else { None },
            grant: Grant {
                access,
                expires,
                refresh: response.refresh_token.filter(|t| !t.is_empty()),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn earliest_known_expiration_is_required() {
        let now = UNIX_EPOCH + Duration::from_secs(100);
        let mut c = Map::new();
        let at = |seconds| Some(now + Duration::from_secs(seconds));
        assert_eq!(expiration(Some(&0.into()), &c, now), None);
        assert_eq!(expiration(Some(&"10".into()), &c, now), at(10));
        c.insert("exp".into(), 105.into());
        assert_eq!(expiration(None, &c, now), at(5));
        assert_eq!(expiration(Some(&10.into()), &c, now), at(5));
        assert_eq!(expiration(Some(&2.into()), &c, now), at(2));
    }
}
