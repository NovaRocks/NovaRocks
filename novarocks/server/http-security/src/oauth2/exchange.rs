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
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use novarocks_secret::SecretValue;
use url::form_urlencoded::Serializer;

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    id_token: Option<String>,
    expires_in: Option<Value>,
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

fn valid_id(c: &Map<String, Value>, s: &OAuth2Settings, nonce: &str, now: f64) -> Option<()> {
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
        && c.get("nonce")?.as_str()? == nonce
        && c.get("azp").is_none_or(|azp| azp == client)
        && c.get("iat")?.as_f64()? <= now + skew
        && c.get("exp")?.as_f64()? > now - skew
        && c.get("nbf")
            .is_none_or(|nbf| nbf.as_f64().is_some_and(|t| t <= now + skew)))
    .then_some(())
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
    ) -> Option<SecretValue> {
        let endpoints = self.active.get()?;
        let settings = &self.settings;
        let basic = STANDARD.encode(format!(
            "{}:{}",
            component(&settings.client_id),
            component(settings.client_secret.expose_secret())
        ));
        let form = Serializer::new(String::new())
            .append_pair("grant_type", "authorization_code")
            .append_pair("code", code)
            .append_pair("redirect_uri", callback)
            .finish();
        let body = crate::jwt::fetch::exchange_code(&endpoints.token, &basic, &form)
            .await
            .ok()?;
        if !body.trim_ascii_start().starts_with(b"{") {
            return None;
        }
        let response: TokenResponse = serde_json::from_slice(&body).ok()?;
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
                nonce?,
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .ok()?
                    .as_secs_f64(),
            )?;
        }
        let claims = self.access_claims(&access).await?;
        expiration(response.expires_in.as_ref(), &claims, now)?;
        Some(SecretValue::new(access))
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
