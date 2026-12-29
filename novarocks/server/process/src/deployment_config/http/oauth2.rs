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

//! OAuth2 uses the same declarations and source tracking in preview and startup.

use super::*;
use novarocks_http_security::config::{Discovery, OAuth2Settings, RefreshKey, RefreshTokens};
use url::Url;

struct Settings<'a>(&'a mut RoleDirectory);

impl Settings<'_> {
    fn read<T>(
        &mut self,
        suffix: &str,
        default: Option<&str>,
        parse: impl Fn(&str) -> Option<T>,
    ) -> Result<Option<T>, Diagnostic> {
        let d = public_declaration(&format!("http-server.authentication.oauth2.{suffix}"));
        let Some(value) = self.0.take_public(d)? else {
            if let Some(raw) = default {
                public_default(self.0, d.key, raw, d.description);
                return Ok(parse(raw));
            }
            return Ok(None);
        };
        let parsed = parse(value.as_str())
            .ok_or_else(|| invalid(self.0, &value, "Invalid OAuth2 property value"))?;
        public_record(self.0, d.key, &value, value.as_str(), d.description);
        Ok(Some(parsed))
    }

    fn required(&self, suffix: &str) -> Diagnostic {
        let key = format!("http-server.authentication.oauth2.{suffix}");
        self.0.error(
            &self.0.source(FilePurpose::Server, &key),
            DiagnosticKind::MissingValue,
            Some("Required OAuth2 property"),
        )
    }

    fn unused(&mut self, suffix: &str) -> Result<(), Diagnostic> {
        let key = format!("http-server.authentication.oauth2.{suffix}");
        if let Some(source) = self.0.public_source(&key) {
            return Err(self.0.error(
                source,
                DiagnosticKind::WrongBinding,
                Some("Unused property for this OAuth2 configuration"),
            ));
        }
        Ok(())
    }

    fn text(&mut self, key: &str) -> Result<Option<String>, Diagnostic> {
        self.read(key, None, |s| Some(s.to_owned()))
    }

    fn refresh(&mut self) -> Result<Option<RefreshTokens>, Diagnostic> {
        if !self
            .read("refresh-tokens", Some("false"), |s| parse_boolean(s).ok())?
            .expect("declared default")
        {
            for suffix in [
                "secret-key",
                "issued-token.timeout",
                "issued-token.issuer",
                "issued-token.audience",
            ] {
                self.unused(&format!("refresh-tokens.{suffix}"))?;
            }
            return Ok(None);
        }
        let key = self
            .read("refresh-tokens.secret-key", None, |s| {
                if s.is_empty() {
                    Some(None)
                } else {
                    RefreshKey::parse(s).map(Some)
                }
            })?
            .flatten();
        let timeout = self
            .read("refresh-tokens.issued-token.timeout", Some("1h"), |s| {
                refresh_interval(s, 0)
            })?
            .expect("declared default");
        let mut name = |suffix| {
            self.read(suffix, Some("Trino_coordinator"), |s| {
                (!s.is_empty()).then(|| s.to_owned())
            })
            .map(|v| v.expect("declared default"))
        };
        Ok(Some(RefreshTokens {
            key,
            timeout,
            issuer: name("refresh-tokens.issued-token.issuer")?,
            audience: name("refresh-tokens.issued-token.audience")?,
        }))
    }

    fn endpoint(&mut self, key: &str, required: bool) -> Result<Option<Url>, Diagnostic> {
        let value = self.read(key, None, |s| Url::parse(s).ok())?;
        if required && value.is_none() {
            return Err(self.required(key));
        }
        Ok(value)
    }
}

fn list(s: &str) -> Vec<String> {
    parse_list(s).into_iter().map(str::to_owned).collect()
}

pub(super) fn prepare(
    input: &mut RoleDirectory,
    mapping: Mapping,
) -> Result<OAuth2Settings, Diagnostic> {
    let mut r = Settings(input);
    let discovery = r
        .read("oidc.discovery", Some("true"), |s| parse_boolean(s).ok())?
        .expect("declared default");
    let issuer = r
        .read("issuer", None, |s| {
            if discovery {
                Url::parse(s).ok()?;
            }
            Some(s.to_owned())
        })?
        .ok_or_else(|| r.required("issuer"))?;
    let client_id = r
        .text("client-id")?
        .ok_or_else(|| r.required("client-id"))?;
    let client_secret = SecretValue::new(
        r.text("client-secret")?
            .ok_or_else(|| r.required("client-secret"))?,
    );
    let (discovery, end_session_url) = if discovery {
        r.unused("end-session-url")?;
        let timeout = r
            .read("oidc.discovery.timeout", Some("30s"), |s| {
                refresh_interval(s, 0)
            })?
            .expect("declared default");
        let use_userinfo = r
            .read("oidc.use-userinfo-endpoint", Some("true"), |s| {
                parse_boolean(s).ok()
            })?
            .expect("declared default");
        (
            Some(Discovery {
                timeout,
                use_userinfo,
            }),
            None,
        )
    } else {
        r.unused("oidc.discovery.timeout")?;
        r.unused("oidc.use-userinfo-endpoint")?;
        (None, r.endpoint("end-session-url", false)?)
    };
    let mut scopes = Vec::new();
    for scope in r
        .read("scopes", Some("openid"), |s| Some(list(s)))?
        .expect("declared default")
    {
        if !scopes.contains(&scope) {
            scopes.push(scope);
        }
    }
    Ok(OAuth2Settings {
        issuer,
        client_id,
        client_secret,
        refresh: r.refresh()?,
        state_key: r.text("state-key")?.map(SecretValue::new),
        challenge_timeout: r
            .read("challenge-timeout", Some("15m"), |s| refresh_interval(s, 1))?
            .expect("declared default"),
        domain_hint: r.text("domain-hint")?,
        auth_url: r.endpoint("auth-url", discovery.is_none())?,
        token_url: r.endpoint("token-url", discovery.is_none())?,
        jwks_url: r.endpoint("jwks-url", discovery.is_none())?,
        userinfo_url: r.endpoint("userinfo-url", false)?,
        end_session_url,
        discovery,
        access_token_issuer: r.text("access-token-issuer")?,
        scopes,
        principal_field: r
            .read("principal-field", Some("sub"), |s| Some(s.to_owned()))?
            .expect("declared default"),
        additional_audiences: r
            .read("additional-audiences", None, |s| Some(list(s)))?
            .unwrap_or_default(),
        jwt_type: r.text("jwt-type")?,
        max_clock_skew: r
            .read("max-clock-skew", Some("1m"), |s| refresh_interval(s, 0))?
            .expect("declared default"),
        mapping,
    })
}
