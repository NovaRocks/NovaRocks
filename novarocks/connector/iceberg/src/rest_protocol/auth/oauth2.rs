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

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use novarocks_connector_api::connector::CatalogActivityPhase;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use tokio::time::Instant;

use super::{
    AUTHORIZATION, AttemptCell, AttemptFailure, BindingFailure, BindingStepError, ClusterRole,
    FutureExt, HeaderMap, HeaderValue, IcebergOAuth2Deployment, PersistentRestConfig,
    RequestContext, RestAuthOwner, SecretValue, TokenResponse, bearer_value, request_token,
};
use crate::catalog_config::IcebergOAuth2Credential;

const TOKEN_EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const ACCESS_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";
const MAX_REFRESH_LEAD: Duration = Duration::from_secs(5 * 60);

pub(super) struct RoleOAuth2 {
    policy: RoleOAuth2Policy,
    token: AttemptCell<Token, AttemptFailure>,
}

#[derive(Clone)]
struct RoleOAuth2Policy {
    role: ClusterRole,
    bearer: Option<Token>,
    credential: Option<IcebergOAuth2Credential>,
    refresh_enabled: bool,
    exchange_enabled: bool,
}

impl RoleOAuth2 {
    pub(super) fn new(
        role: ClusterRole,
        deployment: &IcebergOAuth2Deployment,
    ) -> Result<Self, String> {
        let identity = deployment.identity();
        let bearer = identity
            .token()
            .cloned()
            .map(|value| Token::new(value, ACCESS_TOKEN_TYPE.to_owned(), Instant::now(), None))
            .transpose()
            .map_err(|_| "REST bearer token is not usable".to_string())?;
        let policy = RoleOAuth2Policy {
            role,
            bearer,
            credential: identity.credential().cloned(),
            refresh_enabled: deployment.token_refresh_enabled(),
            exchange_enabled: deployment.token_exchange_enabled(),
        };
        Ok(Self {
            policy,
            token: AttemptCell::default(),
        })
    }

    pub(super) async fn authorization(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
    ) -> Result<HeaderValue, AttemptFailure> {
        let can_renew = self.policy.refresh_enabled
            && (self.policy.exchange_enabled || self.policy.credential.is_some());
        let token = self
            .token
            .get_or_attempt_while(
                |token| token.reusable(Instant::now(), can_renew),
                |id, previous| {
                    let policy = self.policy.clone();
                    let http = owner.http.clone();
                    let persistent = owner.persistent.clone();
                    let activity = owner.activity.clone();
                    let context = context.clone();
                    async move {
                        let _initializer = activity.as_ref().map(|activity| {
                            activity.enter(CatalogActivityPhase::AuthorizationInitializer)
                        });
                        let result = async {
                            match policy.grant(previous.as_ref(), Instant::now())? {
                                Selection::Use(token) => Ok(token.clone()),
                                Selection::Request(grant) => {
                                    let mut headers = persistent.token_request_headers();
                                    let form = grant.prepare(&persistent, &mut headers)?;
                                    let started = Instant::now();
                                    let response =
                                        request_token(&http, &persistent, headers, form, &context)
                                            .await?;
                                    Token::from_response(response, started)
                                }
                            }
                        }
                        .await;
                        result.map_err(|cause| AttemptFailure::from_cause(id, cause))
                    }
                    .boxed()
                },
            )
            .await?;
        Ok(token.header)
    }
}

enum Selection<'a> {
    Use(&'a Token),
    Request(Grant<'a>),
}

enum Grant<'a> {
    ClientCredentials {
        credential: &'a IcebergOAuth2Credential,
        bootstrap_bearer: Option<&'a Token>,
    },
    Exchange {
        subject: &'a Token,
        expired_credential: Option<&'a IcebergOAuth2Credential>,
    },
}

impl RoleOAuth2Policy {
    fn grant<'a>(
        &'a self,
        previous: Option<&'a Token>,
        now: Instant,
    ) -> Result<Selection<'a>, BindingStepError> {
        if previous.is_none()
            && self.role == ClusterRole::Coordinator
            && let Some(credential) = &self.credential
        {
            return Ok(Selection::Request(Grant::ClientCredentials {
                credential,
                bootstrap_bearer: self.bearer.as_ref(),
            }));
        }
        let Some(subject) = previous.or(self.bearer.as_ref()) else {
            let credential = self
                .credential
                .as_ref()
                .ok_or(BindingFailure::TokenUnavailable)?;
            return Ok(Selection::Request(Grant::ClientCredentials {
                credential,
                bootstrap_bearer: None,
            }));
        };
        // A configured catalog bearer establishes the session directly while
        // valid. A subsequent request may renew it as it approaches expiration.
        if previous.is_none() && !subject.is_expired(now) {
            return Ok(Selection::Use(subject));
        }
        if !self.refresh_enabled {
            return Err(token_expired());
        }
        if self.exchange_enabled {
            let expired_credential = if subject.is_expired(now) {
                Some(self.credential.as_ref().ok_or_else(token_expired)?)
            } else {
                None
            };
            return Ok(Selection::Request(Grant::Exchange {
                subject,
                expired_credential,
            }));
        }
        let credential = self.credential.as_ref().ok_or_else(token_expired)?;
        Ok(Selection::Request(Grant::ClientCredentials {
            credential,
            bootstrap_bearer: None,
        }))
    }
}

impl<'a> Grant<'a> {
    fn prepare(
        self,
        persistent: &'a PersistentRestConfig,
        headers: &mut HeaderMap,
    ) -> Result<Vec<(&'static str, &'a str)>, BindingStepError> {
        let mut form = vec![("scope", persistent.scope.expose_secret())];
        if let Some(audience) = &persistent.audience {
            form.push(("audience", audience));
        }
        if let Some(resource) = &persistent.resource {
            form.push(("resource", resource));
        }
        match self {
            Self::ClientCredentials {
                credential,
                bootstrap_bearer,
            } => {
                if let Some(token) = bootstrap_bearer {
                    headers.insert(AUTHORIZATION, token.header.clone());
                }
                form.push(("grant_type", "client_credentials"));
                if let Some(id) = credential.client_id() {
                    form.push(("client_id", id.expose_secret()));
                }
                form.push(("client_secret", credential.client_secret().expose_secret()));
            }
            Self::Exchange {
                subject,
                expired_credential,
            } => {
                let authorize = match expired_credential {
                    Some(credential) => basic_value(credential)?,
                    None => subject.header.clone(),
                };
                headers.insert(AUTHORIZATION, authorize);
                form.push(("grant_type", TOKEN_EXCHANGE_GRANT));
                form.push(("subject_token", subject.value.expose_secret()));
                form.push(("subject_token_type", &subject.issued_type));
            }
        }
        Ok(form)
    }
}

fn basic_value(credential: &IcebergOAuth2Credential) -> Result<HeaderValue, BindingStepError> {
    let secret = credential.client_secret().expose_secret();
    let encoded = match credential.client_id() {
        Some(id) => STANDARD.encode(format!("{}:{secret}", id.expose_secret())),
        None => STANDARD.encode(secret),
    };
    let mut value = HeaderValue::from_str(&format!("Basic {encoded}"))
        .map_err(|_| BindingFailure::TokenUnavailable)?;
    value.set_sensitive(true);
    Ok(value)
}

#[derive(Clone)]
struct Token {
    value: SecretValue,
    header: HeaderValue,
    issued_type: String,
    lifetime: Option<TokenLifetime>,
}

#[derive(Clone, Copy)]
struct TokenLifetime {
    expires_at: Instant,
    refresh_at: Instant,
}

impl Token {
    fn new(
        value: SecretValue,
        issued_type: String,
        started: Instant,
        expires_in: Option<u64>,
    ) -> Result<Self, BindingStepError> {
        let header = (!value.is_empty())
            .then(|| bearer_value(value.expose_secret()))
            .flatten()
            .ok_or(BindingFailure::TokenUnavailable)?;
        let lifetime = match jwt_expiration(value.expose_secret()) {
            Some(expiration) => {
                let remaining = expiration
                    .duration_since(SystemTime::now())
                    .unwrap_or_default();
                Some(TokenLifetime::from_duration(Instant::now(), remaining)?)
            }
            None => expires_in
                .map(|seconds| TokenLifetime::from_duration(started, Duration::from_secs(seconds)))
                .transpose()?,
        };
        Ok(Self {
            value,
            header,
            issued_type,
            lifetime,
        })
    }

    fn from_response(response: TokenResponse, started: Instant) -> Result<Self, BindingStepError> {
        if !response.token_type.eq_ignore_ascii_case("Bearer") {
            return Err(BindingFailure::TokenUnavailable.into());
        }
        let token = Self::new(
            SecretValue::new(response.access_token),
            response
                .issued_token_type
                .unwrap_or_else(|| ACCESS_TOKEN_TYPE.to_owned()),
            started,
            response.expires_in,
        )?;
        if token.is_expired(Instant::now()) {
            return Err(token_expired());
        }
        Ok(token)
    }

    fn is_expired(&self, now: Instant) -> bool {
        self.lifetime
            .is_some_and(|lifetime| lifetime.expires_at <= now)
    }

    fn reusable(&self, now: Instant, refresh_enabled: bool) -> bool {
        self.lifetime.is_none_or(|lifetime| {
            let usable_until = if refresh_enabled {
                lifetime.refresh_at
            } else {
                lifetime.expires_at
            };
            now < usable_until
        })
    }
}

impl TokenLifetime {
    fn from_duration(started: Instant, duration: Duration) -> Result<Self, BindingStepError> {
        let expires_at = started
            .checked_add(duration)
            .ok_or(BindingFailure::TokenUnavailable)?;
        let lead = (duration / 10).min(MAX_REFRESH_LEAD);
        Ok(Self {
            expires_at,
            refresh_at: expires_at - lead,
        })
    }
}

fn jwt_expiration(token: &str) -> Option<SystemTime> {
    #[derive(serde::Deserialize)]
    struct Claims {
        exp: i64,
    }

    let mut segments = token.split('.');
    let (_, payload, _) = (segments.next()?, segments.next()?, segments.next()?);
    if segments.next().is_some() {
        return None;
    }
    let decoded = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let Claims { exp } = serde_json::from_slice(&decoded).ok()?;
    let duration = Duration::from_secs(exp.unsigned_abs());
    if exp < 0 {
        UNIX_EPOCH.checked_sub(duration)
    } else {
        UNIX_EPOCH.checked_add(duration)
    }
}

fn token_expired() -> BindingStepError {
    BindingStepError::from_original(
        BindingFailure::TokenUnavailable,
        ConnectorError::new(
            ConnectorErrorKind::PermissionDenied,
            "REST OAuth2 token cannot be renewed",
        ),
    )
}

#[cfg(test)]
mod tests;
