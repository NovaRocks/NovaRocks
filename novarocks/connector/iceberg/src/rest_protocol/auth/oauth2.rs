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
    AUTHORIZATION, AttemptCell, AttemptFailure, BindingFailure, BindingStepError, FutureExt,
    HeaderMap, HeaderValue, IcebergOAuth2Deployment, PersistentRestConfig, RequestContext,
    RestAuthOwner, SecretValue, TokenResponse, bearer_value, request_token,
};
use crate::catalog_config::IcebergOAuth2Credential;
pub(crate) mod object;
mod sessions;
#[cfg(test)]
use novarocks_cluster_types::ClusterRole;
use sessions::{ChildGrant, UserSession, UserSessions};

pub(super) const JWT_TYPE: &str = "urn:ietf:params:oauth:token-type:jwt";
const TOKEN_EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const ACCESS_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";
const MAX_REFRESH_LEAD: Duration = Duration::from_secs(5 * 60);

pub(super) struct RoleOAuth2 {
    generation: uuid::Uuid,
    users: UserSessions,
    direct_started: Instant,
    policy: RoleOAuth2Policy,
    token: AttemptCell<Token, AttemptFailure>,
}

#[derive(Clone)]
struct RoleOAuth2Policy {
    bearer: Option<Token>,
    credential: Option<IcebergOAuth2Credential>,
    refresh_enabled: bool,
    exchange_enabled: bool,
}

impl RoleOAuth2 {
    pub(super) fn new(deployment: &IcebergOAuth2Deployment) -> Result<Self, String> {
        let identity = deployment.identity();
        let bearer = identity
            .token()
            .cloned()
            .map(|value| Token::new(value, ACCESS_TOKEN_TYPE.to_owned(), Instant::now(), None))
            .transpose()
            .map_err(|_| "REST bearer token is not usable".to_string())?;
        let policy = RoleOAuth2Policy {
            bearer,
            credential: identity.credential().cloned(),
            refresh_enabled: deployment.token_refresh_enabled(),
            exchange_enabled: deployment.token_exchange_enabled(),
        };
        Ok(Self::with_policy(policy))
    }

    /// A SigV4 catalog has an AWS identity but no OAuth service credential.
    /// User and object exchanges still use the same session manager.
    pub(super) fn delegated() -> Self {
        Self::with_policy(RoleOAuth2Policy {
            bearer: None,
            credential: None,
            refresh_enabled: true,
            exchange_enabled: true,
        })
    }

    fn with_policy(policy: RoleOAuth2Policy) -> Self {
        Self {
            generation: uuid::Uuid::now_v7(),
            users: Default::default(),
            direct_started: Instant::now(),
            policy,
            token: AttemptCell::default(),
        }
    }

    pub(super) async fn service(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
    ) -> Result<Token, AttemptFailure> {
        let mut policy = self.policy.clone();
        let mut persistent = owner.persistent.clone();
        if let Some((effective, config)) = owner.effective.get() {
            policy.refresh_enabled = effective.refresh;
            policy.exchange_enabled = effective.exchange;
            persistent = config.clone();
        }
        let direct_limit = if policy.credential.is_none() {
            owner.effective_policy().and_then(|p| p.expires_in_ms)
        } else {
            None
        };
        let started = self.direct_started;
        let initial_header = policy.bearer.as_ref().map(|token| token.header.clone());
        let can_renew =
            policy.refresh_enabled && (policy.exchange_enabled || policy.credential.is_some());
        self.token
            .get_or_attempt_while(
                |token| {
                    token.reusable(Instant::now(), can_renew)
                        && !(direct_limit.is_some()
                            && token.lifetime.is_none()
                            && initial_header.as_ref() == Some(&token.header))
                },
                |id, previous| {
                    let http = owner.http.clone();
                    let activity = owner.activity.clone();
                    let context = context.clone().with_catalog_credentials(None);
                    // Each role bootstraps using its own original deployment values.
                    let config = if previous.is_none() {
                        owner.persistent.clone()
                    } else {
                        persistent
                    };
                    async move {
                        let _initializer = activity
                            .as_ref()
                            .map(|a| a.enter(CatalogActivityPhase::AuthorizationInitializer));
                        let result = async {
                            if let Some(ms) = direct_limit
                                && let Some(mut direct) = policy.bearer.clone()
                                && direct.lifetime.is_none()
                                && previous.as_ref().is_none_or(|t| {
                                    t.header == direct.header && t.lifetime.is_none()
                                })
                            {
                                direct.set_direct_lifetime(started, ms)?;
                                if direct.is_expired(Instant::now()) {
                                    return Err(token_expired());
                                }
                                return Ok(direct);
                            }
                            match policy.grant(previous.as_ref(), Instant::now())? {
                                Selection::Use(token) => Ok(token.clone()),
                                Selection::Request(grant) => {
                                    grant.request(&config, &http, &context).await
                                }
                            }
                        }
                        .await;
                        result.map_err(|cause| AttemptFailure::from_cause(id, cause))
                    }
                    .boxed()
                },
            )
            .await
    }

    /// Standalone file credential providers construct a fresh catalog
    /// session directly. Neither a cached USER grant nor a table object
    /// session participates in the choice.
    async fn file_token(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
        auth: Option<&crate::loaded_table::EndpointAuth>,
    ) -> Result<Token, BindingStepError> {
        use crate::loaded_table::{EndpointAuthSource, EndpointAuthValue};
        if owner.access.as_ref().is_some_and(|access| {
            access.session() == crate::catalog_config::IcebergRestSession::User
        }) && auth.is_none_or(|auth| auth.source == EndpointAuthSource::Catalog)
        {
            return Err(BindingFailure::TokenRejected.into());
        }
        let credential = match auth.map(|auth| &auth.value) {
            Some(EndpointAuthValue::Token(token)) => {
                return Token::new(
                    token.clone(),
                    ACCESS_TOKEN_TYPE.to_owned(),
                    Instant::now(),
                    None,
                );
            }
            Some(EndpointAuthValue::Credential(value)) => {
                IcebergOAuth2Credential::parse(value.expose_secret())
            }
            None => {
                if let Some(token) = &self.policy.bearer {
                    return Ok(token.clone());
                }
                self.policy
                    .credential
                    .clone()
                    .ok_or(BindingFailure::TokenUnavailable)?
            }
        };
        let config = owner
            .effective
            .get()
            .map(|(_, config)| config)
            .unwrap_or(&owner.persistent);
        Grant::ClientCredentials {
            credential: &credential,
            bootstrap_bearer: None,
        }
        .request(config, &owner.http, context)
        .await
    }

    pub(super) async fn parent(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
    ) -> Result<Option<Token>, AttemptFailure> {
        if self.policy.credential.is_none() && self.policy.bearer.is_none() {
            return Ok(None);
        }
        self.service(owner, context).await.map(Some)
    }

    pub(super) async fn authorization(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
    ) -> Result<Option<Token>, AttemptFailure> {
        if let Some(auth) = &context.standalone {
            // Without an inner grant the signed NONE session authenticates
            // the independent GET with this role's AWS identity alone.
            if auth.is_none()
                && owner.access.as_ref().is_some_and(|access| {
                    access.signing.is_some()
                        && access.session() == crate::catalog_config::IcebergRestSession::None
                })
            {
                return Ok(None);
            }
            return self
                .file_token(owner, context, auth.as_ref())
                .await
                .map(Some)
                .map_err(AttemptFailure::local);
        }
        let (Some((policy, config)), Some(access)) = (owner.effective.get(), owner.access.as_ref())
        else {
            return self.parent(owner, context).await;
        };
        if access.session() == crate::catalog_config::IcebergRestSession::User {
            let missing = || AttemptFailure::local(BindingFailure::InvalidServerConfig.into());
            let (key, version) = if let Some(user) = &context.credential_user {
                (
                    UserSession {
                        user: user.user.clone().into(),
                        groups: user.groups.clone(),
                        query: user.query_id.clone(),
                        source: user.source.clone(),
                        definer: user.definer,
                    },
                    user.node_version.clone(),
                )
            } else {
                let original = context.connector().ok_or_else(missing)?;
                let Some(identity) = original.access_identity() else {
                    // Only explicit background operations can use the service identity here.
                    return self.parent(owner, context).await;
                };
                let session = original.statement_session().ok_or_else(missing)?;
                let key = UserSession {
                    user: identity.user().clone(),
                    groups: identity.groups().to_vec(),
                    query: session.query_id().to_owned(),
                    source: session.source().map(str::to_owned),
                    definer: original.is_definer(),
                };
                (key, original.node_version().ok_or_else(missing)?.to_owned())
            };
            let timeout = Duration::from_millis(policy.timeout_ms);
            let (child, grant) = match owner.explicit_grant(context) {
                Some(input) => {
                    let grant = ChildGrant::explicit(input)
                        .map_err(|cause| AttemptFailure::local(update_credentials(cause.step)))?;
                    let child = input
                        .get_or_insert_with(sessions::RequestSessions::default)
                        .get(self.generation, &key, timeout);
                    (child, grant)
                }
                None => (
                    self.users.get(&key, timeout),
                    ChildGrant::User {
                        session: key,
                        catalog: access.catalog_name().ok_or_else(missing)?.to_owned(),
                        version,
                    },
                ),
            };
            // A usable explicit grant is independent of the service token.
            let parent = if child.needs_parent(&grant) {
                self.parent(owner, context).await?
            } else {
                None
            };
            return child
                .authorize(owner, context, grant, parent)
                .await
                .map(Some)
                .map_err(|failure| {
                    if owner.uses_explicit_grant(context)
                        && (failure.step == BindingFailure::TokenRejected
                            || failure.original.as_ref().is_some_and(|error| {
                                error.kind() == ConnectorErrorKind::PermissionDenied
                            }))
                    {
                        AttemptFailure::from_cause(
                            failure.attempt,
                            update_credentials(failure.step),
                        )
                    } else {
                        failure
                    }
                });
        }
        let Some(parent) = self.parent(owner, context).await? else {
            return Ok(None);
        };
        if self.policy.credential.is_none() || parent.shareable(Instant::now()) {
            return Ok(Some(parent));
        }
        if let Some(token) = &self.policy.bearer {
            if token.is_expired(Instant::now()) {
                return Err(AttemptFailure::local(token_expired()));
            }
            return Ok(Some(token.clone()));
        }
        let credential = self
            .policy
            .credential
            .as_ref()
            .ok_or_else(|| AttemptFailure::local(token_expired()))?;
        Grant::ClientCredentials {
            credential,
            bootstrap_bearer: Some(&parent),
        }
        .request(config, &owner.http, context)
        .await
        .map(Some)
        .map_err(AttemptFailure::local)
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
    async fn request(
        self,
        config: &'a PersistentRestConfig,
        http: &super::RestHttpClient,
        context: &RequestContext,
    ) -> Result<Token, BindingStepError> {
        let mut headers = config.token_request_headers();
        let form = self.prepare(config, &mut headers)?;
        let started = Instant::now();
        let response = request_token(http, config, headers, form, context).await?;
        Token::from_response(response, started)
    }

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
pub(crate) struct Token {
    value: SecretValue,
    pub(super) header: HeaderValue,
    issued_type: String,
    lifetime: Option<TokenLifetime>,
    reported_expiration: bool,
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
        let reported = jwt_expiration(value.expose_secret());
        let lifetime = match reported {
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
            reported_expiration: reported.is_some(),
        })
    }

    fn set_direct_lifetime(
        &mut self,
        started: Instant,
        millis: i64,
    ) -> Result<(), BindingStepError> {
        if self.lifetime.is_none() {
            let millis = u64::try_from(millis).map_err(|_| BindingFailure::InvalidServerConfig)?;
            self.lifetime = Some(TokenLifetime::from_duration(
                started,
                Duration::from_millis(millis),
            )?);
            self.reported_expiration = true;
        }
        Ok(())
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

    fn shareable(&self, now: Instant) -> bool {
        self.reported_expiration
            && self.lifetime.is_some_and(|value| {
                value.expires_at.saturating_duration_since(now) > Duration::from_secs(60)
            })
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

fn update_credentials(step: BindingFailure) -> BindingStepError {
    BindingStepError::from_original(
        step,
        ConnectorError::new(
            ConnectorErrorKind::PermissionDenied,
            "Update Iceberg REST catalog credentials to renew user authorization",
        )
        .with_public_failure_detail(),
    )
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
pub(in crate::rest_protocol) mod tests;
