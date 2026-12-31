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

//! A user session belongs to one catalog generation. The formatted Iceberg
//! session ID is not an authority key: absence and literal "default" differ.

use super::*;
use novarocks_connector_types::CatalogCredentials;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Clone, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(super) struct UserSession {
    pub(super) user: Arc<str>,
    pub(super) groups: Vec<String>,
    pub(super) query: String,
    pub(super) source: Option<String>,
    pub(super) definer: bool,
}

impl UserSession {
    fn id(&self) -> String {
        format!(
            "{}-{}-{}",
            self.user,
            self.query,
            self.source.as_deref().unwrap_or("default")
        )
    }

    fn subject(&self, catalog: &str, version: &str, issued: u64) -> SecretValue {
        // TrinoRestCatalog.convert uses an unsecured subject assertion. The
        // catalog parent, when present, is the actor in the exchange.
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
        let claims = serde_json::json!({
            "sub":self.user.as_ref(),"iat":issued,"iss":version,
            "user":self.user.as_ref(),"source":self.source.as_deref().unwrap_or(""),
            "trinoCatalog":catalog,"trinoVersion":version,
        });
        let body = URL_SAFE_NO_PAD.encode(claims.to_string());
        SecretValue::new(format!("{header}.{body}."))
    }
}

#[derive(Default)]
pub(super) struct UserSessions(Mutex<IdleSessions>);

// Design: ADR-0472 (docs/adr/ADR-0472-keep-explicit-iceberg-authorization-with-the-caller.md)
/// Attached only to the original statement's credentials. Separate catalogs
/// may select the same input but have different issuers and parent grants.
/// Values retain no reference to the attachment and own no background work.
#[derive(Default)]
pub(super) struct RequestSessions(Mutex<HashMap<uuid::Uuid, IdleSessions>>);

impl RequestSessions {
    pub(super) fn get(
        &self,
        generation: uuid::Uuid,
        key: &UserSession,
        timeout: Duration,
    ) -> Arc<ChildSession> {
        if timeout.is_zero() {
            return Arc::new(ChildSession::new(key.id()));
        }
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(generation)
            .or_default()
            .access(key, timeout, Instant::now())
    }
}

#[derive(Default)]
struct IdleSessions {
    by_user: HashMap<Arc<UserSession>, (Instant, Arc<ChildSession>)>,
    // Include the key because multiple requests can observe the same instant.
    by_access: BTreeSet<(Instant, Arc<UserSession>)>,
}

impl UserSessions {
    pub(super) fn get(&self, key: &UserSession, timeout: Duration) -> Arc<ChildSession> {
        if timeout.is_zero() {
            return Arc::new(ChildSession::new(key.id()));
        }
        let mut sessions = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.access(key, timeout, Instant::now())
    }
}

impl IdleSessions {
    fn access(&mut self, key: &UserSession, timeout: Duration, now: Instant) -> Arc<ChildSession> {
        // All entries in one catalog generation have the same idle timeout.
        while let Some((used, oldest)) = self.by_access.first() {
            if now.duration_since(*used) < timeout {
                break;
            }
            self.by_user.remove(oldest);
            self.by_access.pop_first();
        }
        let (key, session) = match self.by_user.remove_entry(key) {
            Some((key, (used, session))) => {
                self.by_access.remove(&(used, key.clone()));
                (key, session)
            }
            None => (Arc::new(key.clone()), Arc::new(ChildSession::new(key.id()))),
        };
        self.by_access.insert((now, key.clone()));
        self.by_user.insert(key, (now, session.clone()));
        session
    }
}

#[derive(Clone)]
pub(super) enum ChildGrant {
    Direct(Token),
    Client(IcebergOAuth2Credential),
    Typed {
        subject: SecretValue,
        kind: &'static str,
    },
    User {
        session: UserSession,
        catalog: String,
        version: String,
    },
}

impl ChildGrant {
    pub(super) fn explicit(input: &CatalogCredentials) -> Result<Self, BindingStepError> {
        // Only the selected key reaches the connector. A malformed value
        // cannot expose another key or enable the generated subject.
        if let Some(token) = input.get("token") {
            return Token::new(
                SecretValue::new(token),
                ACCESS_TOKEN_TYPE.into(),
                Instant::now(),
                None,
            )
            .map(Self::Direct);
        }
        if let Some(value) = input.get("credential") {
            return Ok(Self::Client(IcebergOAuth2Credential::parse(value)));
        }
        for kind in [
            "urn:ietf:params:oauth:token-type:id_token",
            ACCESS_TOKEN_TYPE,
        ] {
            if let Some(subject) = input.get(kind) {
                return Ok(Self::Typed {
                    subject: SecretValue::new(subject),
                    kind,
                });
            }
        }
        Err(BindingFailure::TokenRejected.into())
    }
}

pub(super) struct ChildSession {
    session_id: String,
    token: AttemptCell<Token, AttemptFailure>,
}

impl ChildSession {
    pub(super) fn new(session_id: String) -> Self {
        Self {
            session_id,
            token: AttemptCell::default(),
        }
    }

    pub(super) fn expired(&self, now: Instant) -> bool {
        self.token
            .ready()
            .is_some_and(|token| token.is_expired(now))
    }

    pub(super) fn needs_parent(&self, grant: &ChildGrant) -> bool {
        match grant {
            ChildGrant::Direct(_) => false,
            ChildGrant::Client(_) => self.token.last_success().is_none(),
            ChildGrant::Typed { .. } => self
                .token
                .last_success()
                .is_none_or(|token| token.is_expired(Instant::now())),
            ChildGrant::User { .. } => true,
        }
    }

    pub(super) async fn authorize(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
        grant: ChildGrant,
        parent: Option<Token>,
    ) -> Result<Token, AttemptFailure> {
        let (policy, config) = owner
            .effective
            .get()
            .ok_or_else(|| AttemptFailure::local(BindingFailure::InvalidServerConfig.into()))?;
        let signed = owner.access.as_ref().is_some_and(|access| access.signing.is_some());
        let exchange = policy.exchange;
        let refresh = policy.refresh && (exchange || matches!(grant, ChildGrant::Client(_)));
        let token = self
            .token
            .get_or_attempt_while(
                |t| t.reusable(Instant::now(), refresh),
                |id, previous| {
                    let config = config.clone();
                    let http = owner.http.clone();
                    let context = context.clone().with_catalog_credentials(None);
                    let activity = owner.activity.clone();
                    let session_id = self.session_id.clone();
                    async move {
                        let _initializer = activity
                            .as_ref()
                            .map(|a| a.enter(CatalogActivityPhase::AuthorizationInitializer));
                        let result = async {
                            // A file operation may span the entire refresh window.
                            // Renew a live child with its own token. After expiry
                            // only the original authorized grant can re-establish it.
                            if previous.is_some() && !refresh {
                                return Err(token_expired());
                            }
                            let actor = || {
                                match &parent {
                                    Some(token) if !token.is_expired(Instant::now()) => Ok(Some(token)),
                                    None if signed => Ok(None),
                                    _ => Err(token_expired()),
                                }
                            };
                            if let Some(subject) = &previous
                                && exchange
                                && !subject.is_expired(Instant::now())
                            {
                                return Grant::Exchange {
                                    subject,
                                    expired_credential: None,
                                }
                                .request(&config, &http, &context)
                                .await;
                            }
                            let (subject, kind) = match grant {
                                ChildGrant::Client(credential) => {
                                    let request = match &previous {
                                        // Only the original client may authenticate
                                        // an exchange of its own expired token.
                                        Some(subject) if exchange => Grant::Exchange {
                                            subject,
                                            expired_credential: Some(&credential),
                                        },
                                        // The parent authenticates initial acquisition.
                                        // A non-exchange renewal uses only this client.
                                        _ => Grant::ClientCredentials {
                                            credential: &credential,
                                            bootstrap_bearer: if previous.is_none() {
                                                actor()?
                                            } else {
                                                None
                                            },
                                        },
                                    };
                                    return request.request(&config, &http, &context).await;
                                }
                                ChildGrant::Direct(token) => {
                                    if token.is_expired(Instant::now()) {
                                        return Err(token_expired());
                                    }
                                    return Ok(token);
                                }
                                ChildGrant::Typed { subject, kind } => (subject, kind),
                                ChildGrant::User {
                                    session,
                                    catalog,
                                    version,
                                } => {
                                    debug_assert_eq!(session_id, session.id());
                                    let issued = SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .map_err(|_| BindingFailure::TokenUnavailable)?
                                        .as_secs();
                                    (session.subject(&catalog, &version, issued), JWT_TYPE)
                                }
                            };
                            let mut headers = config.token_request_headers();
                            let mut form = vec![
                                ("grant_type", TOKEN_EXCHANGE_GRANT),
                                ("scope", config.scope.expose_secret()),
                                ("subject_token", subject.expose_secret()),
                                ("subject_token_type", kind),
                            ];
                            if let Some(parent) = actor()? {
                                headers.insert(AUTHORIZATION, parent.header.clone());
                                form.push(("actor_token", parent.value.expose_secret()));
                                form.push(("actor_token_type", parent.issued_type.as_str()));
                            }
                            if let Some(value) = &config.audience {
                                form.push(("audience", value));
                            }
                            if let Some(value) = &config.resource {
                                form.push(("resource", value));
                            }
                            let started = Instant::now();
                            let response =
                                request_token(&http, &config, headers, form, &context).await?;
                            Token::from_response(response, started)
                        }
                        .await;
                        result.map_err(|cause| AttemptFailure::from_cause(id, cause))
                    }
                    .boxed()
                },
            )
            .await?;
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    // Observe the private authentication cache without inspecting a real
    // catalog's requests or relying on request counts.
    use super::*;

    fn key(source: Option<&str>) -> UserSession {
        UserSession {
            user: Arc::from("alice"),
            query: "query-1".to_owned(),
            groups: vec![],
            source: source.map(str::to_owned),
            definer: false,
        }
    }

    #[test]
    fn context_preserves_source_presence_without_adding_headers() {
        let empty = key(Some(""));
        let missing = key(None);
        let explicit = key(Some("default"));
        assert_eq!(missing.id(), "alice-query-1-default");
        assert_eq!(missing.id(), explicit.id());
        assert_eq!(empty.id(), "alice-query-1-");
        let token = missing.subject("lake", "published", 123);
        let segments: Vec<_> = token.expose_secret().split('.').collect();
        assert_eq!(segments.len(), 3);
        assert_eq!(segments[2], "");
        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(segments[1]).unwrap()).unwrap();
        assert_eq!(
            claims,
            serde_json::json!({"sub":"alice","user":"alice","source":"","trinoCatalog":"lake","trinoVersion":"published","iss":"published","iat":123})
        );
    }

    #[test]
    fn cache_separates_ambiguous_ids_owners_and_new_queries() {
        let users = UserSessions::default();
        let timeout = Duration::from_secs(3600);
        let a = key(None);
        let first = users.get(&a, timeout);
        assert!(Arc::ptr_eq(&first, &users.get(&a, timeout)));
        for other in [
            key(Some("default")),
            key(Some("")),
            UserSession {
                definer: true,
                ..a.clone()
            },
            UserSession {
                query: "query-2".to_owned(),
                ..a.clone()
            },
        ] {
            assert!(!Arc::ptr_eq(&first, &users.get(&other, timeout)));
        }
        assert!(!Arc::ptr_eq(
            &users.get(&a, Duration::ZERO),
            &users.get(&a, Duration::ZERO)
        ));
    }

    #[tokio::test]
    async fn an_idle_user_resumes_through_the_original_grant_after_expiry() {
        use crate::rest_protocol::test_server::{Reply, Script, TestServer};
        let server = TestServer::start(
            Script::new()
                .on("POST", "/idp/token", Reply::token("fresh-user"))
                .on(
                    "GET",
                    "/v1/config",
                    Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{}})),
                ),
        );
        for enabled in [false, true] {
            let owner = super::super::tests::owner(
                ClusterRole::Coordinator,
                &server,
                crate::catalog_config::IcebergOAuth2DeploymentInput {
                    token: Some("service"),
                    token_refresh_enabled: Some(enabled),
                    ..Default::default()
                },
            );
            crate::rest_protocol::configuration::establish(&owner, &Default::default())
                .await
                .unwrap();
            let user = key(None);
            let session = ChildSession::new(user.id());
            let old = Token::new(
                SecretValue::new("expired-user"),
                ACCESS_TOKEN_TYPE.to_owned(),
                Instant::now(),
                Some(0),
            )
            .unwrap();
            session
                .token
                .get_or_attempt(|_| async move { Ok(old) }.boxed())
                .await
                .unwrap();
            let parent = Token::new(
                SecretValue::new("service"),
                ACCESS_TOKEN_TYPE.to_owned(),
                Instant::now(),
                None,
            )
            .unwrap();
            let grant = ChildGrant::User {
                session: user,
                catalog: "lake".into(),
                version: "published".into(),
            };
            let result = session
                .authorize(&owner, &RequestContext::for_read(), grant, Some(parent))
                .await;
            if enabled {
                assert_eq!(result.unwrap().header, "Bearer fresh-user");
            } else {
                assert!(result.is_err());
                assert_eq!(server.count("POST", "/idp/token"), 0);
            }
        }
        let requests = server.requests_to("POST", "/idp/token");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].header("authorization"), Some("Bearer service"));
        let form = requests[0].form();
        assert!(
            form.iter()
                .any(|(key, value)| key == "subject_token_type" && value == JWT_TYPE)
        );
        assert!(!form.iter().any(|(_, value)| value == "expired-user"));
    }

    #[test]
    fn idle_expiry_releases_only_unused_cached_sessions() {
        let mut users = IdleSessions::default();
        let ttl = Duration::from_secs(60);
        let a = key(Some("a"));
        let b = key(Some("b"));
        let now = Instant::now();
        let active = users.access(&a, ttl, now);
        let held = users.access(&b, ttl, now);
        assert_eq!(users.by_access.len(), 2);
        assert!(Arc::ptr_eq(&active, &users.access(&a, ttl, now + ttl / 2)));
        assert!(Arc::ptr_eq(&active, &users.access(&a, ttl, now + ttl)));
        assert_eq!(users.by_user.len(), 1);
        assert_eq!(users.by_access.len(), 1);
        assert!(!Arc::ptr_eq(&held, &users.access(&b, ttl, now + ttl)));
        assert_eq!(held.session_id, b.id());
    }

    #[test]
    fn only_reported_expiration_strictly_beyond_one_minute_is_shareable() {
        let now = Instant::now();
        let mut token = Token::new(
            SecretValue::new("opaque"),
            ACCESS_TOKEN_TYPE.to_owned(),
            now,
            Some(3600),
        )
        .unwrap();
        assert!(!token.shareable(now));
        token.reported_expiration = true;
        assert!(token.shareable(now + Duration::from_secs(3539)));
        assert!(!token.shareable(now + Duration::from_secs(3540)));
        assert!(!token.shareable(now + Duration::from_secs(3541)));
    }
}
