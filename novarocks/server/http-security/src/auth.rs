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

use crate::{
    DirectoryResult,
    compute::ComputePool,
    config::{AuthenticationConfig, GroupConfig, LdapGroups},
    files::FileTasks,
    jwt::JwtAuthenticator,
    ldap::{GroupFailure, LdapAuthenticator, LdapGroupProvider},
    mapping::{MappingError, UserMapping},
    snapshot::Snapshot,
    store::{Groups, PasswordStore, load_groups},
};
use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose},
};
use http::HeaderMap;
use novarocks_access_control::{
    AccessError, AccessResult, AccessSubject, SystemAccessControl, SystemAction, UserGroups,
};
use novarocks_http_access::{
    AuthenticationError as Error, Authenticator, Challenges, IdentityUse, Method, RequestIdentity,
    WebUiViewer,
};
use novarocks_secret::SecretValue;
use ring::hmac;
use std::{
    fmt,
    sync::{Arc, Mutex, Weak},
};

#[derive(Clone)]
pub struct PreparedAuthentication(Arc<Prepared>, Arc<dyn SystemAccessControl>);

struct Prepared {
    methods: Vec<Method>,
    allow_http: bool,
    fixed: Option<String>,
    fixed_https: bool,
    insecure_mapping: UserMapping,
    password_mapping: UserMapping,
    passwords: Vec<PreparedPassword>,
    jwt: Option<(JwtAuthenticator, UserMapping)>,
    oauth2: Option<Arc<crate::oauth2::Provider>>,
    groups: PreparedGroups,
    // Prepared before the listener starts. Only the running role owns its source.
    active_groups: Mutex<Weak<GroupSource>>,
}

enum PreparedGroups {
    None,
    File(Arc<Snapshot<Groups>>),
    Ldap(Box<LdapGroups>),
}

/// The running role's group names, shared by requests and [`UserGroups`].
enum GroupSource {
    None,
    File(Arc<Snapshot<Groups>>, Arc<FileTasks>),
    Ldap(Box<LdapGroupProvider>),
}

/// One request sees a single file generation.
enum GroupView<'a> {
    File(Option<Arc<Groups>>),
    Ldap(&'a LdapGroupProvider),
}

enum SubjectError {
    Invalid(&'static str),
    CredentialsRejected,
    Unavailable,
}

impl From<SubjectError> for Error {
    fn from(error: SubjectError) -> Self {
        match error {
            SubjectError::Invalid(_) => Self::PermissionDenied,
            SubjectError::CredentialsRejected => Self::ServiceCredentialRejected,
            SubjectError::Unavailable => Self::Unavailable,
        }
    }
}

impl GroupSource {
    async fn view(&self) -> Result<GroupView<'_>, Error> {
        Ok(match self {
            Self::None => GroupView::File(None),
            Self::File(snapshot, files) => GroupView::File(Some(snapshot.current(files).await?)),
            Self::Ldap(provider) => GroupView::Ldap(provider),
        })
    }
}

impl GroupView<'_> {
    async fn subject(&self, name: &str) -> Result<AccessSubject, SubjectError> {
        let groups = match self {
            Self::File(groups) => groups
                .as_ref()
                .and_then(|groups| groups.get(name))
                .cloned()
                .unwrap_or_default(),
            Self::Ldap(provider) => {
                provider
                    .groups(name)
                    .await
                    .map_err(|failure| match failure {
                        GroupFailure::Rejected => SubjectError::CredentialsRejected,
                        GroupFailure::Unavailable => SubjectError::Unavailable,
                    })?
            }
        };
        AccessSubject::new(name, groups.into_iter().collect()).map_err(SubjectError::Invalid)
    }
}

enum PreparedPassword {
    File(Arc<Snapshot<PasswordStore>>),
    Ldap(Box<crate::config::LdapConfig>),
}

impl fmt::Debug for PreparedAuthentication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedAuthentication")
            .field("methods", &self.0.methods)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthenticationSource {
    Methods,
    Password(usize),
    Groups,
    InsecureMapping(MappingError),
    PasswordMapping(MappingError),
    JwtKey,
    JwtMapping(MappingError),
    OAuth2Mapping(MappingError),
}

fn mapping_failure(
    source: fn(MappingError) -> AuthenticationSource,
    error: MappingError,
) -> (AuthenticationSource, String) {
    let message = error.to_string();
    (source(error), message)
}

impl PreparedAuthentication {
    pub fn prepare(config: AuthenticationConfig) -> Result<Self, String> {
        Self::prepare_with_source(config).map_err(|(_, message)| message)
    }

    /// Source indices refer to the ordered list supplied by the role loader.
    pub fn prepare_with_source(
        config: AuthenticationConfig,
    ) -> Result<Self, (AuthenticationSource, String)> {
        use AuthenticationSource::*;
        if config.https_methods.is_empty()
            || config.https_methods.contains(&Method::FixedManagement)
        {
            return Err((
                Methods,
                "expected an ordered list of authentication methods".into(),
            ));
        }
        if config.https_methods.contains(&Method::Jwt) && config.jwt.is_none() {
            return Err((JwtKey, "JWT requires verification keys".into()));
        }
        if config.https_methods.contains(&Method::OAuth2) && config.oauth2.is_none() {
            return Err((Methods, "OAuth2 requires provider settings".into()));
        }
        let oauth2 = config
            .oauth2
            .map(|mut settings| {
                let mapping = UserMapping::prepare(std::mem::take(&mut settings.mapping))
                    .map_err(|e| mapping_failure(OAuth2Mapping, e))?;
                Ok(Arc::new(crate::oauth2::Provider::new(settings, mapping)))
            })
            .transpose()?;
        let jwt = config
            .jwt
            .map(|mut config| {
                let mapping = UserMapping::prepare(std::mem::take(&mut config.mapping))
                    .map_err(|e| mapping_failure(JwtMapping, e))?;
                let jwt = JwtAuthenticator::prepare(config).map_err(|e| (JwtKey, e))?;
                Ok((jwt, mapping))
            })
            .transpose()?;
        if config.https_methods.contains(&Method::Password) && config.passwords.is_empty() {
            return Err((Methods, "PASSWORD requires a password authenticator".into()));
        }
        // The role supplies sources for every consumer it selected. Only the
        // method list decides whether SQL accepts them.
        let passwords = config
            .passwords
            .into_iter()
            .enumerate()
            .map(|(i, file)| match file {
                crate::config::PasswordConfig::File(file) => {
                    Snapshot::prepare(file.refresh, move || PasswordStore::load(&file))
                        .map(Arc::new)
                        .map(PreparedPassword::File)
                        .map_err(|e| (Password(i), e))
                }
                crate::config::PasswordConfig::Ldap(ldap) => Ok(PreparedPassword::Ldap(ldap)),
            })
            .collect::<Result<_, _>>()?;
        let groups = match config.groups {
            None => PreparedGroups::None,
            Some(GroupConfig::File(file)) => {
                Snapshot::prepare(file.refresh, move || load_groups(&file))
                    .map(Arc::new)
                    .map(PreparedGroups::File)
                    .map_err(|e| (Groups, e))?
            }
            Some(GroupConfig::Ldap(ldap)) => PreparedGroups::Ldap(ldap),
        };
        Ok(Self(
            Arc::new(Prepared {
                methods: config.https_methods,
                allow_http: config.allow_insecure_http,
                fixed: config.management_user,
                fixed_https: config.management_https,
                insecure_mapping: UserMapping::prepare(config.insecure_mapping)
                    .map_err(|e| mapping_failure(InsecureMapping, e))?,
                password_mapping: UserMapping::prepare(config.password_mapping)
                    .map_err(|e| mapping_failure(PasswordMapping, e))?,
                passwords,
                jwt,
                oauth2,
                groups,
                active_groups: Mutex::default(),
            }),
            Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
        ))
    }

    pub fn with_access_control(mut self, policy: Arc<dyn SystemAccessControl>) -> Self {
        self.1 = policy;
        self
    }

    /// The role owns this future before any listener or periodic work exists.
    pub async fn initialize(&self, node_version: &str) -> Result<(), String> {
        if let Some(provider) = &self.0.oauth2 {
            provider.initialize(node_version).await?;
        }
        if let Some((jwt, _)) = &self.0.jwt {
            jwt.initialize().await?;
        }
        Ok(())
    }

    pub fn start(&self, threads: usize) -> Result<Arc<RoleAuthentication>, String> {
        self.start_observed(threads, None)
    }

    pub fn start_observed(
        &self,
        threads: usize,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Result<Arc<RoleAuthentication>, String> {
        if self.0.jwt.as_ref().is_some_and(|(jwt, _)| !jwt.ready()) {
            return Err("Initial JWKS fetch has not succeeded".into());
        }
        if self
            .0
            .oauth2
            .as_ref()
            .is_some_and(|p| p.challenge().is_none())
        {
            return Err("OAuth2 provider is not initialized".into());
        }
        let challenges = self.0.challenges(&self.0.methods);
        let has_file = self
            .0
            .passwords
            .iter()
            .any(|item| matches!(item, PreparedPassword::File(_)));
        let pool = has_file
            .then(|| ComputePool::with_observation(threads, observation.clone()))
            .transpose()?;
        let cache_key = hmac::Key::new(hmac::HMAC_SHA256, &rand::random::<[u8; 32]>());
        let mut permits = None;
        // Airlift 451's default synchronous HTTP thread count, shared by the role.
        let mut directory_permits = || {
            permits
                .get_or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(200)))
                .clone()
        };
        let passwords = self
            .0
            .passwords
            .iter()
            .map(|item| match item {
                PreparedPassword::File(file) => PasswordAuthenticator::File(file.clone()),
                PreparedPassword::Ldap(config) => {
                    PasswordAuthenticator::Ldap(Box::new(LdapAuthenticator::new(
                        (**config).clone(),
                        cache_key.clone(),
                        directory_permits(),
                    )))
                }
            })
            .collect();
        let files = Arc::new(FileTasks::with_observation(observation));
        let groups = Arc::new(match &self.0.groups {
            PreparedGroups::None => GroupSource::None,
            PreparedGroups::File(file) => GroupSource::File(file.clone(), files.clone()),
            PreparedGroups::Ldap(config) => GroupSource::Ldap(Box::new(LdapGroupProvider::new(
                (**config).clone(),
                directory_permits(),
            ))),
        });
        *self.0.active_groups.lock().expect("group source") = Arc::downgrade(&groups);
        Ok(Arc::new(RoleAuthentication {
            config: self.0.clone(),
            challenges,
            login: self
                .0
                .oauth2
                .clone()
                .map(crate::oauth2::BrowserLogin::new)
                .map(Arc::new),
            policy: self.1.clone(),
            passwords,
            permits,
            pool,
            files,
            groups,
            cache_key,
        }))
    }
}

impl Prepared {
    fn challenges(&self, methods: &[Method]) -> Challenges {
        Challenges::for_methods(methods, self.oauth2.as_ref().and_then(|p| p.challenge()))
    }
}

#[async_trait::async_trait]
impl UserGroups for PreparedAuthentication {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject> {
        let unavailable = || AccessError::SourceUnavailable("User group source unavailable".into());
        let groups = self
            .0
            .active_groups
            .lock()
            .expect("group source")
            .upgrade()
            .ok_or_else(unavailable)?;
        let view = groups.view().await.map_err(|_| unavailable())?;
        view.subject(user).await.map_err(|error| match error {
            SubjectError::Invalid(reason) => AccessError::Denied(reason.into()),
            SubjectError::CredentialsRejected => AccessError::Denied("Invalid credentials".into()),
            SubjectError::Unavailable => unavailable(),
        })
    }
}

/// Why the ordered password sources stopped without a decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PasswordFailure {
    /// A required directory did not answer. Later sources are not tried.
    Directory,
    /// This role's own files or computation are unavailable.
    Unavailable,
}

enum PasswordAuthenticator {
    File(Arc<Snapshot<PasswordStore>>),
    Ldap(Box<LdapAuthenticator>),
}

// Design: ADR-0357 (docs/adr/ADR-0357-own-directory-logins-and-verification-keys-per-role.md)
// Design: ADR-0334 (docs/adr/ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md)
pub struct RoleAuthentication {
    config: Arc<Prepared>,
    challenges: Challenges,
    login: Option<Arc<crate::oauth2::BrowserLogin>>,
    policy: Arc<dyn SystemAccessControl>,
    files: Arc<FileTasks>,
    groups: Arc<GroupSource>,
    pool: Option<ComputePool>,
    passwords: Vec<PasswordAuthenticator>,
    permits: Option<Arc<tokio::sync::Semaphore>>,
    cache_key: hmac::Key,
}

impl RoleAuthentication {
    pub fn files(&self) -> Arc<FileTasks> {
        self.files.clone()
    }

    pub fn next_refresh(&self) -> Option<tokio::time::Instant> {
        self.config.jwt.as_ref()?.0.next_refresh()
    }

    pub async fn refresh_keys(&self) -> crate::RefreshStatus {
        let (jwt, _) = self.config.jwt.as_ref().expect("scheduled JWT refresh");
        // Failed attempts retain the published set and schedule the next attempt.
        let _ = jwt.refresh().await;
        jwt.refresh_status().expect("completed remote key refresh")
    }

    pub fn oauth2_routes(
        &self,
        access: novarocks_http_access::HttpAccess,
        ui: Option<crate::OAuth2CookieIssuer>,
    ) -> axum::Router {
        self.login.as_ref().map_or_else(axum::Router::new, |login| {
            login.routes(access, self.config.methods.contains(&Method::OAuth2), ui)
        })
    }

    pub fn oauth2_ui_login(
        &self,
        origin: &novarocks_http_access::PublicOrigin,
    ) -> Option<axum::response::Response> {
        self.login.as_ref()?.ui_login(origin)
    }

    pub async fn oauth2_ui_access(&self, token: &str) -> Option<crate::OAuth2UiAccess> {
        Some(self.login.as_ref()?.ui_access(token).await)
    }

    pub fn oauth2_ui_logout(
        &self,
        origin: &novarocks_http_access::PublicOrigin,
        id: Option<&str>,
    ) -> Option<http::HeaderValue> {
        self.login.as_ref()?.ui_logout(origin, id)
    }
    pub fn login_timer(&self) -> Option<impl Future<Output = ()> + Send + 'static + use<>> {
        if !self.config.methods.contains(&Method::OAuth2) {
            return None;
        }
        let login = self.login.clone()?;
        Some(async move { login.run().await })
    }

    pub fn stop(&self) {
        if let Some(login) = &self.login {
            login.stop()
        }
        if let Some(permits) = &self.permits {
            permits.close();
        }
        for item in &self.passwords {
            if let PasswordAuthenticator::Ldap(ldap) = item {
                ldap.stop();
            }
        }
        if let GroupSource::Ldap(provider) = &*self.groups {
            provider.stop();
        }
    }

    pub async fn shutdown(&self) {
        {
            let mut active = self.config.active_groups.lock().expect("group source");
            if active.ptr_eq(&Arc::downgrade(&self.groups)) {
                *active = Weak::new();
            }
        }
        self.stop();
        for item in &self.passwords {
            if let PasswordAuthenticator::Ldap(ldap) = item {
                ldap.shutdown().await;
            }
        }
        if let GroupSource::Ldap(provider) = &*self.groups {
            provider.shutdown().await;
        }
        if let Some(pool) = &self.pool {
            pool.shutdown().await
        }
        self.files.shutdown().await
    }

    /// The effective decision for asserted usernames on plaintext requests.
    pub fn allows_insecure_http(&self) -> bool {
        self.config.allow_http
    }

    pub fn map_insecure_user(&self, user: &str) -> Option<String> {
        self.config.insecure_mapping.apply(user)
    }

    /// Verify only the bearer credential selected by the secure web UI.
    /// Groups and permissions are resolved by the operation using this viewer.
    pub async fn jwt_viewer(&self, headers: &HeaderMap) -> Result<Option<WebUiViewer>, Error> {
        let Ok(auth) = header(headers, "authorization", ()) else {
            return Ok(None);
        };
        let Some(token) = credential(auth, "Bearer") else {
            return Ok(None);
        };
        Ok(self
            .jwt_identity(token)
            .await?
            .map(|(principal, user)| WebUiViewer { principal, user }))
    }

    async fn jwt_identity(&self, token: &str) -> Result<Option<(String, String)>, Error> {
        let (jwt, mapping) = self.config.jwt.as_ref().ok_or(Error::Unavailable)?;
        let Some(principal) = jwt.authenticate(token, &self.files).await? else {
            return Ok(None);
        };
        Ok(mapping.apply(&principal).map(|user| (principal, user)))
    }

    /// Try the password sources in order and return the mapped user of the
    /// first acceptance. Each entry point translates a failure on its own.
    pub async fn password_user(
        &self,
        user: &str,
        password: &SecretValue,
    ) -> Result<Option<String>, PasswordFailure> {
        let unavailable = |_| PasswordFailure::Unavailable;
        for item in &self.passwords {
            let accepted = match item {
                PasswordAuthenticator::File(file) => {
                    let pool = self.pool.as_ref().ok_or(PasswordFailure::Unavailable)?;
                    let store = file.current(&self.files).await.map_err(unavailable)?;
                    store
                        .verify(user, password, &self.cache_key, pool)
                        .await
                        .map_err(unavailable)?
                }
                PasswordAuthenticator::Ldap(ldap) => {
                    match ldap.authenticate(user, password).await {
                        DirectoryResult::Accept => true,
                        DirectoryResult::Reject => false,
                        DirectoryResult::DirectoryFailure => {
                            return Err(PasswordFailure::Directory);
                        }
                        DirectoryResult::LocalUnavailable => {
                            return Err(PasswordFailure::Unavailable);
                        }
                    }
                }
            };
            if accepted && let Some(mapped) = self.config.password_mapping.apply(user) {
                return Ok(Some(mapped));
            }
        }
        Ok(None)
    }

    async fn authorize(
        &self,
        headers: &HeaderMap,
        secure: bool,
        purpose: IdentityUse,
        method: Method,
        principal: &str,
        mapped_user: String,
    ) -> Result<RequestIdentity, Error> {
        let denied = if secure {
            Error::Unauthorized(self.challenges.clone())
        } else {
            Error::Unauthorized(Challenges::basic())
        };
        let mut original = header(headers, "x-trino-original-user", denied.clone())?;
        let mut requested = header(headers, "x-trino-user", denied.clone())?;
        if method == Method::Password {
            let echo = if original.is_some() {
                &mut original
            } else {
                &mut requested
            };
            if *echo == Some(principal) {
                *echo = Some(&mapped_user)
            }
        }
        let user = requested
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or(&mapped_user);
        let original = original
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or(user);
        // Like Trino, resolve the effective and original users before any check.
        // No rule reads the groups of the mapped user, so they are not requested.
        let groups = self.groups.view().await?;
        let effective = groups.subject(user).await?;
        let actor = if original == user {
            effective.clone()
        } else {
            groups.subject(original).await?
        };
        let mapped = if mapped_user == original {
            actor.clone()
        } else if mapped_user == user {
            effective.clone()
        } else {
            AccessSubject::new(mapped_user.as_str(), Vec::new())
                .map_err(|_| Error::PermissionDenied)?
        };
        let check = async |actor: &AccessSubject, action: SystemAction| {
            self.policy
                .check_system(actor, &action)
                .await
                .map_err(|e| match e {
                    AccessError::Denied(_) => Error::PermissionDenied,
                    AccessError::SourceUnavailable(_) | AccessError::NotSupported(_) => {
                        Error::Unavailable
                    }
                })
        };
        let set = |name: &str| SystemAction::SetUser {
            principal: principal.into(),
            user: name.into(),
        };
        check(&mapped, set(original)).await?;
        if original != mapped_user {
            check(&mapped, SystemAction::Impersonate(original.into())).await?;
        }
        if original != user {
            check(&actor, set(user)).await?;
            check(&actor, SystemAction::Impersonate(user.into())).await?;
        }
        match purpose {
            IdentityUse::Statement => {}
            IdentityUse::ManagementRead => {
                check(&effective, SystemAction::ReadSystemInformation).await?
            }
            IdentityUse::ManagementWrite => {
                check(&effective, SystemAction::WriteSystemInformation).await?
            }
        }
        let groups = effective.groups().to_vec();
        Ok(RequestIdentity {
            principal: principal.into(),
            original_user: original.into(),
            original_groups: actor.groups().into(),
            user: user.into(),
            mapped_user,
            groups,
            method,
            secure,
        })
    }
}

#[async_trait::async_trait]
impl Authenticator for RoleAuthentication {
    fn access_control(&self) -> Arc<dyn SystemAccessControl> {
        Arc::clone(&self.policy)
    }

    async fn authenticate(
        &self,
        headers: &HeaderMap,
        origin: &novarocks_http_access::PublicOrigin,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, Error> {
        // Delay rotation until every configured method has declined this request.
        let mut renewal = None;
        let result = self
            .authenticate_methods(headers, origin.secure, purpose, &mut renewal)
            .await;
        if let Err(Error::Unauthorized(mut challenges)) = result {
            if self.config.methods.contains(&Method::OAuth2)
                && let Some(login) = &self.login
            {
                let hint = self
                    .config
                    .oauth2
                    .as_ref()
                    .and_then(|p| p.challenge())
                    .ok_or(Error::Unavailable)?;
                let poll = match renewal {
                    Some(request) => login.renew_challenge(origin, request).await?,
                    None => None,
                };
                challenges.resolve_oauth2(hint, || poll.or_else(|| login.challenge(origin)))?;
            }
            return Err(Error::Unauthorized(challenges));
        }
        result
    }
}

impl RoleAuthentication {
    async fn authenticate_methods(
        &self,
        headers: &HeaderMap,
        secure: bool,
        purpose: IdentityUse,
        renewal: &mut Option<crate::oauth2::Renewal>,
    ) -> Result<RequestIdentity, Error> {
        let config = &self.config;
        if purpose != IdentityUse::Statement
            && (!secure || config.fixed_https)
            && let Some(user) = &config.fixed
        {
            return self
                .authorize(
                    headers,
                    secure,
                    purpose,
                    Method::FixedManagement,
                    user,
                    user.clone(),
                )
                .await;
        }
        let methods = if secure {
            config.methods.as_slice()
        } else if config.allow_http {
            &[Method::Insecure]
        } else {
            return Err(Error::Disabled);
        };
        let denied = Error::Unauthorized(if secure {
            self.challenges.clone()
        } else {
            Challenges::basic()
        });
        let auth = header(headers, "authorization", denied.clone())?;
        let basic = credential(auth, "Basic")
            .map(|data| basic(data, denied.clone()))
            .transpose()?;
        for (index, &method) in methods.iter().enumerate() {
            let (principal, mapped) = match method {
                Method::Insecure => {
                    let principal = match &basic {
                        Some((user, None)) => user.as_str(),
                        Some((_, Some(_))) => continue,
                        None => match header(headers, "x-trino-original-user", denied.clone())?
                            .or(header(headers, "x-trino-user", denied.clone())?)
                        {
                            Some(user) => user,
                            None => continue,
                        },
                    };
                    (principal, config.insecure_mapping.apply(principal))
                }
                Method::Password => {
                    let Some((user, Some(password))) = &basic else {
                        continue;
                    };
                    let mapped = self
                        .password_user(user, password)
                        .await
                        .map_err(|failure| match failure {
                            PasswordFailure::Directory => {
                                Error::Unauthorized(config.challenges(&methods[..=index]))
                            }
                            PasswordFailure::Unavailable => Error::Unavailable,
                        })?;
                    (user.as_str(), mapped)
                }
                Method::OAuth2 => {
                    let Some(token) = credential(auth, "Bearer") else {
                        continue;
                    };
                    let provider = config.oauth2.as_ref().ok_or(Error::Unavailable)?;
                    use crate::oauth2::Inspection;
                    let (principal, mapped) =
                        match provider.inspect(token, std::time::SystemTime::now()).await {
                            Inspection::Identity(principal, mapped) => (principal, mapped),
                            Inspection::Renew(request) => {
                                *renewal = Some(request);
                                continue;
                            }
                            Inspection::Login => continue,
                        };
                    return self
                        .authorize(headers, secure, purpose, method, &principal, mapped)
                        .await;
                }
                Method::Jwt => {
                    let Some(token) = credential(auth, "Bearer") else {
                        continue;
                    };
                    let Some((principal, mapped)) = self.jwt_identity(token).await? else {
                        continue;
                    };
                    return self
                        .authorize(headers, secure, purpose, method, &principal, mapped)
                        .await;
                }
                Method::FixedManagement => return Err(Error::Unavailable),
            };
            if let Some(mapped) = mapped {
                return self
                    .authorize(headers, secure, purpose, method, principal, mapped)
                    .await;
            }
        }
        Err(denied)
    }
}

fn credential<'a>(auth: Option<&'a str>, scheme: &str) -> Option<&'a str> {
    let (name, value) = auth?.split_once(' ')?;
    name.eq_ignore_ascii_case(scheme).then(|| value.trim())
}

fn header<'a, E>(headers: &'a HeaderMap, key: &str, denied: E) -> Result<Option<&'a str>, E> {
    let mut values = headers.get_all(key).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(denied);
    }
    Ok(value
        .map(|v| v.to_str().map_err(|_| denied))
        .transpose()?
        .filter(|s| !s.is_empty()))
}

fn basic(data: &str, denied: Error) -> Result<(String, Option<SecretValue>), Error> {
    const BASIC: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        base64::engine::general_purpose::PAD
            .with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let decoded = BASIC.decode(data.trim()).map_err(|_| denied.clone())?;
    let mut parts = decoded.splitn(2, |b| *b == b':');
    let user = parts.next().filter(|u| !u.is_empty()).ok_or(denied)?;
    let password = parts
        .next()
        .filter(|v| !v.is_empty())
        .map(|v| SecretValue::new(v.iter().copied().map(char::from).collect::<String>()));
    Ok((user.iter().copied().map(char::from).collect(), password))
}

#[cfg(test)]
mod tests;
