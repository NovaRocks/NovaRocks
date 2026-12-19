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
    compute::ComputePool,
    config::AuthenticationConfig,
    files::FileTasks,
    mapping::UserMapping,
    snapshot::Snapshot,
    store::{Groups, PasswordStore, load_groups},
};
use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose},
};
use http::HeaderMap;
use novarocks_http_access::{
    AuthenticationError as Error, Authenticator, IdentityUse, Method, RequestIdentity,
};
use novarocks_secret::SecretValue;
use ring::hmac;
use std::{fmt, sync::Arc};

#[derive(Clone)]
pub struct PreparedAuthentication(Arc<Prepared>);

struct Prepared {
    methods: Vec<Method>,
    allow_http: bool,
    fixed: Option<String>,
    fixed_https: bool,
    insecure_mapping: UserMapping,
    password_mapping: UserMapping,
    passwords: Vec<PreparedPassword>,
    groups: Option<Snapshot<Groups>>,
}

enum PreparedPassword {
    File(Snapshot<PasswordStore>),
    Ldap(Box<crate::config::LdapConfig>),
}

impl fmt::Debug for PreparedAuthentication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedAuthentication")
            .field("methods", &self.0.methods)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticationSource {
    Methods,
    Password(usize),
    Groups,
    InsecureMapping,
    PasswordMapping,
    JwtKey,
    JwtMapping,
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
        let password = config.https_methods.contains(&Method::Password);
        if password && config.passwords.is_empty() {
            return Err((Methods, "PASSWORD requires a password authenticator".into()));
        }
        let passwords = if password {
            config
                .passwords
                .into_iter()
                .enumerate()
                .map(|(i, file)| match file {
                    crate::config::PasswordConfig::File(file) => {
                        Snapshot::prepare(file.refresh, move || PasswordStore::load(&file))
                            .map(PreparedPassword::File)
                            .map_err(|e| (Password(i), e))
                    }
                    crate::config::PasswordConfig::Ldap(ldap) => Ok(PreparedPassword::Ldap(ldap)),
                })
                .collect::<Result<_, _>>()?
        } else {
            vec![]
        };
        let groups = config
            .groups
            .map(|file| {
                Snapshot::prepare(file.refresh, move || load_groups(&file)).map_err(|e| (Groups, e))
            })
            .transpose()?;
        Ok(Self(Arc::new(Prepared {
            methods: config.https_methods,
            allow_http: config.allow_insecure_http,
            fixed: config.management_user,
            fixed_https: config.management_https,
            insecure_mapping: UserMapping::prepare(config.insecure_mapping)
                .map_err(|e| (InsecureMapping, e))?,
            password_mapping: UserMapping::prepare(config.password_mapping)
                .map_err(|e| (PasswordMapping, e))?,
            passwords,
            groups,
        })))
    }

    pub fn start(&self, threads: usize) -> Result<Arc<RoleAuthentication>, String> {
        self.start_observed(threads, None)
    }

    pub fn start_observed(
        &self,
        threads: usize,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Result<Arc<RoleAuthentication>, String> {
        if self.0.methods.contains(&Method::Jwt)
            || self
                .0
                .passwords
                .iter()
                .any(|item| matches!(item, PreparedPassword::Ldap(_)))
        {
            return Err("External authentication is not installed".into());
        }
        let pool = (!self.0.passwords.is_empty())
            .then(|| ComputePool::with_observation(threads, observation.clone()))
            .transpose()?;
        Ok(Arc::new(RoleAuthentication {
            config: self.0.clone(),
            pool,
            files: Arc::new(FileTasks::with_observation(observation)),
            cache_key: hmac::Key::new(hmac::HMAC_SHA256, &rand::random::<[u8; 32]>()),
        }))
    }
}

// Design: ADR-0334 (docs/adr/ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md)
pub struct RoleAuthentication {
    config: Arc<Prepared>,
    files: Arc<FileTasks>,
    pool: Option<ComputePool>,
    cache_key: hmac::Key,
}

impl RoleAuthentication {
    pub fn files(&self) -> Arc<FileTasks> {
        self.files.clone()
    }

    pub async fn shutdown(&self) {
        if let Some(pool) = &self.pool {
            pool.shutdown().await
        }
        self.files.shutdown().await
    }

    async fn password_matches(&self, user: &str, password: &SecretValue) -> Result<bool, Error> {
        let pool = self.pool.as_ref().ok_or(Error::Unavailable)?;
        for file in &self.config.passwords {
            let PreparedPassword::File(file) = file else {
                return Err(Error::Unavailable);
            };
            let store = file.current(&self.files).await?;
            if store.verify(user, password, &self.cache_key, pool).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn authorize(
        &self,
        headers: &HeaderMap,
        secure: bool,
        method: Method,
        principal: &str,
        mapped_user: String,
    ) -> Result<RequestIdentity, Error> {
        let mut original = header(headers, "x-trino-original-user")?;
        let mut requested = header(headers, "x-trino-user")?;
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
        let user = requested.unwrap_or(&mapped_user);
        let original = original.unwrap_or(user);
        if original != mapped_user || user != original {
            return Err(Error::PermissionDenied);
        }
        let groups = match &self.config.groups {
            None => vec![],
            Some(file) => file
                .current(&self.files)
                .await?
                .get(user)
                .into_iter()
                .flatten()
                .cloned()
                .collect(),
        };
        Ok(RequestIdentity {
            principal: principal.into(),
            original_user: original.into(),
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
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        secure: bool,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, Error> {
        let config = &self.config;
        if purpose == IdentityUse::ManagementRead
            && (!secure || config.fixed_https)
            && let Some(user) = &config.fixed
        {
            return self
                .authorize(headers, secure, Method::FixedManagement, user, user.clone())
                .await;
        }
        let methods = if secure {
            config.methods.as_slice()
        } else if config.allow_http {
            &[Method::Insecure]
        } else {
            return Err(Error::Disabled);
        };
        let basic = basic(headers)?;
        for &method in methods {
            let (principal, mapped) = match method {
                Method::Insecure => {
                    let principal = match &basic {
                        Some((user, None)) => user.as_str(),
                        Some((_, Some(_))) => continue,
                        None => match header(headers, "x-trino-original-user")?
                            .or(header(headers, "x-trino-user")?)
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
                    if !self.password_matches(user, password).await? {
                        continue;
                    }
                    (user.as_str(), config.password_mapping.apply(user))
                }
                Method::Jwt | Method::FixedManagement => return Err(Error::Unavailable),
            };
            if let Some(mapped) = mapped {
                return self
                    .authorize(headers, secure, method, principal, mapped)
                    .await;
            }
        }
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::Basic,
        ))
    }
}

fn header<'a>(headers: &'a HeaderMap, key: &str) -> Result<Option<&'a str>, Error> {
    let mut values = headers.get_all(key).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(Error::Unauthorized(
            novarocks_http_access::Challenges::Basic,
        ));
    }
    Ok(value
        .map(|v| {
            v.to_str()
                .map_err(|_| Error::Unauthorized(novarocks_http_access::Challenges::Basic))
        })
        .transpose()?
        .filter(|s| !s.is_empty()))
}

fn basic(headers: &HeaderMap) -> Result<Option<(String, Option<SecretValue>)>, Error> {
    let Some((scheme, data)) =
        header(headers, "authorization")?.and_then(|value| value.split_once(' '))
    else {
        return Ok(None);
    };
    if !scheme.eq_ignore_ascii_case("basic") {
        return Ok(None);
    }
    const BASIC: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        base64::engine::general_purpose::PAD
            .with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let decoded = BASIC
        .decode(data.trim())
        .map_err(|_| Error::Unauthorized(novarocks_http_access::Challenges::Basic))?;
    let mut parts = decoded.splitn(2, |b| *b == b':');
    let user = parts
        .next()
        .filter(|u| !u.is_empty())
        .ok_or(Error::Unauthorized(
            novarocks_http_access::Challenges::Basic,
        ))?;
    let password = parts
        .next()
        .filter(|v| !v.is_empty())
        .map(|v| SecretValue::new(v.iter().copied().map(char::from).collect::<String>()));
    Ok(Some((
        user.iter().copied().map(char::from).collect(),
        password,
    )))
}
