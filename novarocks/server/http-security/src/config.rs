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

use novarocks_http_access::Method;
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Default)]
pub enum Mapping {
    #[default]
    Identity,
    Pattern(String),
    File(PathBuf),
}

#[derive(Clone)]
pub struct PasswordFile {
    pub path: PathBuf,
    pub refresh: Duration,
    pub cache_size: usize,
}

#[derive(Clone, Copy)]
pub enum GroupCase {
    Keep,
    Lower,
    Upper,
}

impl GroupCase {
    pub(crate) fn apply(self, name: &str) -> String {
        match self {
            Self::Keep => name.to_owned(),
            Self::Lower => name.to_lowercase(),
            Self::Upper => name.to_uppercase(),
        }
    }
}

#[derive(Clone)]
pub struct GroupFile {
    pub path: PathBuf,
    pub refresh: Duration,
    pub case: GroupCase,
}

/// The one source of group names in a role.
#[derive(Clone)]
pub enum GroupConfig {
    File(GroupFile),
    Ldap(Box<LdapGroups>),
}

impl From<GroupFile> for GroupConfig {
    fn from(file: GroupFile) -> Self {
        Self::File(file)
    }
}

/// Filters are JNDI templates and are checked when they are used.
#[derive(Clone)]
pub struct LdapGroups {
    pub connection: LdapConnection,
    pub admin_user: String,
    pub admin_password: novarocks_secret::SecretValue,
    pub user_base: String,
    /// `{0}` is the user name.
    pub user_filter: String,
    pub name_attribute: String,
    pub lookup: GroupLookup,
    pub case: GroupCase,
}

#[derive(Clone)]
pub enum GroupLookup {
    /// Read group names from an attribute of the user's entry.
    MemberOf { attribute: String },
    /// Search for the group entries that name the user's entry as a member.
    Search {
        base: String,
        filter: Option<String>,
        member_attribute: String,
    },
}

#[derive(Clone)]
pub struct AuthenticationConfig {
    pub https_methods: Vec<Method>,
    pub allow_insecure_http: bool,
    pub management_user: Option<String>,
    pub management_https: bool,
    pub insecure_mapping: Mapping,
    pub password_mapping: Mapping,
    pub passwords: Vec<PasswordConfig>,
    pub jwt: Option<JwtConfig>,
    pub oauth2: Option<OAuth2Settings>,
    pub groups: Option<GroupConfig>,
}

#[derive(Clone)]
pub enum PasswordConfig {
    File(PasswordFile),
    Ldap(Box<LdapConfig>),
}

impl From<PasswordFile> for PasswordConfig {
    fn from(file: PasswordFile) -> Self {
        Self::File(file)
    }
}

#[derive(Clone)]
pub struct LdapConfig {
    pub connection: LdapConnection,
    pub bind: LdapBind,
    pub cache_ttl: Duration,
}

/// How a role reaches its directory. Logins and group lookups follow the same rules.
#[derive(Clone)]
pub struct LdapConnection {
    /// Space-separated servers. Only the start is checked before the first use.
    pub url: String,
    /// Configured certificates apply to every connection, whatever its scheme.
    pub force_tls: bool,
    pub tls: Option<std::sync::Arc<rustls::ClientConfig>>,
    pub ignore_referrals: bool,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
}

#[derive(Clone)]
pub struct LdapSearch {
    pub base: String,
    pub filter: String,
}

#[derive(Clone)]
pub enum LdapBind {
    Direct {
        patterns: Vec<String>,
        group: Option<LdapSearch>,
    },
    Service {
        dn: String,
        password: novarocks_secret::SecretValue,
        search: LdapSearch,
    },
}

#[derive(Clone)]
pub struct JwtConfig {
    pub key: JwtKeySource,
    pub required_issuer: Option<String>,
    pub required_audience: Option<String>,
    pub principal_field: String,
    pub mapping: Mapping,
}

#[derive(Clone)]
pub enum JwtKeySource {
    Static(PathBuf),
    Template(PathBuf),
    Remote(url::Url),
}

/// A role-local, statically checked provider. Network discovery starts with the listener.
#[derive(Clone)]
pub struct OAuth2Settings {
    pub refresh: Option<RefreshTokens>,
    pub state_key: Option<novarocks_secret::SecretValue>,
    pub challenge_timeout: Duration,
    pub domain_hint: Option<String>,
    pub issuer: String,
    pub client_id: String,
    pub client_secret: novarocks_secret::SecretValue,
    pub discovery: Option<Discovery>,
    pub auth_url: Option<url::Url>,
    pub token_url: Option<url::Url>,
    pub jwks_url: Option<url::Url>,
    pub userinfo_url: Option<url::Url>,
    pub end_session_url: Option<url::Url>,
    pub access_token_issuer: Option<String>,
    pub scopes: Vec<String>,
    pub principal_field: String,
    pub additional_audiences: Vec<String>,
    pub jwt_type: Option<String>,
    pub max_clock_skew: Duration,
    pub mapping: Mapping,
}

#[derive(Clone)]
pub struct Discovery {
    pub timeout: Duration,
    pub use_userinfo: bool,
}

#[derive(Clone)]
pub struct RefreshTokens {
    pub key: Option<RefreshKey>,
    pub timeout: Duration,
    pub issuer: String,
    pub audience: String,
}

/// Validated during role preparation. An absent key is generated at FE startup.
#[derive(Clone)]
pub struct RefreshKey(pub(crate) Vec<u8>);

impl RefreshKey {
    pub fn parse(value: &str) -> Option<Self> {
        use base64::{
            Engine,
            engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
        };
        let bytes = STANDARD
            .decode(value)
            .or_else(|_| STANDARD_NO_PAD.decode(value))
            .ok()?;
        matches!(bytes.len(), 16 | 24 | 32).then_some(Self(bytes))
    }
}
