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

//! LDAP logins and group lookups. Keys, defaults and refusals follow Trino 484,
//! which gives both plugins one connection configuration.

use super::{Diagnostic, DiagnosticKind, RoleDirectory, RoleValue, Source, group_case};
use novarocks_http_security::{
    config::{GroupLookup, LdapBind, LdapConfig, LdapConnection, LdapGroups, LdapSearch},
    outbound::{DirectoryTlsError, Store, directory_tls},
};
use novarocks_secret::SecretValue;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

pub(super) const CONNECTION_KEYS: &[&str] = &[
    "ldap.url",
    "ldap.allow-insecure",
    "ldap.ignore-referrals",
    "ldap.timeout.connect",
    "ldap.timeout.read",
    "ldap.ssl.keystore.path",
    "ldap.ssl.keystore.password",
    "ldap.ssl.truststore.path",
    "ldap.ssl.truststore.password",
];
pub(super) const LOGIN_KEYS: &[&str] = &[
    "password-authenticator.name",
    "ldap.user-bind-pattern",
    "ldap.user-base-dn",
    "ldap.group-auth-pattern",
    "ldap.bind-dn",
    "ldap.bind-password",
    "ldap.cache-ttl",
];
pub(super) const GROUP_KEYS: &[&str] = &[
    "group-provider.name",
    "group-provider.group-case",
    "ldap.admin-user",
    "ldap.admin-password",
    "ldap.user-base-dn",
    "ldap.user-search-filter",
    "ldap.group-name-attribute",
    "ldap.use-group-filter",
    MEMBER_OF_KEY,
    SEARCH_KEYS[0],
    SEARCH_KEYS[1],
    SEARCH_KEYS[2],
];
/// Valid only without `ldap.use-group-filter`.
const MEMBER_OF_KEY: &str = "ldap.user-member-of-attribute";
/// Valid only with `ldap.use-group-filter`.
const SEARCH_KEYS: &[&str; 3] = &[
    "ldap.group-base-dn",
    "ldap.group-search-filter",
    "ldap.group-search-member-attribute",
];

/// Resolved values of one plugin file.
pub(super) struct Settings<'a> {
    pub directory: &'a RoleDirectory,
    pub values: &'a BTreeMap<String, RoleValue>,
    pub origin: &'a Source,
}

impl Settings<'_> {
    fn error(&self, key: &str, reason: &'static str) -> Diagnostic {
        if let Some(value) = self.values.get(key) {
            return self
                .directory
                .error(&value.source, DiagnosticKind::InvalidValue, Some(reason));
        }
        let source = Source {
            key: Some(key.to_owned()),
            ..self.origin.clone()
        };
        self.directory
            .error(&source, DiagnosticKind::MissingValue, Some(reason))
    }

    fn text(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(RoleValue::as_str)
    }

    fn text_or(&self, key: &str, default: &str) -> String {
        self.text(key).unwrap_or(default).to_owned()
    }

    fn secret(&self, key: &str) -> Option<SecretValue> {
        self.text(key).map(SecretValue::new)
    }

    /// The key must be present. Like Trino, an empty value is a value.
    fn present(&self, key: &str) -> Result<&str, Diagnostic> {
        self.text(key)
            .ok_or_else(|| self.error(key, "Required LDAP setting"))
    }

    fn required(&self, key: &str) -> Result<&str, Diagnostic> {
        self.text(key)
            .filter(|text| !text.is_empty())
            .ok_or_else(|| self.error(key, "Required nonempty LDAP setting"))
    }

    fn boolean(&self, key: &str) -> Result<bool, Diagnostic> {
        self.text(key).map_or(Ok(false), |raw| {
            novarocks_config_value::parse_boolean(raw)
                .map_err(|_| self.error(key, "Expected true or false"))
        })
    }

    fn duration(&self, key: &str, seconds: u64) -> Result<Duration, Diagnostic> {
        self.text(key)
            .map_or(Ok(Duration::from_secs(seconds)), |raw| {
                super::super::http::refresh_interval(raw, 0)
                    .ok_or_else(|| self.error(key, "Expected a nonnegative duration"))
            })
    }

    /// `searches` tells whether the plugin can receive referrals.
    fn connection(&self, searches: bool) -> Result<LdapConnection, Diagnostic> {
        const URL: &str = "ldap.url";
        const KEYSTORE: &str = "ldap.ssl.keystore.path";
        const TRUSTSTORE: &str = "ldap.ssl.truststore.path";
        let allow_insecure = self.boolean("ldap.allow-insecure")?;
        // Only the start is checked, as in Trino. A malformed address is a
        // directory failure when it is used.
        let url = self.required(URL)?;
        if url.starts_with("ldap://") {
            if !allow_insecure {
                return Err(self.error(URL, "Plaintext LDAP requires ldap.allow-insecure=true"));
            }
        } else if !url.starts_with("ldaps://") {
            return Err(self.error(URL, "Expected ldap:// or ldaps:// directory addresses"));
        }
        let ignore_referrals = self.boolean("ldap.ignore-referrals")?;
        let path = |key| self.text(key).map(|path| self.directory.loader_path(path));
        let (keystore, truststore) = (path(KEYSTORE), path(TRUSTSTORE));
        let keystore_password = self.secret("ldap.ssl.keystore.password");
        let truststore_password = self.secret("ldap.ssl.truststore.password");
        let force_tls = keystore.is_some() || truststore.is_some();
        let secure = |address: &str| address.to_ascii_lowercase().starts_with("ldaps://");
        let tls = || {
            directory_tls(
                truststore.as_deref().map(|path| Store {
                    path,
                    password: truststore_password.as_ref(),
                }),
                keystore.as_deref().map(|path| Store {
                    path,
                    password: keystore_password.as_ref(),
                }),
            )
        };
        let tls = if force_tls || url.split(' ').any(secure) {
            Some(tls().map_err(|error| match error {
                DirectoryTlsError::TrustStore(reason) => self.error(TRUSTSTORE, reason),
                DirectoryTlsError::KeyStore(reason) => self.error(KEYSTORE, reason),
                DirectoryTlsError::System(reason) => self.error(URL, reason),
            })?)
        } else if searches && !ignore_referrals {
            // Only a referral could need the system roots. Without them it fails
            // like any other unreachable directory.
            tls().ok()
        } else {
            None
        };
        Ok(LdapConnection {
            url: url.to_owned(),
            force_tls,
            tls: tls.map(Arc::new),
            ignore_referrals,
            connect_timeout: self.duration("ldap.timeout.connect", 60)?,
            read_timeout: self.duration("ldap.timeout.read", 60)?,
        })
    }

    pub(super) fn login(&self) -> Result<LdapConfig, Diagnostic> {
        let error = |key, reason| self.error(key, reason);
        let text = |key| self.text(key);
        let required = |key| self.required(key);
        let (directory, values) = (self.directory, self.values);
        let search = || -> Result<LdapSearch, Diagnostic> {
            let base = required("ldap.user-base-dn")?.to_owned();
            let filter = required("ldap.group-auth-pattern")?;
            if !filter.contains("${USER}") {
                return Err(error(
                    "ldap.group-auth-pattern",
                    "Search filter must contain ${USER}",
                ));
            }
            Ok(LdapSearch {
                base,
                filter: filter.to_owned(),
            })
        };
        let bind = match (text("ldap.bind-dn"), text("ldap.bind-password")) {
            (Some(_), Some(_)) => LdapBind::Service {
                dn: required("ldap.bind-dn")?.to_owned(),
                password: SecretValue::new(required("ldap.bind-password")?),
                search: search()?,
            },
            (None, None) => {
                let key = "ldap.user-bind-pattern";
                let patterns: Vec<_> = required(key)?
                    .split(':')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect();
                if patterns.is_empty() {
                    return Err(error(
                        key,
                        "Expected a direct bind template containing ${USER}",
                    ));
                }
                if let Some(index) = patterns.iter().position(|s| !s.contains("${USER}")) {
                    return Err(directory.error(
                        &values[key].source,
                        DiagnosticKind::InvalidTemplateCandidate(index + 1),
                        Some("Bind template must contain ${USER}"),
                    ));
                }
                let group = text("ldap.group-auth-pattern")
                    .map(|_| search())
                    .transpose()?;
                LdapBind::Direct { patterns, group }
            }
            (Some(_), None) => {
                return Err(error(
                    "ldap.bind-dn",
                    "Set ldap.bind-password together with ldap.bind-dn",
                ));
            }
            (None, Some(_)) => {
                return Err(error(
                    "ldap.bind-password",
                    "Set ldap.bind-dn together with ldap.bind-password",
                ));
            }
        };

        Ok(LdapConfig {
            connection: self.connection(!matches!(bind, LdapBind::Direct { group: None, .. }))?,
            bind,
            cache_ttl: self.duration("ldap.cache-ttl", 3600)?,
        })
    }

    pub(super) fn groups(&self) -> Result<LdapGroups, Diagnostic> {
        let search = self.boolean("ldap.use-group-filter")?;
        let (unused, reason): (&[&str], _) = if search {
            (
                &[MEMBER_OF_KEY],
                "This setting requires ldap.use-group-filter=false",
            )
        } else {
            (
                SEARCH_KEYS,
                "This setting requires ldap.use-group-filter=true",
            )
        };
        if let Some(value) = unused.iter().find_map(|key| self.values.get(*key)) {
            return Err(self.directory.error(
                &value.source,
                DiagnosticKind::WrongBinding,
                Some(reason),
            ));
        }
        let lookup = if search {
            GroupLookup::Search {
                base: self.present("ldap.group-base-dn")?.to_owned(),
                filter: self.text("ldap.group-search-filter").map(str::to_owned),
                member_attribute: self.text_or("ldap.group-search-member-attribute", "member"),
            }
        } else {
            let attribute = self.text_or(MEMBER_OF_KEY, "memberOf");
            if attribute.is_empty() {
                return Err(self.error(MEMBER_OF_KEY, "Expected a nonempty attribute name"));
            }
            GroupLookup::MemberOf { attribute }
        };
        Ok(LdapGroups {
            admin_user: self.present("ldap.admin-user")?.to_owned(),
            admin_password: SecretValue::new(self.present("ldap.admin-password")?),
            user_base: self.present("ldap.user-base-dn")?.to_owned(),
            user_filter: self.text_or("ldap.user-search-filter", "(uid={0})"),
            name_attribute: self.text_or("ldap.group-name-attribute", "cn"),
            lookup,
            case: group_case(self.directory, self.values)?,
            connection: self.connection(true)?,
        })
    }
}
