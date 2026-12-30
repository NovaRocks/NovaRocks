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

use crate::deployment_config::public_declaration;

use super::{DefaultSource, RoleValue, declared};
use novarocks_access_control_rules::{FileConfig, SystemPolicy};
use novarocks_http_security::config::{
    GroupCase, GroupConfig, GroupFile, LdapBind, LdapConfig, LdapConnection, LdapSearch,
    PasswordConfig, PasswordFile,
};
use novarocks_query_admission::ConfigurationManager;
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use std::io::{self, Read};
use std::path::Path;

use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_list;
use novarocks_connector_types::CatalogManagementMode;

use super::cache_managers::{self, PreparedCacheManagers};
use super::declarations::{PathSelection, PluginActivation, PluginFile, PluginSelector, TrinoRole};
use super::properties;
use super::references::References;
use super::report::{
    Diagnostic, DiagnosticKind, EffectiveReport, FilePurpose, Impact, PluginReport, PluginState,
    RuntimeState, Source,
};
use super::resource_groups;
use super::role_directory::RoleDirectory;

fn path_source(path: &Path) -> Source {
    Source {
        purpose: FilePurpose::Plugin,
        path: path.to_owned(),
        key: None,
        line: None,
    }
}

fn record(report: &mut EffectiveReport, rule: &PluginFile, source: Source, state: PluginState) {
    report.plugins.push(PluginReport {
        id: rule.id.clone(),
        source,
        state,
        impact: rule.impact,
        owner: rule.owner.clone(),
        loader: rule.source.clone(),
    });
}

#[derive(Default)]
struct RolePluginLoader {
    resource_groups: Option<Arc<dyn ConfigurationManager>>,
    cache_managers: cache_managers::Loader,
}

pub(crate) struct PreparedRolePlugins {
    pub(crate) resource_groups: Option<Arc<dyn ConfigurationManager>>,
    pub(crate) cache_managers: PreparedCacheManagers,
}

/// Prepare the selected role's plugins before any catalogs are opened.
pub(crate) fn prepare_role_plugins(
    directory: &mut RoleDirectory,
) -> Result<PreparedRolePlugins, Diagnostic> {
    let registry = directory.registry();
    let mut loader = RolePluginLoader::default();
    let role = match directory.role() {
        ClusterRole::Coordinator => TrinoRole::Coordinator,
        ClusterRole::Worker => TrinoRole::Worker,
    };
    let dynamic = directory.catalog_mode() == CatalogManagementMode::DevMemory;
    for rule in &registry.upstream.plugin_files {
        // Authentication and access control files are selected during listener preparation.
        if matches!(
            rule.id.as_str(),
            "password-authenticator" | "group-provider" | "access-control"
        ) {
            continue;
        }
        let default = rule
            .default_path
            .as_deref()
            .map(|path| directory.loader_path(path));
        let selected = rule.roles.contains(&role)
            && match rule.selector {
                None => true,
                Some(PluginSelector::DynamicCatalog) => dynamic,
                // An admitted S4 role cannot enable these capabilities.
                Some(
                    PluginSelector::PasswordRequired
                    | PluginSelector::HeaderRequired
                    | PluginSelector::CertificateRequired
                    | PluginSelector::SpoolingEnabled,
                ) => false,
            };
        if !selected {
            if let Some(path) = default {
                record(
                    directory.report_mut(),
                    rule,
                    path_source(&path),
                    PluginState::NotApplicable,
                );
            }
            continue;
        }

        if matches!(rule.selector, Some(PluginSelector::DynamicCatalog)) {
            prepare_memory_store(
                directory,
                rule,
                &default.expect("catalog-store file registration"),
            )?;
            continue;
        }

        let value = rule
            .path_key
            .as_deref()
            .map(|key| directory.take_public(public_declaration(key)))
            .transpose()?
            .flatten();
        let mut paths = Vec::new();
        if let Some(value) = &value {
            let raw = value.as_str();
            paths = match rule.path_selection {
                PathSelection::ReplaceSingle if raw.is_empty() => {
                    return Err(directory.error(
                        &value.source,
                        DiagnosticKind::MissingValue,
                        Some("Expected a nonempty plugin path"),
                    ));
                }
                PathSelection::ReplaceSingle => vec![directory.loader_path(raw)],
                _ => parse_list(raw)
                    .into_iter()
                    .map(|path| directory.loader_path(path))
                    .collect(),
            };
            directory.record_value(
                rule.path_key.as_deref().expect("explicit plugin key"),
                value,
                if rule.id == "cache-manager" {
                    RuntimeState::Effective(raw.to_owned())
                } else {
                    RuntimeState::AcceptedNoEffect
                },
                "Trino plugin file selection",
            );
        } else if rule.id == "cache-manager" {
            directory.record_default(
                FilePurpose::Server,
                "cache-manager.config-files",
                RuntimeState::Effective(String::new()),
                DefaultSource::Trino,
                "Cache manager files loaded on this node",
            );
        }
        let use_default = value.is_none()
            || (paths.is_empty() && rule.path_selection == PathSelection::ReplaceNonemptyList);
        if use_default {
            if let Some(path) = default {
                inspect_selected_role_plugin(
                    directory,
                    rule,
                    &path,
                    path_source(&path),
                    rule.activation == PluginActivation::RequiredWhenSelected,
                    &mut loader,
                )?;
            }
            continue;
        }
        if let Some(path) = default.filter(|path| !paths.contains(path)) {
            record(
                directory.report_mut(),
                rule,
                path_source(&path),
                PluginState::Replaced,
            );
        }
        let private_source = value
            .as_ref()
            .filter(|value| value.is_sensitive())
            .map(|value| &value.source);
        for path in paths {
            let source = private_source
                .cloned()
                .unwrap_or_else(|| path_source(&path));
            inspect_selected_role_plugin(directory, rule, &path, source, true, &mut loader)?;
        }
    }
    Ok(PreparedRolePlugins {
        resource_groups: loader.resource_groups,
        cache_managers: loader.cache_managers.finish(directory),
    })
}

fn inspect_selected_role_plugin(
    directory: &mut RoleDirectory,
    rule: &PluginFile,
    path: &Path,
    source: Source,
    required: bool,
    loader: &mut RolePluginLoader,
) -> Result<(), Diagnostic> {
    let state = match open_role_plugin(path) {
        Ok(None) if required => {
            return Err(directory.error(
                &source,
                DiagnosticKind::MissingFile,
                Some("Selected Trino plugin file"),
            ));
        }
        Ok(None) => PluginState::Absent,
        Ok(Some(file)) if rule.id == "cache-manager" => {
            loader.cache_managers.load(directory, file, &source)?;
            PluginState::Active
        }
        Ok(Some(_)) if matches!(rule.impact, Impact::Observability | Impact::Performance) => {
            PluginState::ActiveNoEffect
        }
        Ok(Some(file)) if rule.id == "resource-groups" => {
            loader.resource_groups = Some(resource_groups::load(directory, file, &source)?);
            directory.disable_default_group_limits();
            PluginState::Active
        }
        Ok(Some(_)) => {
            return Err(directory.error(
                &source,
                DiagnosticKind::UnsupportedPlugin(rule.impact),
                Some("Selected Trino plugin file"),
            ));
        }
        Err(error) => {
            return Err(directory.error(
                &source,
                DiagnosticKind::UnreadableFile(error.kind()),
                Some("Selected Trino plugin file"),
            ));
        }
    };
    record(directory.report_mut(), rule, source, state);
    Ok(())
}

fn open_role_plugin(path: &Path) -> io::Result<Option<fs::File>> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => fs::File::open(path).map(Some),
        Ok(metadata) => Err(io::Error::from(if metadata.is_dir() {
            io::ErrorKind::IsADirectory
        } else {
            io::ErrorKind::InvalidInput
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn prepare_memory_store(
    directory: &mut RoleDirectory,
    rule: &PluginFile,
    path: &Path,
) -> Result<(), Diagnostic> {
    let origin = path_source(path);
    let unreadable = |error: io::Error| {
        directory.error(
            &origin,
            DiagnosticKind::UnreadableFile(error.kind()),
            Some("Memory catalog store settings"),
        )
    };
    let Some(mut file) = open_role_plugin(path).map_err(unreadable)? else {
        record(directory.report_mut(), rule, origin, PluginState::Absent);
        return Ok(());
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(unreadable)?;
    let settings = properties::read(&bytes).map_err(|error| {
        let mut source = origin.clone();
        source.line = Some(error.line);
        directory.error(
            &source,
            error.kind.into(),
            Some("Memory catalog store settings"),
        )
    })?;
    for (key, property) in settings {
        let mut source = origin.clone();
        source.key = Some(key);
        source.line = Some(property.line);
        let value = std::str::from_utf8(&property.value).map_err(|_| {
            directory.error(
                &source,
                DiagnosticKind::NonUtf8Value,
                Some("Memory catalog store settings"),
            )
        })?;
        let references = References::scan(value);
        let resolution = {
            let (namespaces, mut lookup) = directory.reference_context();
            references.resolve(namespaces, &mut lookup)
        };
        // The memory factory accepts arbitrary resolved settings but consumes none.
        // Do not retain the private map beyond validation.
        resolution.map_err(|error| {
            directory.error(&source, error.into(), Some("Memory catalog store settings"))
        })?;
    }
    record(
        directory.report_mut(),
        rule,
        origin,
        PluginState::ActiveNoEffect,
    );
    Ok(())
}

const PASSWORD_KEYS: &[&str] = &[
    "password-authenticator.name",
    "file.password-file",
    "file.refresh-period",
    "file.auth-token-cache.max-size",
];
const LDAP_KEYS: &[&str] = &[
    "password-authenticator.name",
    "ldap.url",
    "ldap.allow-insecure",
    "ldap.ignore-referrals",
    "ldap.user-bind-pattern",
    "ldap.user-base-dn",
    "ldap.group-auth-pattern",
    "ldap.bind-dn",
    "ldap.bind-password",
    "ldap.timeout.connect",
    "ldap.timeout.read",
    "ldap.cache-ttl",
    "ldap.ssl.keystore.path",
    "ldap.ssl.truststore.path",
    "ldap.ssl.keystore.password",
    "ldap.ssl.truststore.password",
];
const GROUP_KEYS: &[&str] = &[
    "group-provider.name",
    "file.group-file",
    "file.refresh-period",
    "group-provider.group-case",
];

const ACCESS_KEYS: &[&str] = &[
    "access-control.name",
    "security.config-file",
    "security.json-pointer",
    "security.refresh-period",
];

impl RoleDirectory {
    /// Read only the selected plugin properties. The role loads the rule
    /// sources after preflight, before opening listeners.
    pub(crate) fn system_access_control(&mut self) -> Result<Vec<SystemPolicy>, Diagnostic> {
        let rule = self
            .registry()
            .upstream
            .plugin_files
            .iter()
            .find(|r| r.id == "access-control")
            .expect("registered access control plugin");
        let default = self.loader_path(
            rule.default_path
                .as_deref()
                .expect("default access control path"),
        );
        let key = "access-control.config-files";
        let selection = self.take_public(public_declaration(key))?;
        let mut paths = Vec::new();
        if let Some(value) = &selection {
            paths.extend(
                parse_list(value.as_str())
                    .into_iter()
                    .map(|path| self.loader_path(path)),
            );
            self.record_value(
                key,
                value,
                RuntimeState::Effective(value.as_str().to_owned()),
                "Ordered access control files",
            );
        } else {
            self.record_default(
                FilePurpose::Server,
                key,
                RuntimeState::Effective(String::new()),
                DefaultSource::Trino,
                "Ordered access control files",
            );
        }
        let explicit = !paths.is_empty();
        if !explicit {
            paths.push(default);
        } else if !paths.contains(&default) {
            record(
                self.report_mut(),
                rule,
                path_source(&default),
                PluginState::Replaced,
            );
        }
        paths
            .into_iter()
            .map(|path| {
                let origin = selection
                    .as_ref()
                    .filter(|v| v.is_sensitive())
                    .map_or_else(|| path_source(&path), |v| v.source.clone());
                let Some(file) = open_role_plugin(&path).map_err(|error| {
                    self.error(
                        &origin,
                        DiagnosticKind::UnreadableFile(error.kind()),
                        Some("Access control plugin file"),
                    )
                })?
                else {
                    if explicit {
                        return Err(self.error(
                            &origin,
                            DiagnosticKind::MissingFile,
                            Some("Selected access control plugin file"),
                        ));
                    }
                    record(self.report_mut(), rule, origin, PluginState::Absent);
                    return Ok(SystemPolicy::Default);
                };
                let policy = self.access_policy(file, &origin)?;
                record(self.report_mut(), rule, origin, PluginState::Active);
                Ok(policy)
            })
            .collect()
    }

    fn access_policy(
        &mut self,
        mut file: fs::File,
        origin: &Source,
    ) -> Result<SystemPolicy, Diagnostic> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|error| {
            self.error(
                origin,
                DiagnosticKind::UnreadableFile(error.kind()),
                Some("Access control plugin file"),
            )
        })?;
        let settings = properties::read(&bytes).map_err(|error| {
            self.error(
                &Source {
                    key: error.key,
                    line: Some(error.line),
                    ..origin.clone()
                },
                error.kind.into(),
                Some("Access control properties"),
            )
        })?;
        let mut values = BTreeMap::new();
        for (key, raw) in settings {
            let source = Source {
                key: Some(key.clone()),
                line: Some(raw.line),
                ..origin.clone()
            };
            if !ACCESS_KEYS.contains(&key.as_str()) {
                return Err(self.error(
                    &source,
                    DiagnosticKind::UnsupportedPlugin(Impact::Security),
                    Some("Unsupported access control setting"),
                ));
            }
            let value = self.resolve_plugin(&key, source, raw)?;
            self.record_value(
                &key,
                &value,
                RuntimeState::Effective(value.as_str().to_owned()),
                declared(FilePurpose::Plugin, &key).description,
            );
            values.insert(key, value);
        }
        let required = |key: &str| {
            values.get(key).ok_or_else(|| {
                self.error(
                    &Source {
                        key: Some(key.into()),
                        ..origin.clone()
                    },
                    DiagnosticKind::MissingValue,
                    Some("Required access control setting"),
                )
            })
        };
        let name = required("access-control.name")?;
        if name.as_str() != "file"
            && let Some((_, value)) = values
                .iter()
                .find(|(k, _)| k.as_str() != "access-control.name")
        {
            return Err(self.error(
                &value.source,
                DiagnosticKind::WrongBinding,
                Some("Requires file access control"),
            ));
        }
        match name.as_str() {
            "default" => Ok(SystemPolicy::Default),
            "allow-all" => Ok(SystemPolicy::AllowAll),
            "read-only" => Ok(SystemPolicy::ReadOnly),
            "file" => {
                let path = required("security.config-file")?;
                let mut config = FileConfig::new(
                    path.as_str(),
                    values.get("security.json-pointer").map(RoleValue::as_str),
                    values.get("security.refresh-period").map(RoleValue::as_str),
                )
                .map_err(|error| {
                    self.error(
                        &values[error.key].source,
                        DiagnosticKind::InvalidValue,
                        Some(error.reason),
                    )
                })?;
                config.resolve_local_path(|path| self.loader_path(path));
                Ok(SystemPolicy::File(config))
            }
            _ => Err(self.error(
                &name.source,
                DiagnosticKind::UnsupportedPlugin(Impact::Security),
                Some("Unsupported access control implementation"),
            )),
        }
    }
}

pub(super) fn security_property(key: &str) -> bool {
    ACCESS_KEYS.contains(&key)
        || PASSWORD_KEYS.contains(&key)
        || LDAP_KEYS.contains(&key)
        || GROUP_KEYS.contains(&key)
}

#[derive(Default)]
pub(super) struct SecurityPlugins {
    pub passwords: Vec<PasswordConfig>,
    pub groups: Option<GroupConfig>,
    pub password_sources: Vec<Source>,
    pub group_source: Option<Source>,
}

pub(super) fn security_plugins(
    directory: &mut RoleDirectory,
    password: bool,
) -> Result<SecurityPlugins, Diagnostic> {
    let mut plugins = SecurityPlugins::default();
    for rule in &directory.registry().upstream.plugin_files {
        if !matches!(
            rule.id.as_str(),
            "password-authenticator" | "group-provider"
        ) {
            continue;
        }
        let path = directory.loader_path(
            rule.default_path
                .as_deref()
                .expect("security plugin default path"),
        );
        let source = path_source(&path);
        if rule.id == "group-provider" {
            load_security_plugin(directory, &mut plugins, rule, &path, source, false)?;
            continue;
        }
        let key = "password-authenticator.config-files";
        let selection = directory.take_public(public_declaration(key))?;
        if !password {
            if let Some(value) = selection {
                return Err(directory.error(
                    &value.source,
                    DiagnosticKind::WrongBinding,
                    Some("Select PASSWORD authentication"),
                ));
            }
            record(
                directory.report_mut(),
                rule,
                source,
                PluginState::NotApplicable,
            );
            continue;
        }
        if let Some(value) = selection {
            let paths = parse_list(value.as_str())
                .into_iter()
                .map(|p| directory.loader_path(p))
                .collect::<Vec<_>>();
            if paths.is_empty() {
                return Err(directory.error(
                    &value.source,
                    DiagnosticKind::MissingValue,
                    Some("Expected at least one password authenticator file"),
                ));
            }
            directory.record_value(
                key,
                &value,
                RuntimeState::Effective(value.as_str().to_owned()),
                "Ordered password authenticator files",
            );
            if !paths.contains(&path) {
                record(directory.report_mut(), rule, source, PluginState::Replaced);
            }
            for selected in paths {
                let source = if value.is_sensitive() {
                    value.source.clone()
                } else {
                    path_source(&selected)
                };
                load_security_plugin(directory, &mut plugins, rule, &selected, source, true)?;
            }
        } else {
            directory.record_default(
                FilePurpose::Server,
                key,
                RuntimeState::Effective(rule.default_path.clone().expect("registered path")),
                DefaultSource::Trino,
                "Password authenticator file",
            );
            load_security_plugin(directory, &mut plugins, rule, &path, source, true)?;
        }
    }
    Ok(plugins)
}

fn load_security_plugin(
    directory: &mut RoleDirectory,
    plugins: &mut SecurityPlugins,
    rule: &PluginFile,
    path: &Path,
    origin: Source,
    password: bool,
) -> Result<(), Diagnostic> {
    let unreadable = |error: io::Error| {
        directory.error(
            &origin,
            DiagnosticKind::UnreadableFile(error.kind()),
            Some("Selected authentication plugin file"),
        )
    };
    let Some(mut file) = open_role_plugin(path).map_err(unreadable)? else {
        if password {
            return Err(directory.error(
                &origin,
                DiagnosticKind::MissingFile,
                Some("Selected password authenticator file"),
            ));
        }
        record(directory.report_mut(), rule, origin, PluginState::Absent);
        return Ok(());
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(unreadable)?;
    let mut settings = properties::read(&bytes).map_err(|error| {
        let mut source = origin.clone();
        source.line = Some(error.line);
        source.key = error.key;
        directory.error(
            &source,
            error.kind.into(),
            Some("Authentication plugin properties"),
        )
    })?;
    let name_key = if password {
        PASSWORD_KEYS[0]
    } else {
        GROUP_KEYS[0]
    };
    let raw = settings.remove(name_key).ok_or_else(|| {
        directory.error(
            &Source {
                key: Some(name_key.into()),
                ..origin.clone()
            },
            DiagnosticKind::MissingValue,
            Some("Required authentication plugin name"),
        )
    })?;
    let name = directory.resolve_plugin(
        name_key,
        Source {
            key: Some(name_key.into()),
            line: Some(raw.line),
            ..origin.clone()
        },
        raw,
    )?;
    let keys = match (password, name.as_str()) {
        (true, "file") => PASSWORD_KEYS,
        (true, "ldap") => LDAP_KEYS,
        (false, "file") => GROUP_KEYS,
        _ => {
            return Err(directory.error(
                &name.source,
                DiagnosticKind::UnsupportedPlugin(Impact::Security),
                Some("Unsupported authentication plugin"),
            ));
        }
    };
    directory.record_value(
        name_key,
        &name,
        RuntimeState::Effective(name.as_str().to_owned()),
        declared(FilePurpose::Plugin, name_key).description,
    );
    let mut values: BTreeMap<String, RoleValue> = BTreeMap::new();
    for (key, raw) in settings {
        let source = Source {
            key: Some(key.clone()),
            line: Some(raw.line),
            ..origin.clone()
        };
        if !keys.contains(&key.as_str()) {
            return Err(directory.error(
                &source,
                DiagnosticKind::UnsupportedPlugin(Impact::Security),
                Some("Unsupported authentication plugin setting"),
            ));
        }
        let value = directory.resolve_plugin(&key, source, raw)?;
        let declaration = declared(FilePurpose::Plugin, &key);
        directory.record_value(
            &key,
            &value,
            RuntimeState::Effective(value.as_str().to_owned()),
            declaration.description,
        );
        values.insert(key, value);
    }
    let required = |key: &str| {
        values.get(key).ok_or_else(|| {
            directory.error(
                &Source {
                    key: Some(key.to_owned()),
                    ..origin.clone()
                },
                DiagnosticKind::MissingValue,
                Some("Required authentication plugin setting"),
            )
        })
    };
    if name.as_str() == "ldap" {
        let config = ldap_config(directory, &values, &origin)?;
        plugins
            .passwords
            .push(PasswordConfig::Ldap(Box::new(config)));
        plugins.password_sources.push(name.source);
        record(directory.report_mut(), rule, origin, PluginState::Active);
        return Ok(());
    }
    let data = required(keys[1])?;
    if data.as_str().is_empty() {
        return Err(directory.error(
            &data.source,
            DiagnosticKind::MissingValue,
            Some("Expected a nonempty file path"),
        ));
    }
    let path = directory.loader_path(data.as_str());
    let refresh = match values.get("file.refresh-period") {
        Some(value) => super::http::refresh_interval(value.as_str(), 1).ok_or_else(|| {
            directory.error(
                &value.source,
                DiagnosticKind::InvalidValue,
                Some("Expected a refresh period of at least 1ms"),
            )
        })?,
        None => Duration::from_secs(5),
    };
    if password {
        let cache_size = match values.get("file.auth-token-cache.max-size") {
            Some(value) => value
                .as_str()
                .parse::<i32>()
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    directory.error(
                        &value.source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected a nonnegative cache size up to 2147483647"),
                    )
                })?,
            None => 1000,
        };
        plugins.passwords.push(
            PasswordFile {
                path,
                refresh,
                cache_size,
            }
            .into(),
        );
        plugins.password_sources.push(data.source.clone());
    } else {
        let case = match values.get("group-provider.group-case") {
            None => GroupCase::Keep,
            Some(value) => match value.as_str().to_ascii_uppercase().as_str() {
                "KEEP" => GroupCase::Keep,
                "LOWER" => GroupCase::Lower,
                "UPPER" => GroupCase::Upper,
                _ => {
                    return Err(directory.error(
                        &value.source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected KEEP, LOWER or UPPER"),
                    ));
                }
            },
        };
        plugins.groups = Some(
            GroupFile {
                path,
                refresh,
                case,
            }
            .into(),
        );
        plugins.group_source = Some(data.source.clone());
    }
    record(directory.report_mut(), rule, origin, PluginState::Active);
    Ok(())
}

fn ldap_config(
    directory: &RoleDirectory,
    values: &BTreeMap<String, RoleValue>,
    origin: &Source,
) -> Result<LdapConfig, Diagnostic> {
    use novarocks_http_security::outbound::{LDAP_PEM, client_tls};
    use novarocks_secret::SecretValue;

    let error = |key: &str, reason| {
        if let Some(value) = values.get(key) {
            directory.error(&value.source, DiagnosticKind::InvalidValue, Some(reason))
        } else {
            directory.error(
                &Source {
                    key: Some(key.to_owned()),
                    ..origin.clone()
                },
                DiagnosticKind::MissingValue,
                Some(reason),
            )
        }
    };
    let text = |key: &str| values.get(key).map(RoleValue::as_str);
    let required = |key: &str| {
        text(key)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| error(key, "Required nonempty LDAP setting"))
    };
    let boolean = |key: &str| {
        text(key).map_or(Ok(false), |raw| {
            novarocks_config_value::parse_boolean(raw)
                .map_err(|_| error(key, "Expected true or false"))
        })
    };
    let duration = |key: &str, seconds| {
        text(key).map_or(Ok(Duration::from_secs(seconds)), |raw| {
            super::http::refresh_interval(raw, 0)
                .ok_or_else(|| error(key, "Expected a nonnegative duration"))
        })
    };
    let allow_insecure = boolean("ldap.allow-insecure")?;
    let url = url::Url::parse(required("ldap.url")?)
        .ok()
        .filter(|url| {
            url.host().is_some()
                && matches!(url.scheme(), "ldap" | "ldaps")
                && url.username().is_empty()
                && url.password().is_none()
        })
        .ok_or_else(|| error("ldap.url", "Expected an ldap:// or ldaps:// directory URL"))?;
    if url.scheme() == "ldap" && !allow_insecure {
        return Err(error(
            "ldap.url",
            "Plaintext LDAP requires ldap.allow-insecure=true",
        ));
    }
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
    for key in ["ldap.ssl.keystore.password", "ldap.ssl.truststore.password"] {
        if values.contains_key(key) {
            return Err(error(key, LDAP_PEM));
        }
    }
    let ca = text("ldap.ssl.truststore.path").map(|s| directory.loader_path(s));
    let identity = text("ldap.ssl.keystore.path").map(|s| directory.loader_path(s));
    let ignore_referrals = boolean("ldap.ignore-referrals")?;
    let tls = (url.scheme() == "ldaps"
        || ca.is_some()
        || identity.is_some()
        || (!ignore_referrals && !matches!(bind, LdapBind::Direct { group: None, .. })))
    .then(|| client_tls(ca.as_deref(), identity.as_deref()).map(std::sync::Arc::new))
    .transpose()
    .map_err(|reason| {
        error(
            if identity.is_some() && reason == novarocks_http_security::outbound::LDAP_IDENTITY {
                "ldap.ssl.keystore.path"
            } else if ca.is_some() {
                "ldap.ssl.truststore.path"
            } else {
                "ldap.url"
            },
            reason,
        )
    })?;
    Ok(LdapConfig {
        connection: LdapConnection {
            url: url.into(),
            force_tls: ca.is_some() || identity.is_some(),
            tls,
            ignore_referrals,
            connect_timeout: duration("ldap.timeout.connect", 60)?,
            read_timeout: duration("ldap.timeout.read", 60)?,
        },
        bind,
        cache_ttl: duration("ldap.cache-ttl", 3600)?,
    })
}
