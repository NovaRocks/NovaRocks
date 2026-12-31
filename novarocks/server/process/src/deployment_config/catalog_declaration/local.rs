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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::ops::Range;

use anyhow::{Result, anyhow};
use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_boolean;
use novarocks_iceberg::catalog_config::declarations::{
    self as iceberg, CatalogPropertySource, Profile as IcebergProfile, REST_SESSION, REST_VENDING,
    RestSecurity, RoleUse,
};
use novarocks_iceberg::catalog_config::{IcebergCatalogKind, IcebergDeploymentText};

use super::*;
use crate::deployment_config::declarations::Policy;
use crate::deployment_config::impact::classify;
use crate::deployment_config::references::EnvNamespaces;
use crate::deployment_config::report::RuntimeState;
use crate::deployment_config::value::ResolvedText;

mod connector;

/// Role-local inputs for Connector preflight. Property values remain private
/// and retain the source of each substituted span.
pub struct IcebergRoleInputs {
    role: ClusterRole,
    handle: CatalogHandle,
    kind: IcebergCatalogKind,
    s3_enabled: bool,
    security: RestSecurity,
    vended: bool,
    properties: BTreeMap<String, LocalProperty>,
    not_applied: BTreeMap<String, RuntimeState>,
    ecs_scopes: Option<IcebergEcsStorageScopes>,
    credential_origins: IcebergRestCredentialOrigins,
}

impl IcebergRoleInputs {
    pub fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub fn ecs_scopes(&self) -> Option<&IcebergEcsStorageScopes> {
        self.ecs_scopes.as_ref()
    }

    pub fn kind(&self) -> IcebergCatalogKind {
        self.kind
    }

    pub fn s3_enabled(&self) -> bool {
        self.s3_enabled
    }

    pub fn uses_oauth2(&self) -> bool {
        self.security == RestSecurity::OAuth2
    }

    pub fn vends_credentials(&self) -> bool {
        self.vended
    }

    pub fn for_connector(&self, key: &str) -> Option<IcebergDeploymentText<'_>> {
        let property = self.properties.get(key)?;
        Some(IcebergDeploymentText {
            value: property.text.for_owner(),
            sensitive: property.text.is_sensitive(),
        })
    }

    pub fn private_ranges(&self, key: &str) -> &[Range<usize>] {
        self.properties
            .get(key)
            .map_or(&[], |property| property.private_ranges.as_slice())
    }

    pub fn not_applied(&self) -> &BTreeMap<String, RuntimeState> {
        &self.not_applied
    }
}

struct LocalProperty {
    text: ResolvedText<'static>,
    private_ranges: Vec<Range<usize>>,
    source: PathBuf,
    line: usize,
}

impl PreparedIcebergDeclaration {
    pub(in crate::deployment_config) fn configuration_report(
        &self,
        registry: &DeclarationRegistry,
        inputs: &IcebergRoleInputs,
        file: &Path,
    ) -> Vec<super::super::report::CatalogPropertyReport> {
        use super::super::report::{
            CatalogObservation, FilePurpose, ReferenceUse, Source, catalog_property_report,
        };

        let catalog = self.handle.catalog_name().as_str();
        let mut rows = Vec::new();
        for (key, declared) in &self.properties {
            let shape = References::scan(&declared.text).shape();
            let reference = match shape {
                ReferenceShape::Literal => ReferenceUse::Literal,
                ReferenceShape::Whole => ReferenceUse::Whole,
                ReferenceShape::Mixed => ReferenceUse::Mixed,
            };
            let runtime = if let Some(local) = inputs.properties.get(key) {
                if local.text.is_sensitive() {
                    RuntimeState::Redacted
                } else {
                    RuntimeState::Effective(local.text.for_owner().to_owned())
                }
            } else if let Some(state) = inputs.not_applied.get(key) {
                state.clone()
            } else if declared.sensitive || shape != ReferenceShape::Literal {
                RuntimeState::Redacted
            } else {
                RuntimeState::Effective(declared.text.clone())
            };
            rows.push(catalog_property_report(
                registry,
                CatalogObservation {
                    catalog,
                    connector: "iceberg",
                    key,
                    source: Source {
                        purpose: FilePurpose::Catalog,
                        path: declared.source.clone(),
                        key: Some(declared.spelling.clone()),
                        line: Some(declared.line),
                    },
                    runtime,
                    reference: Some(reference),
                    sensitive: declared.sensitive || shape != ReferenceShape::Literal,
                },
            ));
        }
        for (key, value) in
            iceberg::digest_defaults(Some(inputs.kind), inputs.s3_enabled, inputs.security)
                .filter(|(key, _)| !self.properties.contains_key(*key))
        {
            rows.push(catalog_property_report(
                registry,
                CatalogObservation {
                    catalog,
                    connector: "iceberg",
                    key,
                    source: Source {
                        purpose: FilePurpose::Catalog,
                        path: file.to_owned(),
                        key: None,
                        line: None,
                    },
                    runtime: RuntimeState::Effective(value.to_owned()),
                    reference: None,
                    sensitive: false,
                },
            ));
        }
        rows
    }

    /// Bind the effective modules and resolve only the current role's inputs.
    /// The caller passes the same frozen declaration to the Connector so local
    /// resolution cannot change the public handle, scopes, or allowed origins.
    pub fn resolve_role_inputs(
        &self,
        registry: &DeclarationRegistry,
        role: ClusterRole,
        namespace_file: Option<&[u8]>,
        mut lookup: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<IcebergRoleInputs> {
        let namespaces = EnvNamespaces::parse(namespace_file).map_err(|error| {
            anyhow!(
                "invalid environment namespace declaration at line {} ({:?})",
                error.line,
                error.kind
            )
        })?;
        let mut environment = BTreeMap::new();
        self.resolve_with_namespaces(registry, role, &namespaces, |key| {
            environment
                .entry(key.to_owned())
                .or_insert_with(|| lookup(key))
                .clone()
        })
    }

    pub(in crate::deployment_config) fn resolve_with_namespaces(
        &self,
        registry: &DeclarationRegistry,
        role: ClusterRole,
        namespaces: &EnvNamespaces,
        lookup: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<IcebergRoleInputs> {
        let mut resolver = RoleResolver {
            declared: &self.properties,
            namespaces,
            lookup,
            local: BTreeMap::new(),
        };
        let kind = iceberg::catalog_kind(resolver.value(CATALOG_TYPE)?)
            .map_err(|error| self.error(CATALOG_TYPE, &error.to_string()))?;
        let s3_enabled = resolver.boolean(S3_ENABLED, false)?;
        let mut profile = IcebergProfile {
            kind,
            s3_enabled,
            security: RestSecurity::None,
            vended: false,
        };
        if kind == IcebergCatalogKind::Rest {
            if let Some(value) = resolver.value(REST_SECURITY)? {
                profile.security = iceberg::rest_security(value)
                    .map_err(|error| self.error(REST_SECURITY, &error.to_string()))?;
            }
            if let Some(value) = resolver.value(REST_SESSION)? {
                iceberg::validate(REST_SESSION, value, profile)
                    .map_err(|error| self.error(REST_SESSION, &error.to_string()))?;
            }
            if let Some(value) = resolver.value(REST_VENDING)? {
                iceberg::validate(REST_VENDING, value, profile)
                    .map_err(|error| self.error(REST_VENDING, &error.to_string()))?;
                profile.vended = parse_boolean(value).expect("Connector validated the Boolean");
            }
        }
        let IcebergProfile {
            security, vended, ..
        } = profile;
        if security == RestSecurity::SigV4 && !s3_enabled {
            return Err(self.error(
                REST_SECURITY,
                "SIGV4 requires fs.s3.enabled=true and s3.region",
            ));
        }

        let file_security = iceberg::file_security(resolver.value("iceberg.security")?)
            .map_err(|error| self.error("iceberg.security", &error.to_string()))?;
        if file_security && !self.properties.contains_key("security.config-file") {
            return Err(self.error("iceberg.security", "FILE requires security.config-file"));
        }
        // The FILE module is independent of catalog backend and filesystem.
        // Both its local and HTTP bindings register the same three keys.
        let file_profile = match role {
            ClusterRole::Coordinator => "iceberg-file-local-coordinator",
            ClusterRole::Worker => "iceberg-file-local-worker",
        };
        let active = profile_id(role, kind, s3_enabled, security);
        let alternatives = self.alternate_profiles(role, kind, s3_enabled);
        let mut not_applied = BTreeMap::new();
        for key in self.properties.keys() {
            if resolver.local.contains_key(key) {
                continue;
            }
            if key.starts_with("access-control.") {
                return Err(self.error(
                    key,
                    "custom authorization HTTP client settings are unsupported",
                ));
            }
            let binding_profile = if iceberg::FILE_SECURITY_KEYS.contains(&key.as_str()) {
                if !file_security {
                    return Err(self.error(key, "requires iceberg.security=FILE"));
                }
                file_profile
            } else {
                &active
            };
            let rule = iceberg::role_use(key, profile);
            let source = iceberg::source(key);
            if source == Some(CatalogPropertySource::Extension)
                && let Some(RoleUse::Inactive {
                    selector,
                    rejection,
                }) = rule
            {
                if selector.is_some_and(|selector| self.has_template(selector)) {
                    not_applied.insert(key.clone(), RuntimeState::Unavailable);
                    continue;
                }
                return Err(self.error(key, &rejection.to_string()));
            }
            if rule == Some(RoleUse::Frozen) {
                continue;
            }
            let binding = if source == Some(CatalogPropertySource::Extension) {
                None
            } else {
                let binding = registry
                    .upstream
                    .keys_for(Domain::Catalog, key)
                    .find(|entry| {
                        entry.kind == KeyKind::Canonical && entry.applies_to(binding_profile)
                    });
                let Some(binding) = binding else {
                    if registry
                        .upstream
                        .keys_for(Domain::Catalog, key)
                        .any(|entry| {
                            entry.kind == KeyKind::Canonical
                                && alternatives
                                    .iter()
                                    .any(|candidate| entry.applies_to(candidate))
                        })
                    {
                        not_applied.insert(key.clone(), RuntimeState::Unavailable);
                        continue;
                    }
                    return Err(self.error(key, "is not bound in the selected Iceberg profile"));
                };
                Some(binding)
            };

            match rule {
                Some(RoleUse::Consume(roles)) if super::super::roles_include(roles, role) => {
                    if let Some(value) = resolver.value(key)? {
                        iceberg::validate(key, value, profile)
                            .map_err(|error| self.error(key, &error.to_string()))?;
                    }
                }
                Some(RoleUse::Consume(_)) => {
                    not_applied.insert(key.clone(), RuntimeState::OtherRole);
                }
                Some(RoleUse::Inactive { rejection, .. }) => {
                    return Err(self.error(key, &rejection.to_string()));
                }
                Some(RoleUse::Frozen) => {
                    unreachable!("Frozen Iceberg properties were handled above")
                }
                None => {
                    if let Some(binding) = binding {
                        let (policy, reason) = classify(&binding.binding_class, key);
                        if matches!(policy, Policy::AcceptedNoEffect(_)) {
                            not_applied.insert(key.clone(), RuntimeState::AcceptedNoEffect);
                            continue;
                        }
                        return Err(self.error(key, reason));
                    }
                    return Err(
                        self.error(key, "is not applicable to the selected Iceberg profile")
                    );
                }
            }
        }
        Ok(IcebergRoleInputs {
            role,
            handle: self.handle.clone(),
            kind,
            s3_enabled,
            security,
            vended,
            properties: resolver.local,
            not_applied,
            ecs_scopes: self.ecs_scopes.clone(),
            credential_origins: self.credential_origins.clone(),
        })
    }

    fn alternate_profiles(
        &self,
        role: ClusterRole,
        kind: IcebergCatalogKind,
        s3_enabled: bool,
    ) -> Vec<String> {
        let rest_auth = self.properties.get(REST_SECURITY);
        let literal = rest_auth
            .and_then(|entry| iceberg::rest_security(&entry.text).ok())
            .unwrap_or_default();
        let can_switch_type = self.has_template(CATALOG_TYPE);
        let can_switch_s3 = self.has_template(S3_ENABLED);
        let can_switch_auth = self.has_template(REST_SECURITY);
        let mut alternatives = Vec::new();
        for alternate_kind in [
            IcebergCatalogKind::Hive,
            IcebergCatalogKind::Glue,
            IcebergCatalogKind::Rest,
        ] {
            if alternate_kind != kind && !can_switch_type {
                continue;
            }
            for alternate_s3 in [false, true] {
                if alternate_s3 != s3_enabled && !can_switch_s3 {
                    continue;
                }
                for alternate in [
                    RestSecurity::None,
                    RestSecurity::OAuth2,
                    RestSecurity::SigV4,
                ] {
                    if alternate == RestSecurity::SigV4 && !alternate_s3 {
                        continue;
                    }
                    if alternate_kind != IcebergCatalogKind::Rest && alternate != RestSecurity::None
                    {
                        continue;
                    }
                    if alternate_kind == IcebergCatalogKind::Rest
                        && alternate != literal
                        && !can_switch_auth
                    {
                        continue;
                    }
                    alternatives.push(profile_id(role, alternate_kind, alternate_s3, alternate));
                }
            }
        }
        alternatives
    }

    fn has_template(&self, key: &str) -> bool {
        self.properties
            .get(key)
            .is_some_and(|entry| References::scan(&entry.text).shape() != ReferenceShape::Literal)
    }

    fn error(&self, key: &str, reason: &str) -> anyhow::Error {
        catalog_property_error(&self.properties, key, reason)
    }
}

fn profile_id(
    role: ClusterRole,
    kind: IcebergCatalogKind,
    s3_enabled: bool,
    security: RestSecurity,
) -> String {
    let connector = match kind {
        IcebergCatalogKind::Rest if security == RestSecurity::SigV4 => "rest-sigv4",
        IcebergCatalogKind::Rest if security == RestSecurity::OAuth2 => "rest-oauth2",
        IcebergCatalogKind::Rest => "rest",
        IcebergCatalogKind::Hive => "hms",
        IcebergCatalogKind::Glue => "glue",
    };
    let s3 = if s3_enabled { "-s3" } else { "" };
    let role = match role {
        ClusterRole::Coordinator => "coordinator",
        ClusterRole::Worker => "worker",
    };
    format!("iceberg-{connector}{s3}-{role}")
}

struct RoleResolver<'a, Lookup> {
    declared: &'a BTreeMap<String, DeclaredProperty>,
    namespaces: &'a EnvNamespaces,
    lookup: Lookup,
    local: BTreeMap<String, LocalProperty>,
}

impl<Lookup: FnMut(&str) -> Option<OsString>> RoleResolver<'_, Lookup> {
    fn value(&mut self, key: &str) -> Result<Option<&str>> {
        if !self.local.contains_key(key) {
            let Some(property) = self.declared.get(key) else {
                return Ok(None);
            };
            let references = References::scan(&property.text);
            let mut private_ranges = Vec::new();
            let text = references
                .resolve_with_substitutions(self.namespaces, &mut self.lookup, |span| {
                    private_ranges.push(span)
                })
                .map_err(|error| {
                    catalog_property_error(
                        self.declared,
                        key,
                        &format!("could not resolve its local value ({error:?})"),
                    )
                })?;
            let sensitive = property.sensitive || !private_ranges.is_empty();
            let text = ResolvedText::new(Cow::Owned(text.into_owned()), sensitive);
            self.local.insert(
                key.to_owned(),
                LocalProperty {
                    text,
                    private_ranges,
                    source: property.source.clone(),
                    line: property.line,
                },
            );
        }
        Ok(self
            .local
            .get(key)
            .map(|property| property.text.for_owner()))
    }

    fn boolean(&mut self, key: &str, default: bool) -> Result<bool> {
        let Some(value) = self.value(key)? else {
            return Ok(default);
        };
        if let Ok(value) = parse_boolean(value) {
            return Ok(value);
        }
        Err(catalog_property_error(
            self.declared,
            key,
            "requires true or false",
        ))
    }
}

fn catalog_property_error(
    properties: &BTreeMap<String, DeclaredProperty>,
    key: &str,
    reason: &str,
) -> anyhow::Error {
    if let Some(entry) = properties.get(key) {
        anyhow!(
            "{}:{} property {key} {reason}",
            entry.source.display(),
            entry.line
        )
    } else {
        anyhow!("catalog property {key} {reason}")
    }
}
