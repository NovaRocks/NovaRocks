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
use novarocks_config_value::{parse_boolean, parse_enum};
use novarocks_iceberg::catalog_config::{IcebergCatalogKind, IcebergDeploymentText};
use novarocks_types::ClusterRole;

use super::*;
use crate::deployment_config::declarations::Policy;
use crate::deployment_config::impact::classify;
use crate::deployment_config::references::EnvNamespaces;
use crate::deployment_config::report::RuntimeState;
use crate::deployment_config::value::ResolvedText;

mod provider;

const REST_URI: &str = "iceberg.rest-catalog.uri";
const S3_MAPPING: &str = "s3.security-mapping.enabled";

/// Role-local inputs for Provider preflight. Property values remain private
/// and retain the source of each substituted span.
pub struct IcebergRoleInputs {
    role: ClusterRole,
    handle: CatalogHandle,
    kind: IcebergCatalogKind,
    s3_enabled: bool,
    oauth2: bool,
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
        self.oauth2
    }

    pub fn vends_credentials(&self) -> bool {
        self.vended
    }

    pub fn for_provider(&self, key: &str) -> Option<IcebergDeploymentText<'_>> {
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
    /// Bind the effective modules and resolve only the current role's inputs.
    /// The caller passes the same frozen declaration to the Provider so local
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
        let kind = if self.proprietary {
            IcebergCatalogKind::Hadoop
        } else {
            match resolver.value(CATALOG_TYPE)? {
                None => IcebergCatalogKind::Hive,
                Some(value) => match parse_enum(value, &["REST", "HIVE_METASTORE"]) {
                    Ok("REST") => IcebergCatalogKind::Rest,
                    Ok("HIVE_METASTORE") => IcebergCatalogKind::Hive,
                    _ => return Err(self.error(CATALOG_TYPE, "requires REST or HIVE_METASTORE")),
                },
            }
        };
        let s3_enabled = resolver.boolean(S3_ENABLED, false)?;
        let mut oauth2 = false;
        let mut vended = false;
        if kind == IcebergCatalogKind::Rest {
            if let Some(value) = resolver.value(REST_SECURITY)? {
                oauth2 = match parse_enum(value, &["NONE", "OAUTH2"]) {
                    Ok("NONE") => false,
                    Ok("OAUTH2") => true,
                    _ => return Err(self.error(REST_SECURITY, "supports NONE or OAUTH2")),
                };
            }
            if let Some(value) = resolver.value(REST_SESSION)?
                && parse_enum(value, &["NONE"]).is_err()
            {
                return Err(self.error(REST_SESSION, "only supports NONE"));
            }
            vended = resolver.boolean(REST_VENDING, false)?;
            if vended && !s3_enabled {
                return Err(self.error(REST_VENDING, "requires fs.s3.enabled=true"));
            }
        }

        let active = profile_id(role, kind, s3_enabled, oauth2);
        let alternatives = self.alternate_profiles(role, kind, s3_enabled);
        let frontend = role == ClusterRole::Fe;
        let consumes_rest_identity = frontend || vended;
        let mut not_applied = BTreeMap::new();
        for key in self.properties.keys() {
            if resolver.local.contains_key(key) {
                continue;
            }
            if let Some(selector) = inactive_extension(key, kind, s3_enabled) {
                if self.has_template(selector) {
                    not_applied.insert(key.clone(), RuntimeState::Unavailable);
                    continue;
                }
                return Err(self.error(key, "is not applicable to the selected Iceberg profile"));
            }
            if matches!(
                key.as_str(),
                ICEBERG_METADATA_SCOPE_FILE
                    | ICEBERG_DATA_SCOPE_FILE
                    | REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY
            ) {
                // The immutable facts prepared with the declaration are used.
                continue;
            }
            let binding = if extension_key(key).is_some()
                || (self.proprietary && key == "iceberg.catalog.warehouse")
            {
                None
            } else {
                let binding = registry
                    .upstream
                    .keys_for(Domain::Catalog, key)
                    .find(|entry| entry.kind == KeyKind::Canonical && entry.applies_to(&active));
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

            let consume = match key.as_str() {
                CONNECTOR_NAME
                | CATALOG_TYPE
                | S3_PATH_STYLE
                | "s3.endpoint"
                | "s3.region"
                | "s3.aws-access-key"
                | "s3.aws-secret-key"
                | STORAGE_PROTOCOL
                | OSS_CONDITIONAL_CREATE => true,
                REST_URI => consumes_rest_identity,
                "iceberg.rest-catalog.warehouse"
                | "iceberg.rest-catalog.prefix"
                | "iceberg.rest-catalog.http-headers" => frontend,
                "iceberg.rest-catalog.oauth2.credential"
                | "iceberg.rest-catalog.oauth2.token"
                | "iceberg.rest-catalog.oauth2.server-uri"
                | "iceberg.rest-catalog.oauth2.scope"
                | OAUTH_REFRESH
                | OAUTH_EXCHANGE => consumes_rest_identity,
                "hive.metastore.uri" | "hive.metastore.authentication.type" => {
                    if kind != IcebergCatalogKind::Hive {
                        return Err(self.error(key, "requires HIVE_METASTORE"));
                    }
                    frontend
                }
                "hms.warehouse" if kind == IcebergCatalogKind::Hive => frontend,
                "iceberg.catalog.warehouse" if kind == IcebergCatalogKind::Hadoop => true,
                REST_SERVER_ROUTING_HEADERS_PROPERTY if kind == IcebergCatalogKind::Rest => {
                    frontend
                }
                REST_VIEW_ENDPOINTS_ENABLED_PROPERTY | REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY
                    if kind == IcebergCatalogKind::Rest =>
                {
                    true
                }
                "s3.session-token" | "s3.credential-source" | "s3.role-name" if s3_enabled => true,
                "iceberg.add-files-procedure.enabled"
                | "iceberg.max-partitions-per-writer"
                | "iceberg.target-max-file-size"
                | "iceberg.expire-snapshots.min-retention"
                | "iceberg.remove-orphan-files.min-retention"
                | "iceberg.incremental-refresh-enabled"
                | "parquet.max-read-block-row-count"
                | "parquet.max-read-block-size"
                | PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY => frontend,
                "parquet.use-column-index" => !frontend,
                "fs.hadoop.enabled" | "fs.azure.enabled" | "fs.gcs.enabled"
                | "fs.local.enabled" | "fs.cache.enabled" | S3_MAPPING => {
                    if resolver.boolean(key, false)? {
                        return Err(self.error(key, "enables an unsupported capability"));
                    }
                    continue;
                }
                "iceberg.security" => {
                    if let Some(value) = resolver.value(key)?
                        && parse_enum(value, &["ALLOW_ALL"]).is_err()
                    {
                        return Err(self.error(key, "only supports ALLOW_ALL"));
                    }
                    continue;
                }
                _ => {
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
            };
            if consume {
                resolver.value(key)?;
            } else {
                not_applied.insert(key.clone(), RuntimeState::OtherRole);
            }
        }
        Ok(IcebergRoleInputs {
            role,
            handle: self.handle.clone(),
            kind,
            s3_enabled,
            oauth2,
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
        if self.proprietary {
            return Vec::new();
        }
        let rest_auth = self.properties.get(REST_SECURITY);
        let oauth2_literal = rest_auth
            .is_some_and(|entry| parse_enum(&entry.text, &["NONE", "OAUTH2"]) == Ok("OAUTH2"));
        let can_switch_type = self.has_template(CATALOG_TYPE);
        let can_switch_s3 = self.has_template(S3_ENABLED);
        let can_switch_auth = self.has_template(REST_SECURITY);
        let mut alternatives = Vec::new();
        for alternate_kind in [IcebergCatalogKind::Hive, IcebergCatalogKind::Rest] {
            if alternate_kind != kind && !can_switch_type {
                continue;
            }
            for alternate_s3 in [false, true] {
                if alternate_s3 != s3_enabled && !can_switch_s3 {
                    continue;
                }
                for alternate_oauth in [false, true] {
                    if alternate_kind == IcebergCatalogKind::Hive && alternate_oauth {
                        continue;
                    }
                    if alternate_kind == IcebergCatalogKind::Rest
                        && alternate_oauth != oauth2_literal
                        && !can_switch_auth
                    {
                        continue;
                    }
                    alternatives.push(profile_id(
                        role,
                        alternate_kind,
                        alternate_s3,
                        alternate_oauth,
                    ));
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

fn inactive_extension(
    key: &str,
    kind: IcebergCatalogKind,
    s3_enabled: bool,
) -> Option<&'static str> {
    match key {
        "hms.warehouse" if kind != IcebergCatalogKind::Hive => Some(CATALOG_TYPE),
        REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY
        | REST_SERVER_ROUTING_HEADERS_PROPERTY
        | PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY
            if kind != IcebergCatalogKind::Rest =>
        {
            Some(CATALOG_TYPE)
        }
        ICEBERG_METADATA_SCOPE_FILE
        | ICEBERG_DATA_SCOPE_FILE
        | "s3.session-token"
        | "s3.credential-source"
        | "s3.role-name"
        | STORAGE_PROTOCOL
        | OSS_CONDITIONAL_CREATE
            if !s3_enabled =>
        {
            Some(S3_ENABLED)
        }
        _ => None,
    }
}

fn profile_id(
    role: ClusterRole,
    kind: IcebergCatalogKind,
    s3_enabled: bool,
    oauth2: bool,
) -> String {
    let connector = match kind {
        IcebergCatalogKind::Rest if oauth2 => "rest-oauth2",
        IcebergCatalogKind::Rest => "rest",
        IcebergCatalogKind::Hive | IcebergCatalogKind::Hadoop => "hms",
    };
    let s3 = if s3_enabled { "-s3" } else { "" };
    let role = match role {
        ClusterRole::Fe => "coordinator",
        ClusterRole::Be => "worker",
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
