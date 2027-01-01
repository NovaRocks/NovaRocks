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

use std::collections::{BTreeMap, btree_map::Entry};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use novarocks_connector_types::{CatalogHandle, CatalogName};
use novarocks_iceberg::catalog_config::declarations::{
    self as iceberg, CATALOG_TYPE, CATALOG_TYPE_GUIDANCE, CONNECTOR_NAME, CatalogPropertySource,
    REST_SECURITY, S3_ENABLED, STORAGE_PROTOCOL,
};
use novarocks_iceberg::catalog_config::{
    EcsStorageScopes, IcebergCacheConfig, IcebergCachePolicy, IcebergCatalogDefinitionValue,
    IcebergCatalogReference, IcebergCatalogTemplateSegment, IcebergRestCredentialOrigins,
    IcebergSensitiveTemplateSegment, REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY,
    static_iceberg_catalog_version,
};

use super::catalog_files::CatalogFiles;
use super::catalog_scope_files::{DATA_SCOPE_FILE, METADATA_SCOPE_FILE, prepare_ecs_scopes};
use super::declarations::{DeclarationRegistry, Domain, KeyKind};
use super::properties;
use super::references::{ReferenceSegment, ReferenceShape, References};

mod local;
pub use local::IcebergRoleInputs;

/// A frozen declaration retains the raw role inputs and the independently
/// comparable handle. It grants neither a local runtime nor credentials.
pub struct PreparedIcebergDeclaration {
    handle: CatalogHandle,
    properties: BTreeMap<String, DeclaredProperty>,
    ecs_scopes: Option<EcsStorageScopes>,
    credential_origins: IcebergRestCredentialOrigins,
}

impl PreparedIcebergDeclaration {
    pub fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub fn ecs_scopes(&self) -> Option<&EcsStorageScopes> {
        self.ecs_scopes.as_ref()
    }

    pub fn credential_origins(&self) -> &IcebergRestCredentialOrigins {
        &self.credential_origins
    }

    pub(super) fn cache_config(
        &self,
        inputs: &IcebergRoleInputs,
        role: novarocks_cluster_types::ClusterRole,
        has_disk: bool,
    ) -> Result<(IcebergCacheConfig, IcebergCachePolicy)> {
        let config =
            IcebergCacheConfig::parse(|key| inputs.for_connector(key).map(|text| text.value))
                .map_err(anyhow::Error::msg)?;
        let policy = config.select(role, has_disk).map_err(|reason| {
            match self.properties.get(iceberg::FS_CACHE_ENABLED) {
                Some(entry) => {
                    anyhow::anyhow!("{}:{} {reason}", entry.source.display(), entry.line)
                }
                None => anyhow::Error::msg(reason),
            }
        })?;
        Ok((config, policy))
    }

    pub fn declares_property(&self, canonical_key: &str) -> bool {
        self.properties.contains_key(canonical_key)
    }
}

struct DeclaredProperty {
    spelling: String,
    text: String,
    sensitive: bool,
    source: PathBuf,
    line: usize,
}

/// Read the original Iceberg files before selecting a role profile or
/// querying environment values. The scope objects returned to the role
/// are also the input to its version calculation.
pub fn prepare_iceberg_catalog_definition(
    registry: &DeclarationRegistry,
    name: CatalogName,
    files: &CatalogFiles,
) -> Result<PreparedIcebergDeclaration> {
    prepare_iceberg_catalog_file(
        registry,
        name,
        files,
        read_catalog_properties(files.properties())?,
    )
}

pub(super) fn prepare_iceberg_catalog_file(
    registry: &DeclarationRegistry,
    name: CatalogName,
    files: &CatalogFiles,
    properties: BTreeMap<String, properties::RawProperty>,
) -> Result<PreparedIcebergDeclaration> {
    let (path, extension) = match files {
        CatalogFiles::Trino {
            properties,
            extension,
        } => (properties.as_path(), extension.as_deref()),
        CatalogFiles::NovaRocks { properties } => bail!(
            "{}: Iceberg catalogs require a Trino-format definition with iceberg.catalog.type=REST, GLUE or HIVE_METASTORE; see docs/guides/zh/user-guide/configuration/catalogs.md",
            properties.display()
        ),
    };
    let mut declared = read_definition(registry, path, properties, false)?;
    if !declared.contains_key(CATALOG_TYPE) {
        bail!(
            "{}: property {CATALOG_TYPE} {CATALOG_TYPE_GUIDANCE}",
            path.display()
        );
    }
    if declared
        .get(CONNECTOR_NAME)
        .map(|entry| entry.text.as_str())
        != Some("iceberg")
    {
        bail!("{} requires literal connector.name=iceberg", path.display());
    }
    if let Some(extension) = extension {
        let properties = read_catalog_properties(extension)?;
        for (key, property) in read_definition(registry, extension, properties, true)? {
            insert_property(&mut declared, key, property)?;
        }
    }

    let scopes = match (
        declared.get(METADATA_SCOPE_FILE),
        declared.get(DATA_SCOPE_FILE),
    ) {
        (Some(metadata), Some(data)) => Some(prepare_ecs_scopes(
            &metadata.source,
            &metadata.text,
            &data.text,
        )?),
        (Some(entry), None) | (None, Some(entry)) => {
            bail!(
                "{} requires both metadata and data scope files",
                entry.source.display()
            );
        }
        (None, None) => None,
    };
    let origins = declared
        .get(REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY)
        .map(|entry| {
            IcebergRestCredentialOrigins::parse(&entry.text).with_context(|| {
                format!(
                    "{}:{} property {REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY}",
                    entry.source.display(),
                    entry.line
                )
            })
        })
        .transpose()?
        .unwrap_or_default();

    let version = freeze_version(&declared, scopes.as_ref(), &origins)?;
    Ok(PreparedIcebergDeclaration {
        handle: CatalogHandle::new(name, version),
        properties: declared,
        ecs_scopes: scopes,
        credential_origins: origins,
    })
}

pub(super) fn read_catalog_properties(
    path: &Path,
) -> Result<BTreeMap<String, properties::RawProperty>> {
    let bytes = fs::read(path).with_context(|| format!("read catalog file {}", path.display()))?;
    properties::read(&bytes).map_err(|error| {
        anyhow::anyhow!("{}:{} invalid Java Properties", path.display(), error.line)
    })
}

fn read_definition(
    registry: &DeclarationRegistry,
    path: &Path,
    raw: BTreeMap<String, properties::RawProperty>,
    extension: bool,
) -> Result<BTreeMap<String, DeclaredProperty>> {
    let mut result = BTreeMap::new();
    for (spelling, property) in raw {
        let source = || format!("{}:{} property {spelling}", path.display(), property.line);
        let private = extension_key(&spelling);
        let (key, sensitive) = if extension {
            let Some(sensitive) = private else {
                bail!(
                    "{} is outside the NovaRocks catalog extension domain",
                    source()
                );
            };
            (spelling.as_str(), sensitive)
        } else {
            if private.is_some() {
                bail!("{} belongs in a NovaRocks catalog extension", source());
            }
            public_key(registry, &spelling).with_context(source)?
        };
        insert_property(
            &mut result,
            key.to_owned(),
            DeclaredProperty {
                spelling: spelling.clone(),
                text: String::from_utf8(property.value).with_context(|| {
                    format!("{}:{} invalid property text", path.display(), property.line)
                })?,
                sensitive,
                source: path.to_owned(),
                line: property.line,
            },
        )?;
    }
    Ok(result)
}

fn insert_property(
    declared: &mut BTreeMap<String, DeclaredProperty>,
    key: String,
    property: DeclaredProperty,
) -> Result<()> {
    match declared.entry(key) {
        Entry::Vacant(slot) => {
            slot.insert(property);
            Ok(())
        }
        Entry::Occupied(slot) => bail!(
            "{}:{} property {} has another declaration at {}:{}",
            property.source.display(),
            property.line,
            slot.key(),
            slot.get().source.display(),
            slot.get().line,
        ),
    }
}

fn extension_key(key: &str) -> Option<bool> {
    (iceberg::source(key) == Some(CatalogPropertySource::Extension)).then(|| {
        iceberg::declaration(key)
            .expect("Iceberg extension has a declaration")
            .sensitive
    })
}

fn public_key<'a>(registry: &'a DeclarationRegistry, spelling: &'a str) -> Result<(&'a str, bool)> {
    let matching: Vec<_> = registry
        .upstream
        .keys_for(Domain::Catalog, spelling)
        .collect();
    let mut usable = matching.iter().filter(|key| key.kind != KeyKind::Defunct);
    let Some(first) = usable.next() else {
        if matching.is_empty() {
            bail!("unknown Trino catalog property");
        }
        bail!("defunct Trino catalog property");
    };
    let key = first.canonical.as_deref().unwrap_or(spelling);
    if first.legacy_setter.is_some()
        || usable.any(|other| {
            other.canonical.as_deref().unwrap_or(spelling) != key || other.legacy_setter.is_some()
        })
    {
        bail!("legacy Trino property has no unambiguous equivalent");
    }
    let sensitive = registry.catalog_declaration("iceberg", key).map_or_else(
        || matching.iter().any(|property| property.sensitive),
        |entry| entry.sensitive,
    );
    Ok((key, sensitive))
}

fn freeze_version(
    properties: &BTreeMap<String, DeclaredProperty>,
    scopes: Option<&EcsStorageScopes>,
    origins: &IcebergRestCredentialOrigins,
) -> Result<novarocks_connector_types::CatalogVersion> {
    let mut definition = BTreeMap::new();
    for (key, property) in properties {
        if matches!(
            key.as_str(),
            METADATA_SCOPE_FILE | DATA_SCOPE_FILE | REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY
        ) {
            continue;
        }
        let value = definition_value(key, property).with_context(|| {
            format!(
                "{}:{} property {key}",
                property.source.display(),
                property.line
            )
        })?;
        definition.insert(key.as_str(), value);
    }
    let kind = match definition.get(CATALOG_TYPE) {
        Some(IcebergCatalogDefinitionValue::PublicLiteral(kind)) => {
            Some(iceberg::catalog_kind(Some(kind))?)
        }
        None => Some(iceberg::catalog_kind(None)?),
        _ => None,
    };
    let s3_enabled = matches!(
        definition.get(S3_ENABLED),
        Some(IcebergCatalogDefinitionValue::PublicLiteral("true"))
    );
    let security = match definition.get(REST_SECURITY) {
        Some(IcebergCatalogDefinitionValue::PublicLiteral(value)) => iceberg::rest_security(value)?,
        _ => iceberg::RestSecurity::None,
    };
    for (key, value) in iceberg::digest_defaults(kind, s3_enabled, security) {
        definition
            .entry(key)
            .or_insert(IcebergCatalogDefinitionValue::PublicLiteral(value));
    }
    Ok(static_iceberg_catalog_version(&definition, scopes, origins))
}

fn definition_value<'a>(
    key: &str,
    property: &'a DeclaredProperty,
) -> Result<IcebergCatalogDefinitionValue<'a>> {
    use IcebergCatalogDefinitionValue::*;
    let references = References::scan(&property.text);
    if references.shape() != ReferenceShape::Literal {
        if key == STORAGE_PROTOCOL {
            bail!("requires a literal value shared by all roles");
        }
        if property.sensitive {
            return Ok(SensitiveTemplate(
                references
                    .segments()
                    .map(|segment| match segment {
                        ReferenceSegment::Literal(_) => IcebergSensitiveTemplateSegment::Literal,
                        ReferenceSegment::Reference { namespace, key } => {
                            IcebergSensitiveTemplateSegment::Reference(IcebergCatalogReference {
                                namespace,
                                key,
                            })
                        }
                    })
                    .collect(),
            ));
        }
        return Ok(PublicTemplate(
            references
                .segments()
                .map(|segment| match segment {
                    ReferenceSegment::Literal(text) => IcebergCatalogTemplateSegment::Literal(text),
                    ReferenceSegment::Reference { namespace, key } => {
                        IcebergCatalogTemplateSegment::Reference(IcebergCatalogReference {
                            namespace,
                            key,
                        })
                    }
                })
                .collect(),
        ));
    }
    if property.sensitive {
        return Ok(SensitiveLiteral);
    }
    let canonical = iceberg::normalize_definition_literal(key, &property.text)?;
    Ok(PublicLiteral(canonical))
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_cluster_types::ClusterRole;
    use novarocks_config_value::parse_boolean;
    use novarocks_iceberg::catalog_config::{
        IcebergCatalogKind, PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY,
        REST_VIEW_ENDPOINTS_ENABLED_PROPERTY, REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
    };

    use crate::deployment_config::RuntimeState;

    fn prepare(
        root: &Path,
        catalog: &str,
        properties: &str,
        extension: Option<&str>,
    ) -> Result<PreparedIcebergDeclaration> {
        let properties_path = root.join(format!("{catalog}.properties"));
        fs::write(&properties_path, properties)?;
        let extension = extension
            .map(|text| {
                let path = root.join(format!("{catalog}-extension.properties"));
                fs::write(&path, text).map(|()| path)
            })
            .transpose()?;
        prepare_iceberg_catalog_definition(
            DeclarationRegistry::trino_484()?,
            CatalogName::try_from_canonical("lake")?,
            &CatalogFiles::Trino {
                properties: properties_path,
                extension,
            },
        )
    }

    #[test]
    fn storage_protocol_is_bound_to_each_role() {
        use novarocks_fs::ObjectStoreProtocol;

        const REST: &str = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=http://catalog.example\n",
            "s3.endpoint=https://objects.example\n",
            "s3.region=cn-beijing\n",
        );
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let public = format!("{REST}fs.s3.enabled=true\n");
        let mut versions = std::collections::BTreeSet::new();
        for (name, ext, expected) in [
            ("default", None, ObjectStoreProtocol::S3),
            (
                "s3",
                Some("s3.storage-protocol=s3\n"),
                ObjectStoreProtocol::S3,
            ),
            (
                "oss",
                Some("s3.storage-protocol=oss\n"),
                ObjectStoreProtocol::Oss,
            ),
        ] {
            let declaration = prepare(root.path(), name, &public, ext).unwrap();
            if name != "default" {
                assert!(versions.insert(format!("{:?}", declaration.handle().version())));
            }
            for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
                let role = declaration
                    .resolve_role_inputs(registry, role, None, |_| None)
                    .unwrap();
                assert_eq!(
                    role.prepare_storage().unwrap().unwrap().protocol(),
                    expected
                );
            }
        }

        for ext in [
            "s3.storage-protocol=swift\n",
            "s3.oss.conditional-create.enabled=true\n",
        ] {
            assert!(prepare(root.path(), "invalid", &public, Some(ext)).is_err());
        }
        let disabled = prepare(
            root.path(),
            "disabled",
            &format!("{REST}fs.s3.enabled=false\n"),
            Some("s3.storage-protocol=oss\n"),
        )
        .unwrap();
        assert!(
            disabled
                .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |_| None)
                .is_err()
        );
    }

    #[test]
    fn rest_view_capability_files_bind_roles_and_freeze_each_declaration() {
        let root = tempfile::tempdir().unwrap();
        let base = "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=https://catalog.invalid\n";
        let public = |value| format!("{base}{REST_VIEW_ENDPOINTS_ENABLED_PROPERTY}={value}\n");
        let local = |value| format!("{REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY}={value}\n");
        let read = |name, views, storage| {
            prepare(root.path(), name, &public(views), Some(&local(storage))).unwrap()
        };
        let declaration = read("first", "TRUE", "true");
        assert_eq!(
            declaration.handle(),
            read("replica", "true", "TRUE").handle()
        );
        assert_ne!(
            declaration.handle(),
            read("endpoints", "false", "true").handle()
        );
        assert_ne!(
            declaration.handle(),
            read("storage", "true", "false").handle()
        );
        let registry = DeclarationRegistry::trino_484().unwrap();
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let inputs = declaration
                .resolve_role_inputs(registry, role, None, |_| None)
                .unwrap();
            assert_eq!(inputs.handle(), declaration.handle());
            let catalog = inputs.prepare_rest().unwrap().unwrap().catalog;
            for key in [
                REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
                REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
            ] {
                let value = catalog
                    .properties
                    .iter()
                    .find(|(property, _)| property == key)
                    .unwrap();
                assert_eq!(parse_boolean(&value.1), Ok(true));
            }
        }
        let misplaced = format!("{base}{}", local("true"));
        assert!(
            format!(
                "{:#}",
                prepare(root.path(), "wrong-public", &misplaced, None)
                    .err()
                    .unwrap()
            )
            .contains("belongs in a NovaRocks catalog extension")
        );
        let public_extension = format!("{REST_VIEW_ENDPOINTS_ENABLED_PROPERTY}=true\n");
        assert!(
            prepare(
                root.path(),
                "wrong-extension",
                base,
                Some(&public_extension)
            )
            .is_err()
        );
        for (public, extension, key) in [
            (
                public("yes"),
                local("true"),
                REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
            ),
            (
                public("true"),
                local("1"),
                REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
            ),
        ] {
            let error = prepare(root.path(), "malformed", &public, Some(&extension))
                .err()
                .unwrap();
            assert!(format!("{error:#}").contains(key));
            assert!(format!("{error:#}").contains("requires true or false"));
        }
    }

    #[test]
    fn freezes_last_decoded_values_without_paths_or_secret_literals() {
        let root = tempfile::tempdir().unwrap();
        let a = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=rest\n",
                "iceberg.rest-catalog.uri=http://discarded.invalid\n",
                "iceberg.rest-catalog.uri=https://actual.invalid\n",
                "fs.native-s3.enabled=TRUE\n",
                "s3.aws-access-key=short\n",
                "s3.aws-secret-key=short\n",
                "s3.external-id=first-tenant\n",
            ),
            None,
        )
        .unwrap();
        let b = prepare(
            root.path(),
            "b",
            concat!(
                "iceberg.rest-catalog.security=NONE\n",
                "iceberg.rest-catalog.uri=https://actual.invalid\n",
                "s3.aws-secret-key=longer-than-before\n",
                "s3.auth-type=DEFAULT\n",
                "s3.role-session-name=trino-filesystem\n",
                "s3.external-id=second-tenant\n",
                "s3.aws-access-key=different-access-key\n",
                "fs.s3.enabled=true\n",
                "s3.path-style-access=false\n",
                "iceberg.catalog.type=REST\n",
                "connector.name=iceberg\n",
            ),
            None,
        )
        .unwrap();
        assert_eq!(a.handle(), b.handle());
        assert!(a.declares_property("fs.s3.enabled"));
        assert!(!a.declares_property("fs.native-s3.enabled"));
    }

    #[test]
    fn templates_keep_conditionals_and_reference_identity_without_expansion() {
        let root = tempfile::tempdir().unwrap();
        let base = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=${ENV:TYPE}\n",
            "iceberg.rest-catalog.security=${ENV:AUTH}\n",
            "hive.metastore.uri=thrift://${ENV:HMS}:9083\n",
            "iceberg.rest-catalog.oauth2.token=",
        );
        let first = prepare(
            root.path(),
            "a",
            &format!("{base}red-${{ENV:TOKEN}}-long-fragment\n"),
            None,
        )
        .unwrap();
        let changed_literal = prepare(
            root.path(),
            "b",
            &format!("{base}blue-${{env:TOKEN}}-z\n"),
            None,
        )
        .unwrap();
        let changed_key = prepare(
            root.path(),
            "c",
            &format!("{base}red-${{ENV:OTHER}}-z\n"),
            None,
        )
        .unwrap();
        let removed_conditional = prepare(
            root.path(),
            "d",
            &format!(
                "{}red-${{ENV:TOKEN}}-z\n",
                base.replace("hive.metastore.uri=thrift://${ENV:HMS}:9083\n", "",)
            ),
            None,
        )
        .unwrap();
        assert_eq!(first.handle(), changed_literal.handle());
        assert_ne!(first.handle(), changed_key.handle());
        assert_ne!(first.handle(), removed_conditional.handle());
    }

    #[test]
    fn hashes_scope_contents_and_canonical_origins() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        fs::write(dir.join("meta"), br#"["s3://warehouse/meta/"]"#).unwrap();
        fs::write(dir.join("data"), br#"["s3://warehouse/data/"]"#).unwrap();
        fs::copy(dir.join("meta"), dir.join("other-meta")).unwrap();
        let properties = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=REST\n",
            "iceberg.rest-catalog.uri=https://catalog.example\n",
        );
        let first = prepare(
            dir,
            "a",
            properties,
            Some(concat!(
                "s3.metadata.scope-prefixes-file=meta\n",
                "s3.data.scope-prefixes-file=data\n",
                "iceberg.rest.allowed-credential-origins=https://Credentials.example:443/\n",
            )),
        )
        .unwrap();
        let aliases = concat!(
            "s3.metadata.scope-prefixes-file=other-meta\n",
            "s3.data.scope-prefixes-file=data\n",
            "iceberg.rest.allowed-credential-origins=https://credentials.example\n",
        );
        let second = prepare(dir, "b", properties, Some(aliases)).unwrap();
        assert_eq!(first.handle(), second.handle());
        let different_origin = prepare(
            dir,
            "c",
            properties,
            Some(&aliases.replace(
                "https://credentials.example",
                "https://credentials.example:8443",
            )),
        )
        .unwrap();
        assert_ne!(first.handle(), different_origin.handle());
        fs::write(dir.join("data"), br#"["s3://warehouse/other/"]"#).unwrap();
        let third = prepare(dir, "d", properties, Some(aliases)).unwrap();
        assert_ne!(first.handle(), third.handle());
        assert_eq!(first.ecs_scopes().unwrap(), second.ecs_scopes().unwrap());
        assert_ne!(first.ecs_scopes().unwrap(), third.ecs_scopes().unwrap());
    }

    #[test]
    fn rejects_alias_conflicts_and_use_of_the_wrong_file_domain() {
        let root = tempfile::tempdir().unwrap();
        let base = "connector.name=iceberg\niceberg.catalog.type=REST\n";
        assert!(
            prepare(
                root.path(),
                "a",
                &format!("{base}fs.s3.enabled=true\nfs.native-s3.enabled=true\n",),
                None
            )
            .is_err()
        );
        assert!(prepare(root.path(), "b", base, Some("fs.s3.enabled=true\n")).is_err());
        assert!(
            prepare(
                root.path(),
                "c",
                &format!("{base}s3.session-token=private-token\n",),
                None
            )
            .is_err()
        );
    }

    #[test]
    fn signed_rest_profiles_resolve_signing_only_on_the_catalog_client() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let base = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.security=SIGV4\n",
            "iceberg.rest-catalog.uri=https://glue.us-east-1.amazonaws.com/iceberg\n",
            "fs.s3.enabled=true\n",
            "s3.region=us-east-1\n",
        );
        let defaults = prepare(root.path(), "a", base, None).unwrap();
        let explicit = prepare(root.path(), "b", &format!(
            "{base}iceberg.rest-catalog.max-retries=5\niceberg.rest-catalog.signing-name=execute-api\niceberg.rest-catalog.server-assigned-table-location-enabled=false\n"
        ), None).unwrap();
        assert_eq!(explicit.handle(), defaults.handle());
        let glue = prepare(root.path(), "c", &format!(
            "{base}iceberg.rest-catalog.signing-name=glue\niceberg.rest-catalog.max-retries=1\niceberg.rest-catalog.server-assigned-table-location-enabled=true\n"
        ), None).unwrap();
        assert_ne!(glue.handle(), defaults.handle());
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let local = glue
                .resolve_role_inputs(registry, role, None, |_| None)
                .unwrap();
            assert_eq!(local.handle(), glue.handle());
            assert!(!local.uses_oauth2());
            assert_eq!(
                local
                    .for_connector("iceberg.rest-catalog.signing-name")
                    .is_some(),
                role == ClusterRole::Coordinator
            );
            assert!(local.prepare_rest().unwrap().is_some());
        }
    }

    #[test]
    fn data_only_worker_does_not_resolve_rest_control_or_oauth_values() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=rest\n",
                "iceberg.rest-catalog.security=OAuth2\n",
                "iceberg.rest-catalog.uri=${ENV:URI}\n",
                "iceberg.rest-catalog.oauth2.credential=${ENV:CREDENTIAL}\n",
            ),
            None,
        )
        .unwrap();
        let worker = declaration
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |_| {
                panic!("data-only worker read a REST secret")
            })
            .unwrap();
        assert!(worker.uses_oauth2());
        assert!(!worker.vends_credentials());
        assert!(worker.for_connector("iceberg.rest-catalog.uri").is_none());
        assert_eq!(
            worker.not_applied()["iceberg.rest-catalog.oauth2.credential"],
            RuntimeState::OtherRole
        );
        let mut lookups = Vec::new();
        let coordinator = declaration
            .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |key| {
                lookups.push(key.to_owned());
                match key {
                    "URI" => Some("https://rest.example".into()),
                    "CREDENTIAL" => Some("token".into()),
                    _ => panic!("unexpected reference"),
                }
            })
            .unwrap();
        assert_eq!(lookups, ["CREDENTIAL", "URI"]);
        let uri = coordinator
            .for_connector("iceberg.rest-catalog.uri")
            .unwrap();
        assert_eq!(uri.value, "https://rest.example");
        assert!(uri.sensitive);
    }

    #[test]
    fn publication_evidence_budget_is_an_exact_fe_only_rest_extension() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let public = "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=https://rest.example\n";
        let key = PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY;
        let first = prepare(root.path(), "first", public, Some(&format!("{key}=500\n"))).unwrap();
        let second = prepare(
            root.path(),
            "second",
            public,
            Some(&format!("{key}=30000\n")),
        )
        .unwrap();
        assert_ne!(first.handle(), second.handle());
        assert!(
            prepare(
                root.path(),
                "wrong-file",
                &format!("{public}{key}=500\n"),
                None
            )
            .is_err()
        );

        let templated = format!("{key}=${{ENV:PUBLICATION_MS}}\n");
        let declaration = prepare(root.path(), "local-limit", public, Some(&templated)).unwrap();
        let fe = |value: &str| {
            declaration
                .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |lookup| {
                    assert_eq!(lookup, "PUBLICATION_MS");
                    Some(value.into())
                })
                .unwrap()
        };
        let settings = fe("500").prepare_rest().unwrap().unwrap();
        assert!(
            settings
                .catalog
                .properties
                .iter()
                .any(|(name, value)| name == key && value == "500")
        );
        assert!(
            fe("0")
                .prepare_rest()
                .err()
                .unwrap()
                .to_string()
                .contains(key)
        );
        let worker = declaration
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |_| {
                panic!("worker consumed FE budget")
            })
            .unwrap();
        assert_eq!(worker.not_applied()[key], RuntimeState::OtherRole);
    }

    #[test]
    fn authorization_source_is_not_an_execution_input_or_a_rule_body_digest() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = |mode: &str| {
            let properties = format!(
                concat!(
                    "connector.name=iceberg\niceberg.catalog.type=REST\n",
                    "iceberg.rest-catalog.uri=https://rest.invalid\n",
                    "iceberg.security={}\nsecurity.config-file=rules.json\n",
                    "security.json-pointer=/policy\nsecurity.refresh-period=1ms\n",
                ),
                mode
            );
            prepare(root.path(), "ice", &properties, None).unwrap()
        };
        let a = declaration("FILE");
        fs::write(
            root.path().join("rules.json"),
            r#"{"policy":{"tables":[]}}"#,
        )
        .unwrap();
        let b = declaration("file");
        assert_eq!(a.handle(), b.handle());
        let worker = b
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |_| {
                panic!("unexpected lookup")
            })
            .unwrap();
        for key in iceberg::FILE_SECURITY_KEYS {
            assert_eq!(worker.not_applied()[*key], RuntimeState::OtherRole);
            assert!(worker.for_connector(key).is_none());
        }
    }

    #[test]
    fn local_profiles_select_only_their_own_conditional_keys() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=${ENV:CATALOG}\n",
                "iceberg.rest-catalog.uri=${ENV:REST_URI}\n",
                "hive.metastore.uri=${ENV:HMS_URI}\n",
            ),
            Some("hms.warehouse=${ENV:HMS_WAREHOUSE}\n"),
        )
        .unwrap();
        let coordinator = declaration
            .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |key| match key {
                "CATALOG" => Some("REST".into()),
                "REST_URI" => Some("https://rest.example".into()),
                _ => panic!("unused HMS input was looked up"),
            })
            .unwrap();
        assert_eq!(coordinator.kind(), IcebergCatalogKind::Rest);
        assert_eq!(
            coordinator.not_applied()["hms.warehouse"],
            RuntimeState::Unavailable
        );
        let backend = declaration
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |key| {
                assert_eq!(key, "CATALOG");
                Some("hive_metastore".into())
            })
            .unwrap();
        assert_eq!(backend.kind(), IcebergCatalogKind::Hive);
        assert_eq!(
            backend.not_applied()["hive.metastore.uri"],
            RuntimeState::OtherRole
        );
        assert_eq!(
            backend.not_applied()["iceberg.rest-catalog.uri"],
            RuntimeState::Unavailable
        );
    }

    #[test]
    fn resolves_each_reused_reference_once_and_records_exact_header_spans() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let key = "iceberg.rest-catalog.http-headers";
        let declaration = prepare(root.path(), "a", concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=https://rest.example\n",
            "iceberg.rest-catalog.http-headers=X-Public:literal,X-Private:\\u00e9${ENV:TOKEN}${ENV:TOKEN},X-Empty:${ENV:EMPTY}\n",
        ), None).unwrap();
        let mut lookups = Vec::new();
        let role = declaration
            .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |name| {
                lookups.push(name.to_owned());
                match name {
                    "TOKEN" => Some("中".into()),
                    "EMPTY" => Some("".into()),
                    _ => panic!("unexpected reference"),
                }
            })
            .unwrap();
        assert_eq!(lookups, ["TOKEN", "EMPTY"]);
        let headers = role.for_connector(key).unwrap();
        assert!(headers.sensitive);
        assert_eq!(headers.value, "X-Public:literal,X-Private:é中中,X-Empty:");
        assert_eq!(
            role.private_ranges(key)
                .iter()
                .map(|span| &headers.value[span.clone()])
                .collect::<Vec<_>>(),
            ["中", "中", ""]
        );
        assert_eq!(role.private_ranges(key)[2].start, headers.value.len());
    }

    #[test]
    fn configuration_report_and_digest_redact_literal_rest_headers() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let input = |header: &str| {
            format!(
                "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=https://rest.example\niceberg.rest-catalog.http-headers=X-Test:{header}\n"
            )
        };
        let before = prepare(root.path(), "a", &input("cfg3g-header-canary-first"), None).unwrap();
        let after = prepare(
            root.path(),
            "b",
            &input("cfg3g-header-canary-changed"),
            None,
        )
        .unwrap();
        assert_eq!(before.handle().version(), after.handle().version());

        let role = before
            .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |_| {
                panic!("Literal headers do not resolve environment values")
            })
            .unwrap();
        let key = iceberg::REST_HTTP_HEADERS;
        assert_eq!(
            role.for_connector(key).unwrap().value,
            "X-Test:cfg3g-header-canary-first"
        );
        assert!(role.private_ranges(key).is_empty());
        let report =
            before.configuration_report(registry, &role, &root.path().join("a.properties"));
        let row = report
            .iter()
            .find(|row| row.property.property == key)
            .unwrap();
        assert!(row.sensitive);
        assert_eq!(row.property.runtime, RuntimeState::Redacted);
        assert!(!format!("{report:?}").contains("cfg3g-header-canary"));
    }

    #[test]
    fn feeds_role_values_and_common_options_to_the_rest_connector() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=REST\n",
                "iceberg.rest-catalog.uri=${ENV:URI}\n",
                "iceberg.rest-catalog.security=OAuth2\n",
                "iceberg.rest-catalog.oauth2.credential=${ENV:SECRET}\n",
                "iceberg.rest-catalog.oauth2.token-refresh-enabled=false\n",
                "iceberg.max-partitions-per-writer=16385\n",
                "iceberg.materialized-views.refresh-snapshot-retention-period=500us\n",
                "iceberg.materialized-views.refresh-max-snapshots-to-expire=7\n",
                "iceberg.planning-threads=7\n",
                "iceberg.split-manager-threads=0\n",
                "parquet.max-read-block-size=0B\n",
            ),
            Some("iceberg.rest.allowed-credential-origins=https://issuer.example\n"),
        )
        .unwrap();
        let fe = declaration
            .resolve_role_inputs(registry, ClusterRole::Coordinator, None, |key| match key {
                "URI" => Some("https://rest.example".into()),
                "SECRET" => Some("private-token".into()),
                _ => panic!("unexpected configuration lookup"),
            })
            .unwrap();
        assert_eq!(fe.handle(), declaration.handle());
        let local = fe.prepare_rest().unwrap().unwrap();
        assert!(local.access.uri_is_private());
        assert!(local.access.oauth2().is_some());
        assert_eq!(local.catalog.write.max_partitions_per_writer(), 16385);
        assert_eq!(local.catalog.maintenance.refresh_snapshot_retention_ms, 1);
        assert_eq!(local.catalog.maintenance.refresh_max_snapshots_to_expire, 7);
        let report =
            declaration.configuration_report(registry, &fe, &root.path().join("a.properties"));
        for key in [
            "iceberg.materialized-views.refresh-snapshot-retention-period",
            "iceberg.materialized-views.refresh-max-snapshots-to-expire",
        ] {
            assert!(report.iter().any(|row| row.property.property == key));
        }
        assert_eq!(local.catalog.manifest_reads.planning, 7);
        assert_eq!(local.catalog.manifest_reads.split_manager, 0);
        assert_eq!(local.catalog.read.max_read_bytes, 0);

        let be = declaration
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |_| {
                panic!("data-only BE resolved a REST input")
            })
            .unwrap();
        assert_eq!(fe.handle(), be.handle());
        let local = be.prepare_rest().unwrap().unwrap();
        assert!(local.access.oauth2().is_none());
        assert!(local.catalog.rest_uri.is_none());
    }

    #[test]
    fn hms_uses_only_the_coordinator_metastore_inputs() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=HIVE_METASTORE\n",
                "hive.metastore.uri=${ENV:HMS}\nhive.metastore.username=${ENV:FIXED_USER}\nhive.metastore.thrift.catalog-name=east\n",
            ),
            Some("hms.warehouse=file:///warehouse\n"),
        )
        .unwrap();
        let fe = declaration
            .resolve_role_inputs(
                registry,
                ClusterRole::Coordinator,
                None,
                |name| match name {
                    "HMS" => Some("thrift://hms.example:9083,thrift://secondary:9083".into()),
                    "FIXED_USER" => Some("accounting_reader".into()),
                    _ => panic!("Unexpected variable"),
                },
            )
            .unwrap();
        let catalog = fe.prepare_hms_control().unwrap().unwrap();
        assert_eq!(
            catalog.kind,
            novarocks_iceberg::catalog_config::IcebergCatalogKind::Hive
        );
        assert_eq!(catalog.warehouse_uri, "file:///warehouse");
        assert!(!format!("{catalog:?}").contains("accounting_reader"));
        let be = declaration
            .resolve_role_inputs(registry, ClusterRole::Worker, None, |_| {
                panic!("BE resolved a metastore input")
            })
            .unwrap();
        assert_eq!(be.handle(), fe.handle());
        assert!(be.prepare_hms_control().unwrap().is_none());
    }
}
