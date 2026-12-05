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
use novarocks_config_value::{parse_boolean, parse_enum};
use novarocks_connector_contract::{CatalogHandle, ConnectorInstanceId};
use novarocks_iceberg::catalog_config::{
    IcebergCatalogDefinitionValue, IcebergCatalogReference, IcebergCatalogTemplateSegment,
    IcebergEcsStorageScopes, IcebergRestCredentialOrigins, IcebergSensitiveTemplateSegment,
    PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY, REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY,
    REST_SERVER_ROUTING_HEADERS_PROPERTY, REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, static_iceberg_catalog_version,
};

use super::catalog_files::CatalogFiles;
use super::catalog_scope_files::{
    ICEBERG_DATA_SCOPE_FILE, ICEBERG_METADATA_SCOPE_FILE, prepare_iceberg_ecs_scopes,
};
use super::declarations::{DeclarationRegistry, Domain, KeyKind};
use super::properties;
use super::references::{ReferenceSegment, ReferenceShape, References};

mod local;
pub use local::IcebergRoleInputs;

const CONNECTOR_NAME: &str = "connector.name";
const CATALOG_TYPE: &str = "iceberg.catalog.type";
const S3_ENABLED: &str = "fs.s3.enabled";
const S3_PATH_STYLE: &str = "s3.path-style-access";
const STORAGE_PROTOCOL: &str = "s3.storage-protocol";
const OSS_CONDITIONAL_CREATE: &str = "s3.oss.conditional-create.enabled";
const REST_SECURITY: &str = "iceberg.rest-catalog.security";
const REST_SESSION: &str = "iceberg.rest-catalog.session";
const REST_VENDING: &str = "iceberg.rest-catalog.vended-credentials-enabled";
const OAUTH_REFRESH: &str = "iceberg.rest-catalog.oauth2.token-refresh-enabled";
const OAUTH_EXCHANGE: &str = "iceberg.rest-catalog.oauth2.token-exchange-enabled";

/// A frozen declaration retains the raw role inputs and the independently
/// comparable handle. It grants neither a local runtime nor credentials.
pub struct PreparedIcebergDeclaration {
    handle: CatalogHandle,
    proprietary: bool,
    properties: BTreeMap<String, DeclaredProperty>,
    ecs_scopes: Option<IcebergEcsStorageScopes>,
    credential_origins: IcebergRestCredentialOrigins,
}

impl PreparedIcebergDeclaration {
    pub fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub fn ecs_scopes(&self) -> Option<&IcebergEcsStorageScopes> {
        self.ecs_scopes.as_ref()
    }

    pub fn credential_origins(&self) -> &IcebergRestCredentialOrigins {
        &self.credential_origins
    }

    pub fn declares_property(&self, canonical_key: &str) -> bool {
        self.properties.contains_key(canonical_key)
    }
}

struct DeclaredProperty {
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
    name: ConnectorInstanceId,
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
    name: ConnectorInstanceId,
    files: &CatalogFiles,
    properties: BTreeMap<String, properties::RawProperty>,
) -> Result<PreparedIcebergDeclaration> {
    let (path, extension, proprietary) = match files {
        CatalogFiles::Trino {
            properties,
            extension,
        } => (properties.as_path(), extension.as_deref(), false),
        CatalogFiles::NovaRocks { properties } => (properties.as_path(), None, true),
    };
    let mut declared = read_definition(registry, path, properties, false, proprietary)?;
    if declared
        .get(CONNECTOR_NAME)
        .map(|entry| entry.text.as_str())
        != Some("iceberg")
    {
        bail!("{} requires literal connector.name=iceberg", path.display());
    }
    if let Some(extension) = extension {
        let properties = read_catalog_properties(extension)?;
        for (key, property) in read_definition(registry, extension, properties, true, false)? {
            insert_property(&mut declared, key, property)?;
        }
    }

    let scopes = match (
        declared.get(ICEBERG_METADATA_SCOPE_FILE),
        declared.get(ICEBERG_DATA_SCOPE_FILE),
    ) {
        (Some(metadata), Some(data)) => Some(prepare_iceberg_ecs_scopes(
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

    let version = freeze_version(&declared, proprietary, scopes.as_ref(), &origins)?;
    Ok(PreparedIcebergDeclaration {
        handle: CatalogHandle::new(name, version),
        proprietary,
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
    proprietary: bool,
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
        } else if proprietary
            && (spelling == "iceberg.catalog.warehouse" || is_storage_extension(&spelling))
        {
            (spelling.as_str(), private.unwrap_or(false))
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
    match key {
        "s3.session-token" => Some(true),
        key if is_storage_extension(key) => Some(false),
        "hms.warehouse"
        | REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY
        | REST_SERVER_ROUTING_HEADERS_PROPERTY
        | REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY
        | PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY => Some(false),
        _ => None,
    }
}

fn is_storage_extension(key: &str) -> bool {
    matches!(
        key,
        "s3.session-token"
            | "s3.credential-source"
            | "s3.role-name"
            | ICEBERG_METADATA_SCOPE_FILE
            | ICEBERG_DATA_SCOPE_FILE
            | STORAGE_PROTOCOL
            | OSS_CONDITIONAL_CREATE
    )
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
    let sensitive = matching.iter().any(|property| property.sensitive)
        || matches!(
            key,
            "s3.aws-access-key" | "iceberg.rest-catalog.oauth2.scope"
        );
    Ok((key, sensitive))
}

fn freeze_version(
    properties: &BTreeMap<String, DeclaredProperty>,
    proprietary: bool,
    scopes: Option<&IcebergEcsStorageScopes>,
    origins: &IcebergRestCredentialOrigins,
) -> Result<novarocks_connector_contract::CatalogVersion> {
    let mut definition = BTreeMap::new();
    for (key, property) in properties {
        if matches!(
            key.as_str(),
            ICEBERG_METADATA_SCOPE_FILE
                | ICEBERG_DATA_SCOPE_FILE
                | REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY
        ) {
            continue;
        }
        let value = definition_value(key, property, proprietary).with_context(|| {
            format!(
                "{}:{} property {key}",
                property.source.display(),
                property.line
            )
        })?;
        definition.insert(key.as_str(), value);
    }
    if proprietary && !definition.contains_key(CATALOG_TYPE) {
        bail!("NovaRocks Iceberg definitions require literal iceberg.catalog.type=hadoop");
    }
    definition
        .entry(CATALOG_TYPE)
        .or_insert(IcebergCatalogDefinitionValue::PublicLiteral(
            "HIVE_METASTORE",
        ));
    definition
        .entry(S3_ENABLED)
        .or_insert(IcebergCatalogDefinitionValue::PublicLiteral("false"));
    if matches!(
        definition.get(S3_ENABLED),
        Some(IcebergCatalogDefinitionValue::PublicLiteral("true"))
    ) {
        definition
            .entry(S3_PATH_STYLE)
            .or_insert(IcebergCatalogDefinitionValue::PublicLiteral("false"));
    }
    if matches!(
        definition.get(CATALOG_TYPE),
        Some(IcebergCatalogDefinitionValue::PublicLiteral("REST"))
    ) {
        for (key, value) in [
            (REST_SECURITY, "NONE"),
            (REST_SESSION, "NONE"),
            (REST_VENDING, "false"),
        ] {
            definition
                .entry(key)
                .or_insert(IcebergCatalogDefinitionValue::PublicLiteral(value));
        }
        if matches!(
            definition.get(REST_SECURITY),
            Some(IcebergCatalogDefinitionValue::PublicLiteral("OAUTH2"))
        ) {
            for key in [OAUTH_REFRESH, OAUTH_EXCHANGE] {
                definition
                    .entry(key)
                    .or_insert(IcebergCatalogDefinitionValue::PublicLiteral("true"));
            }
        }
    }
    Ok(static_iceberg_catalog_version(&definition, scopes, origins))
}

fn definition_value<'a>(
    key: &str,
    property: &'a DeclaredProperty,
    proprietary: bool,
) -> Result<IcebergCatalogDefinitionValue<'a>> {
    use IcebergCatalogDefinitionValue::*;
    let references = References::scan(&property.text);
    if references.shape() != ReferenceShape::Literal {
        if matches!(key, STORAGE_PROTOCOL | OSS_CONDITIONAL_CREATE) {
            bail!("requires a literal value shared by all roles");
        }
        if proprietary && key == CATALOG_TYPE {
            bail!("NovaRocks Iceberg definitions require literal iceberg.catalog.type=hadoop");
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
    let text = property.text.as_str();
    let canonical = match key {
        CATALOG_TYPE if proprietary => parse_enum(text, &["HADOOP"])
            .map_err(|_| anyhow::anyhow!("expected Hadoop catalog type"))?,
        CATALOG_TYPE => parse_enum(text, &["HIVE_METASTORE", "REST"])
            .map_err(|_| anyhow::anyhow!("unsupported Trino Iceberg catalog type"))?,
        REST_SECURITY => parse_enum(text, &["NONE", "OAUTH2"]).unwrap_or(text),
        REST_SESSION => parse_enum(text, &["NONE"]).unwrap_or(text),
        STORAGE_PROTOCOL => match text {
            "s3" | "oss" => text,
            _ => bail!("requires s3 or oss"),
        },
        OSS_CONDITIONAL_CREATE => match parse_boolean(text) {
            Ok(true) => "true",
            Ok(false) => "false",
            Err(_) => bail!("requires true or false"),
        },
        REST_VIEW_ENDPOINTS_ENABLED_PROPERTY | REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY => {
            match parse_boolean(text) {
                Ok(true) => "true",
                Ok(false) => "false",
                Err(_) => bail!("requires true or false"),
            }
        }
        S3_ENABLED
        | REST_VENDING
        | OAUTH_REFRESH
        | OAUTH_EXCHANGE
        | S3_PATH_STYLE
        | "iceberg.add-files-procedure.enabled" => match parse_boolean(text) {
            Ok(true) => "true",
            Ok(false) => "false",
            Err(_) => text,
        },
        _ => text,
    };
    Ok(PublicLiteral(canonical))
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_iceberg::catalog_config::IcebergCatalogKind;
    use novarocks_types::ClusterRole;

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
            &DeclarationRegistry::trino_484(&[])?,
            ConnectorInstanceId::try_from_canonical("lake")?,
            &CatalogFiles::Trino {
                properties: properties_path,
                extension,
            },
        )
    }

    #[test]
    fn storage_protocol_and_oss_create_declaration_are_bound_to_each_role() {
        use novarocks_fs::ObjectStoreProtocol;

        const REST: &str = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=http://catalog.example\n",
            "s3.endpoint=https://objects.example\n",
            "s3.region=cn-beijing\n",
        );
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
                ObjectStoreProtocol::Oss {
                    conditional_create: false,
                },
            ),
            (
                "qualified",
                Some("s3.storage-protocol=oss\ns3.oss.conditional-create.enabled=true\n"),
                ObjectStoreProtocol::Oss {
                    conditional_create: true,
                },
            ),
        ] {
            let declaration = prepare(root.path(), name, &public, ext).unwrap();
            if name != "default" {
                assert!(versions.insert(format!("{:?}", declaration.handle().version())));
            }
            for role in [ClusterRole::Fe, ClusterRole::Be] {
                let role = declaration
                    .resolve_role_inputs(&registry, role, None, |_| None)
                    .unwrap();
                assert_eq!(
                    role.prepare_storage().unwrap().unwrap().protocol(),
                    expected
                );
            }
        }

        for ext in [
            "s3.storage-protocol=swift\n",
            "s3.storage-protocol=oss\ns3.oss.conditional-create.enabled=maybe\n",
        ] {
            assert!(prepare(root.path(), "invalid", &public, Some(ext)).is_err());
        }
        let wrong_protocol = prepare(
            root.path(),
            "wrong-protocol",
            &public,
            Some("s3.storage-protocol=s3\ns3.oss.conditional-create.enabled=false\n"),
        )
        .unwrap();
        assert!(
            wrong_protocol
                .resolve_role_inputs(&registry, ClusterRole::Fe, None, |_| None)
                .unwrap()
                .prepare_storage()
                .is_err()
        );
        let disabled = prepare(
            root.path(),
            "disabled",
            &format!("{REST}fs.s3.enabled=false\n"),
            Some("s3.storage-protocol=oss\n"),
        )
        .unwrap();
        assert!(
            disabled
                .resolve_role_inputs(&registry, ClusterRole::Fe, None, |_| None)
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
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
        for role in [ClusterRole::Fe, ClusterRole::Be] {
            let inputs = declaration
                .resolve_role_inputs(&registry, role, None, |_| None)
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
    fn data_only_worker_does_not_resolve_rest_control_or_oauth_values() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
            .resolve_role_inputs(&registry, ClusterRole::Be, None, |_| {
                panic!("data-only worker read a REST secret")
            })
            .unwrap();
        assert!(worker.uses_oauth2());
        assert!(!worker.vends_credentials());
        assert!(worker.for_provider("iceberg.rest-catalog.uri").is_none());
        assert_eq!(
            worker.not_applied()["iceberg.rest-catalog.oauth2.credential"],
            RuntimeState::OtherRole
        );
        let mut lookups = Vec::new();
        let coordinator = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |key| {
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
            .for_provider("iceberg.rest-catalog.uri")
            .unwrap();
        assert_eq!(uri.value, "https://rest.example");
        assert!(uri.sensitive);
    }

    #[test]
    fn publication_evidence_budget_is_an_exact_fe_only_rest_extension() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
                .resolve_role_inputs(&registry, ClusterRole::Fe, None, |lookup| {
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
            .resolve_role_inputs(&registry, ClusterRole::Be, None, |_| {
                panic!("worker consumed FE budget")
            })
            .unwrap();
        assert_eq!(worker.not_applied()[key], RuntimeState::OtherRole);
    }

    #[test]
    fn local_profiles_select_only_their_own_conditional_keys() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
        let frontend = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |key| match key {
                "CATALOG" => Some("REST".into()),
                "REST_URI" => Some("https://rest.example".into()),
                _ => panic!("unused HMS input was looked up"),
            })
            .unwrap();
        assert_eq!(frontend.kind(), IcebergCatalogKind::Rest);
        assert_eq!(
            frontend.not_applied()["hms.warehouse"],
            RuntimeState::Unavailable
        );
        let backend = declaration
            .resolve_role_inputs(&registry, ClusterRole::Be, None, |key| {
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
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
        let key = "iceberg.rest-catalog.http-headers";
        let declaration = prepare(root.path(), "a", concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=https://rest.example\n",
            "iceberg.rest-catalog.http-headers=X-Public:literal,X-Private:\\u00e9${ENV:TOKEN}${ENV:TOKEN},X-Empty:${ENV:EMPTY}\n",
        ), None).unwrap();
        let mut lookups = Vec::new();
        let role = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |name| {
                lookups.push(name.to_owned());
                match name {
                    "TOKEN" => Some("中".into()),
                    "EMPTY" => Some("".into()),
                    _ => panic!("unexpected reference"),
                }
            })
            .unwrap();
        assert_eq!(lookups, ["TOKEN", "EMPTY"]);
        let headers = role.for_provider(key).unwrap();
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
    fn feeds_role_values_and_common_options_to_the_rest_provider() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
                "parquet.max-read-block-size=0B\n",
            ),
            Some("iceberg.rest.allowed-credential-origins=https://issuer.example\n"),
        )
        .unwrap();
        let fe = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |key| match key {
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
        assert_eq!(local.catalog.read.max_read_bytes, 0);

        let be = declaration
            .resolve_role_inputs(&registry, ClusterRole::Be, None, |_| {
                panic!("data-only BE resolved a REST input")
            })
            .unwrap();
        assert_eq!(fe.handle(), be.handle());
        let local = be.prepare_rest().unwrap().unwrap();
        assert!(local.access.oauth2().is_none());
        assert!(local.catalog.rest_uri.is_none());
    }

    #[test]
    fn default_hms_uses_only_the_coordinator_metastore_inputs() {
        let root = tempfile::tempdir().unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
        let declaration = prepare(
            root.path(),
            "a",
            concat!(
                "connector.name=iceberg\n",
                "hive.metastore.uri=${ENV:HMS}\n",
            ),
            Some("hms.warehouse=file:///warehouse\n"),
        )
        .unwrap();
        let fe = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |name| {
                assert_eq!(name, "HMS");
                Some("thrift://hms.example:9083".into())
            })
            .unwrap();
        let catalog = fe.prepare_hms_control().unwrap().unwrap();
        assert_eq!(catalog.hms_uris.as_deref(), Some("hms.example:9083"));
        assert_eq!(catalog.warehouse_uri, "file:///warehouse");
        let be = declaration
            .resolve_role_inputs(&registry, ClusterRole::Be, None, |_| {
                panic!("BE resolved a metastore input")
            })
            .unwrap();
        assert_eq!(be.handle(), fe.handle());
        assert!(be.prepare_hms_control().unwrap().is_none());
    }
}
