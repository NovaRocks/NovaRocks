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

use std::collections::BTreeMap;

use novarocks_connector_types::CatalogVersion;
use novarocks_fs::AliyunEcsStorageScope;
use novarocks_scalar_types::CanonicalFactWriter;
use sha2::{Digest, Sha256};

use super::declarations::{REST_SESSION_TIMEOUT, session_timeout_ms};
use super::{IcebergEcsStorageScopes, IcebergRestCredentialOrigins};

/// An unexpanded reference as it appears in a deployment declaration.
pub struct IcebergCatalogReference<'a> {
    pub namespace: &'a str,
    pub key: &'a str,
}

pub enum IcebergCatalogTemplateSegment<'a> {
    Literal(&'a str),
    Reference(IcebergCatalogReference<'a>),
}

/// Sensitive literal segments retain their position without retaining bytes.
pub enum IcebergSensitiveTemplateSegment<'a> {
    Literal,
    Reference(IcebergCatalogReference<'a>),
}

/// A canonical property before role selection and environment expansion.
/// Callers supply canonical keys and owner-normalized public literals.
pub enum IcebergCatalogDefinitionValue<'a> {
    PublicLiteral(&'a str),
    PublicTemplate(Vec<IcebergCatalogTemplateSegment<'a>>),
    SensitiveLiteral,
    SensitiveTemplate(Vec<IcebergSensitiveTemplateSegment<'a>>),
}

/// Version the whole declaration independently of the role's effective profile.
/// The scope inputs are the same validated values the role uses for authorization.
pub fn static_iceberg_catalog_version(
    properties: &BTreeMap<&str, IcebergCatalogDefinitionValue<'_>>,
    ecs_scopes: Option<&IcebergEcsStorageScopes>,
    credential_origins: &IcebergRestCredentialOrigins,
) -> CatalogVersion {
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.iceberg", 1);
    fact.sequence(properties.len());
    for (key, value) in properties {
        fact.text(key);
        match value {
            IcebergCatalogDefinitionValue::PublicLiteral(literal) => {
                fact.u32(0);
                // Trino converts this duration to milliseconds before passing it to Iceberg.
                if matches!(
                    *key,
                    REST_SESSION_TIMEOUT
                        | super::declarations::REST_CACHE_TTL
                        | super::declarations::REST_CONNECT
                        | super::declarations::REST_SOCKET
                ) && let Some(ms) = session_timeout_ms(literal)
                {
                    fact.text(&format!("{ms}ms"));
                } else {
                    fact.text(literal);
                }
            }
            IcebergCatalogDefinitionValue::PublicTemplate(segments) => {
                fact.u32(1);
                fact.sequence(segments.len());
                for segment in segments {
                    match segment {
                        IcebergCatalogTemplateSegment::Literal(literal) => {
                            fact.u32(0);
                            fact.text(literal);
                        }
                        IcebergCatalogTemplateSegment::Reference(reference) => {
                            write_reference(&mut fact, reference);
                        }
                    }
                }
            }
            IcebergCatalogDefinitionValue::SensitiveLiteral => {
                fact.u32(2);
            }
            IcebergCatalogDefinitionValue::SensitiveTemplate(segments) => {
                fact.u32(3);
                fact.sequence(segments.len());
                for segment in segments {
                    match segment {
                        IcebergSensitiveTemplateSegment::Literal => fact.u32(0),
                        IcebergSensitiveTemplateSegment::Reference(reference) => {
                            write_reference(&mut fact, reference);
                        }
                    }
                }
            }
        }
    }

    fact.boolean(ecs_scopes.is_some());
    if let Some(scopes) = ecs_scopes {
        write_scope(&mut fact, &scopes.metadata);
        write_scope(&mut fact, &scopes.data);
    }
    fact.sequence(credential_origins.iter().count());
    for origin in credential_origins.iter() {
        fact.text(origin.as_str());
    }
    CatalogVersion::from_bytes(Sha256::digest(fact.finish()).into())
}

fn write_reference(fact: &mut CanonicalFactWriter, reference: &IcebergCatalogReference<'_>) {
    fact.u32(1);
    fact.text(&reference.namespace.to_ascii_lowercase());
    fact.text(reference.key);
}

fn write_scope(fact: &mut CanonicalFactWriter, scope: &AliyunEcsStorageScope) {
    fact.sequence(scope.prefixes().len());
    for prefix in scope.prefixes() {
        fact.text(prefix.as_str());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unexpanded_templates_preserve_reference_identity_and_segment_order() {
        use IcebergCatalogDefinitionValue::{PublicLiteral, PublicTemplate, SensitiveLiteral};
        use IcebergCatalogTemplateSegment::{Literal, Reference};

        let version = |namespace, key, reverse| {
            let mut segments = vec![
                Literal("https://"),
                Reference(IcebergCatalogReference { namespace, key }),
            ];
            if reverse {
                segments.reverse();
            }
            static_iceberg_catalog_version(
                &BTreeMap::from([
                    ("iceberg.rest-catalog.uri", PublicTemplate(segments)),
                    ("iceberg.rest-catalog.oauth2.token", SensitiveLiteral),
                    ("connector.name", PublicLiteral("iceberg")),
                ]),
                None,
                &IcebergRestCredentialOrigins::default(),
            )
        };
        let original = version("ENV", "REST_HOST", false);
        assert_eq!(original, version("env", "REST_HOST", false));
        assert_ne!(original, version("env", "OTHER_HOST", false));
        assert_ne!(original, version("env", "REST_HOST", true));
    }

    #[test]
    fn sensitive_declarations_preserve_presence_and_shape() {
        use IcebergCatalogDefinitionValue::{SensitiveLiteral, SensitiveTemplate};
        use IcebergSensitiveTemplateSegment::{Literal, Reference};

        let version = |value: Option<IcebergCatalogDefinitionValue<'_>>| {
            static_iceberg_catalog_version(
                &value
                    .map(|value| {
                        BTreeMap::from([("iceberg.rest-catalog.oauth2.credential", value)])
                    })
                    .unwrap_or_default(),
                None,
                &IcebergRestCredentialOrigins::default(),
            )
        };
        let secret_ref = || {
            Reference(IcebergCatalogReference {
                namespace: "env",
                key: "SECRET",
            })
        };
        let presence = version(Some(SensitiveLiteral));
        let reference = version(Some(SensitiveTemplate(vec![secret_ref()])));
        let composite = version(Some(SensitiveTemplate(vec![Literal, secret_ref()])));
        assert_ne!(presence, version(None));
        assert_ne!(presence, reference);
        assert_ne!(reference, composite);
        assert_ne!(
            composite,
            version(Some(SensitiveTemplate(vec![secret_ref(), Literal]))),
        );
    }

    #[test]
    fn version_binds_the_normalized_scope_and_origin_sets() {
        let scopes = |metadata: [&str; 2], data: [&str; 2]| IcebergEcsStorageScopes {
            metadata: AliyunEcsStorageScope::try_new(&metadata.map(str::to_owned)).unwrap(),
            data: AliyunEcsStorageScope::try_new(&data.map(str::to_owned)).unwrap(),
        };
        let version = |scopes, origins| {
            static_iceberg_catalog_version(
                &BTreeMap::new(),
                Some(scopes),
                &IcebergRestCredentialOrigins::parse(origins).unwrap(),
            )
        };
        let first = scopes(
            ["s3://bucket/meta-a/", "s3://bucket/meta-b/"],
            ["s3://bucket/data-a/", "s3://bucket/data-b/"],
        );
        let reordered = scopes(
            ["s3://bucket/meta-b/", "s3://bucket/meta-a/"],
            ["s3://bucket/data-b/", "s3://bucket/data-a/"],
        );
        let swapped = IcebergEcsStorageScopes {
            metadata: first.data.clone(),
            data: first.metadata.clone(),
        };
        let original = version(&first, "https://first.example,https://second.example");
        assert_eq!(
            original,
            version(
                &reordered,
                "https://SECOND.EXAMPLE:443/,https://first.example,https://second.example",
            ),
        );
        assert_ne!(
            original,
            version(&swapped, "https://first.example,https://second.example"),
        );
        assert_ne!(original, version(&first, "https://first.example"));
    }
}
