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

use super::declarations::{DefaultPolicy, Policy, PropertyDeclaration, Roles, ValueSyntax};
use super::report::{FilePurpose, Impact};
use super::resource::ProtectionKey;

const fn declaration(
    purpose: FilePurpose,
    key: &'static str,
    roles: Roles,
    policy: Policy,
    default: DefaultPolicy,
    description: &'static str,
) -> PropertyDeclaration {
    PropertyDeclaration {
        purpose,
        key,
        roles,
        policy,
        default,
        sensitive: false,
        session_property: None,
        description,
    }
}

use DefaultPolicy::{Required, Trino, Unavailable};
use FilePurpose::{Catalog, Node, Server};
use Policy::{AcceptedNoEffect, Mapped, Resource, Supported};
use Roles::{Both, Fe};
use ValueSyntax::{Boolean, Enum, List, NonEmptyText, Port, Text};

pub(crate) const DECLARATIONS: &[PropertyDeclaration] = &[
    declaration(
        Node,
        "node.environment",
        Both,
        Supported(NonEmptyText),
        Required,
        "Deployment environment",
    ),
    declaration(
        Node,
        "node.id",
        Both,
        Supported(NonEmptyText),
        Unavailable,
        "Deployment node identity",
    ),
    declaration(
        Node,
        "node.data-dir",
        Both,
        Supported(NonEmptyText),
        Unavailable,
        "Node data directory",
    ),
    declaration(
        Server,
        "coordinator",
        Both,
        Supported(Boolean),
        Unavailable,
        "Trino role, checked against the selected NovaRocks role",
    ),
    declaration(
        Server,
        "http-server.http.port",
        Both,
        Mapped {
            syntax: Port,
            setting: "role HTTP port",
        },
        Trino("8080"),
        "HTTP port for the selected role",
    ),
    declaration(
        Server,
        "discovery.uri",
        Both,
        Supported(NonEmptyText),
        Unavailable,
        "Trino discovery endpoint declared by the deployment",
    ),
    declaration(
        Server,
        "node-scheduler.include-coordinator",
        Fe,
        AcceptedNoEffect(Impact::Performance),
        Unavailable,
        "Trino coordinator scheduling preference",
    ),
    declaration(
        Server,
        "catalog.management",
        Both,
        Supported(Enum(&["static"])),
        Trino("static"),
        "Static catalog bootstrap",
    ),
    declaration(
        Server,
        "access-control.config-files",
        Both,
        Supported(List),
        Trino(""),
        "Selects access control files",
    ),
    declaration(
        Server,
        "password-authenticator.config-files",
        Both,
        Supported(List),
        Trino("etc/password-authenticator.properties"),
        "Selects password authenticator files when required",
    ),
    declaration(
        Server,
        "query.max-memory",
        Fe,
        Resource(ProtectionKey::QueryUserMemory),
        Unavailable,
        "Whole-query user memory",
    ),
    declaration(
        Server,
        "query.max-total-memory",
        Fe,
        Resource(ProtectionKey::QueryTotalMemory),
        Unavailable,
        "Whole-query user and revocable memory",
    ),
    declaration(
        Server,
        "query.max-memory-per-node",
        Both,
        Resource(ProtectionKey::NodeQueryMemory),
        Unavailable,
        "Per-node query memory",
    ),
    declaration(
        Server,
        "memory.heap-headroom-per-node",
        Both,
        Resource(ProtectionKey::HeapHeadroom),
        Unavailable,
        "Reserve for untracked allocations",
    ),
    declaration(
        Catalog,
        "connector.name",
        Both,
        Supported(Enum(&["iceberg"])),
        Required,
        "Static catalog connector",
    ),
    declaration(
        Catalog,
        "iceberg.catalog.type",
        Both,
        Supported(Enum(&["rest"])),
        Required,
        "Iceberg REST catalog binding",
    ),
    declaration(
        Catalog,
        "iceberg.rest-catalog.uri",
        Fe,
        Mapped {
            syntax: Text,
            setting: "Iceberg REST endpoint",
        },
        Required,
        "REST endpoint for catalog control",
    ),
    declaration(
        Catalog,
        "iceberg.rest-catalog.warehouse",
        Fe,
        Mapped {
            syntax: Text,
            setting: "Iceberg REST warehouse",
        },
        Unavailable,
        "REST warehouse identifier",
    ),
    declaration(
        Catalog,
        "iceberg.rest-catalog.view-endpoints-enabled",
        Both,
        Supported(Boolean),
        Trino("true"),
        "REST view capability when the server omits endpoints",
    ),
    declaration(
        Catalog,
        "fs.s3.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "S3 file system selection",
    ),
    declaration(
        Catalog,
        "fs.hadoop.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "Hadoop binding is disabled",
    ),
    declaration(
        Catalog,
        "fs.azure.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "Azure binding is disabled",
    ),
    declaration(
        Catalog,
        "fs.gcs.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "GCS binding is disabled",
    ),
    declaration(
        Catalog,
        "fs.local.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "Local binding is disabled",
    ),
    declaration(
        Catalog,
        "fs.cache.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "File cache binding is disabled",
    ),
    declaration(
        Catalog,
        "s3.security-mapping.enabled",
        Both,
        Supported(Boolean),
        Trino("false"),
        "S3 security mapping is disabled",
    ),
    declaration(
        Catalog,
        "iceberg.security",
        Both,
        Supported(Enum(&["ALLOW_ALL"])),
        Trino("ALLOW_ALL"),
        "Catalog uses the role's access control",
    ),
    declaration(
        Catalog,
        "iceberg.rest-catalog.security",
        Both,
        Supported(Enum(&["NONE"])),
        Trino("NONE"),
        "No Trino REST authentication requested",
    ),
];

/// Class-level rules apply only within an upstream binding.
pub(crate) fn classify(class: &str, key: &str) -> (Policy, &'static str) {
    if matches!(
        key,
        "http-server.https.enabled" | "web-ui.authentication.type"
    ) {
        return (
            Policy::Unsupported(Impact::Security),
            "Authentication or TLS configuration",
        );
    }
    if matches!(
        key,
        "s3.aws-access-key"
            | "s3.aws-secret-key"
            | "iceberg.rest-catalog.vended-credentials-enabled"
    ) {
        return (
            Policy::Unsupported(Impact::Security),
            "Storage credential policy",
        );
    }
    if key == "spiller-spill-path" {
        return (
            Policy::Unsupported(Impact::Persistence),
            "Spill storage location",
        );
    }
    let result = match class.rsplit('.').next().unwrap_or(class) {
        "AccessControlConfig"
        | "SecurityConfig"
        | "InternalCommunicationConfig"
        | "PasswordAuthenticatorConfig"
        | "HeaderAuthenticatorConfig"
        | "IcebergSecurityConfig"
        | "S3SecurityMappingConfig"
        | "S3SecurityMappingEnabledConfig" => (
            Impact::Security,
            "Authentication, authorization, or internal trust",
        ),
        "CompilerConfig" => {
            return (
                AcceptedNoEffect(Impact::Performance),
                "Trino runtime compilation tuning",
            );
        }
        "TracingEnabledConfig"
        | "OpenTelemetryConfig"
        | "ObjectNameGeneratorConfig"
        | "EventListenerConfig" => {
            return (
                AcceptedNoEffect(Impact::Observability),
                "Trino instrumentation",
            );
        }
        "StaticCatalogManagerConfig"
        | "CatalogStoreConfig"
        | "IcebergRestCatalogConfig"
        | "S3FileSystemConfig" => (Impact::Persistence, "Catalog or object-store configuration"),
        "FeaturesConfig" | "SqlEnvironmentConfig" => (Impact::Result, "Query or SQL behavior"),
        "MemoryManagerConfig" | "NodeMemoryConfig" => (
            Impact::ResourceProtection,
            "Resource limits or memory accounting",
        ),
        "OptimizerConfig" if key.starts_with("optimizer.") => (
            Impact::Unclassified,
            "Optimizer property requires a per-key impact decision",
        ),
        _ => (
            Impact::Unclassified,
            "This Trino setting has no declaration",
        ),
    };
    (Policy::Unsupported(result.0), result.1)
}
