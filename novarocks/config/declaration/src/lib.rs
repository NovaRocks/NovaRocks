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

//! Deployment configuration declarations supplied by their capability owners.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Component {
    pub name: &'static str,
    pub issue: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Recovery(pub &'static str);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FilePurpose {
    Node,
    Server,
    Logging,
    Sidecar,
    Catalog,
    Secrets,
    Plugin,
    CommandLine,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Fe,
    Be,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Roles {
    Fe,
    Be,
    Both,
}

impl Roles {
    pub const fn includes(self, role: Role) -> bool {
        matches!(
            (self, role),
            (Self::Both, _) | (Self::Fe, Role::Fe) | (Self::Be, Role::Be)
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Impact {
    Performance,
    Observability,
    Security,
    Result,
    Persistence,
    ResourceProtection,
    Unclassified,
}

impl Impact {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Performance => "performance",
            Self::Observability => "observability",
            Self::Security => "security",
            Self::Result => "result-semantics",
            Self::Persistence => "persistence",
            Self::ResourceProtection => "resource-protection",
            Self::Unclassified => "unclassified",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValueSyntax {
    Text,
    NonEmptyText,
    Boolean,
    Port,
    Enum(&'static [&'static str]),
    List,
    DataSize,
    Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Policy {
    Supported(ValueSyntax),
    Mapped {
        syntax: ValueSyntax,
        setting: &'static str,
    },
    Required,
    AcceptedNoEffect(Impact),
    Unsupported(Impact),
    Resource(ProtectionRequest),
}

impl Policy {
    pub const fn needs_recovery(self) -> bool {
        matches!(self, Self::Unsupported(_) | Self::Resource(_))
    }

    pub const fn is_valid(self) -> bool {
        !matches!(self, Self::AcceptedNoEffect(impact)
            if !matches!(impact, Impact::Performance | Impact::Observability))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DefaultPolicy {
    Trino(&'static str),
    Fixed(&'static str),
    DerivedByOwner(&'static str),
    Required,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PropertyDeclaration {
    pub purpose: FilePurpose,
    pub key: &'static str,
    pub roles: Roles,
    pub policy: Policy,
    pub default: DefaultPolicy,
    pub sensitive: bool,
    pub session_property: Option<&'static str>,
    pub description: &'static str,
    pub owner: Component,
    pub recovery: Option<Recovery>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogPropertyDeclaration {
    pub key: &'static str,
    pub catalog_kinds: &'static [&'static str],
    pub policy: Policy,
    pub default: DefaultPolicy,
    pub sensitive: bool,
    pub owner: Component,
    pub recovery: Option<Recovery>,
    pub description: &'static str,
}

#[derive(Clone, Copy, Debug)]
pub struct DeclarationSet {
    pub owner: Component,
    pub properties: &'static [PropertyDeclaration],
}

#[derive(Clone, Copy, Debug)]
pub struct CatalogDeclarationSet {
    pub connector: &'static str,
    pub owner: Component,
    pub properties: &'static [CatalogPropertyDeclaration],
}

/// Class-level rules apply after the exact upstream binding has been verified.
pub fn classify_unlisted(binding_class: &str) -> (Policy, &'static str) {
    let (impact, description) = match binding_class.rsplit('.').next().unwrap_or(binding_class) {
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
                Policy::AcceptedNoEffect(Impact::Performance),
                "Trino runtime compilation tuning",
            );
        }
        "TracingEnabledConfig"
        | "OpenTelemetryConfig"
        | "ObjectNameGeneratorConfig"
        | "EventListenerConfig" => {
            return (
                Policy::AcceptedNoEffect(Impact::Observability),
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
        "OptimizerConfig" => (
            Impact::Unclassified,
            "Optimizer property requires a per-key impact decision",
        ),
        _ => (
            Impact::Unclassified,
            "This Trino setting has no declaration",
        ),
    };
    (Policy::Unsupported(impact), description)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionScope {
    WholeQuery,
    PerNode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionMetric {
    UserMemory,
    TotalMemory,
    UntrackedMemoryReserve,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionMode {
    NonTaskRetryWithoutOvercommit,
    TaskRetry,
    All,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConstraintKind {
    MaximumUse,
    MinimumReserve,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectionRequest {
    pub scope: ProtectionScope,
    pub metric: ProtectionMetric,
    pub mode: ProtectionMode,
    pub kind: ConstraintKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectionOffer {
    pub constraint: ProtectionRequest,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnavailableProtection {
    pub constraint: ProtectionRequest,
    pub owner: Component,
    pub recovery: Recovery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionVerdict {
    Satisfied(ProtectionOffer),
    Unavailable(UnavailableProtection),
}

pub fn judge(
    requested: ProtectionRequest,
    requested_bytes: Option<u64>,
    offers: &[ProtectionOffer],
    unavailable: UnavailableProtection,
) -> ProtectionVerdict {
    let satisfied = |offer: &ProtectionOffer| {
        let actual = offer.constraint;
        if actual.scope != requested.scope
            || actual.metric != requested.metric
            || actual.kind != requested.kind
            || (actual.mode != requested.mode && actual.mode != ProtectionMode::All)
        {
            return false;
        }
        requested_bytes.is_none_or(|requested_bytes| match requested.kind {
            ConstraintKind::MaximumUse => offer.bytes <= requested_bytes,
            ConstraintKind::MinimumReserve => offer.bytes >= requested_bytes,
        })
    };
    offers.iter().copied().find(satisfied).map_or(
        ProtectionVerdict::Unavailable(unavailable),
        ProtectionVerdict::Satisfied,
    )
}
