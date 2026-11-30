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

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::Path;

use novarocks_server_application::deployment_config::{
    CapacityBasis, DeclarationRegistry, DefaultPolicy, DefaultSource, DeploymentInput,
    DiagnosticKind, FileInput, FileObservation, FilePurpose, Impact, OwnerProtection, OwnerValue,
    PluginObservation, PluginState, Policy, PreparationResult, PropertyDeclaration,
    ProtectionConstraint, ProtectionKey, ProtectionMetric, ProtectionMode, ProtectionRequest,
    ProtectionScope, ProtectionStatus, ReferenceUse, ResourceProtectionOwner, Roles, RuntimeState,
    ValueSyntax,
};
use novarocks_types::ClusterRole;

const ACCESS: &str = "etc/access-control.properties";
const PASSWORD: &str = "etc/password-authenticator.properties";
const GROUPS: &str = "etc/resource-groups.properties";
const CATALOG: &str = "etc/catalog/iceberg.properties";

fn file<'a>(purpose: FilePurpose, path: &'a str, bytes: &'a [u8]) -> FileInput<'a> {
    FileInput {
        purpose,
        path: Path::new(path),
        observation: FileObservation::Present(bytes),
    }
}

fn prepare(
    registry: &DeclarationRegistry,
    role: ClusterRole,
    files: &[FileInput<'_>],
    owner: Option<&dyn ResourceProtectionOwner>,
    overrides: &[(&str, FileObservation<'_>)],
    lookup: impl FnMut(&str) -> Option<OsString>,
) -> PreparationResult {
    let mut inputs = registry
        .default_plugin_paths()
        .filter(|path| !overrides.iter().any(|(observed, _)| observed == path))
        .map(|path| (path, FileObservation::Missing))
        .collect::<Vec<_>>();
    inputs.extend_from_slice(overrides);
    let plugins = inputs
        .into_iter()
        .map(|(path, observation)| PluginObservation {
            configured_path: Path::new(path),
            path: Path::new(path),
            observation,
        })
        .collect::<Vec<_>>();
    registry.prepare_with_env(
        DeploymentInput {
            node: "cfg-fixture",
            role,
            files,
            plugins: &plugins,
            resource_owner: owner,
        },
        lookup,
    )
}

fn no_env(_: &str) -> Option<OsString> {
    panic!("unexpected environment lookup")
}

fn reject(result: &PreparationResult, kind: DiagnosticKind, key: Option<&str>) {
    assert!(result.snapshot.is_none());
    assert!(
        result.diagnostics.iter().any(|diagnostic| {
            diagnostic.kind == kind && diagnostic.source.key.as_deref() == key
        }),
        "{:?}",
        result.diagnostics
    );
}

#[test]
fn file_purpose_selects_the_reader_and_preserves_winning_lines() {
    let configured =
        ["node.data-dir", "node.environment", "node.id"].map(|key| PropertyDeclaration {
            purpose: FilePurpose::Sidecar,
            key,
            roles: Roles::Both,
            policy: Policy::Supported(ValueSyntax::Text),
            default: DefaultPolicy::Unavailable,
            sensitive: false,
            session_property: None,
            description: "Reader witness",
        });
    let registry = DeclarationRegistry::trino_484(&configured).unwrap();
    let bytes = b"# Oracle fixture\nnode.data-dir=/tmp/caf\xc3\xa9\nnode.environment=one\\\r\n  two  \nnode.id=old\nnode\\.id=last\\t  \n";
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &[
            file(FilePurpose::Node, "etc/node.properties", bytes),
            file(FilePurpose::Sidecar, "etc/novarocks.properties", bytes),
        ],
        None,
        &[],
        no_env,
    );
    let snapshot = result.snapshot.unwrap();
    for (purpose, path, expected) in [
        (
            FilePurpose::Node,
            "etc/node.properties",
            ["/tmp/café", "onetwo  ", "last\t  "],
        ),
        (
            FilePurpose::Sidecar,
            "etc/novarocks.properties",
            ["/tmp/cafÃ©", "onetwo", "last"],
        ),
    ] {
        for ((key, line), expected) in ["node.data-dir", "node.environment", "node.id"]
            .into_iter()
            .zip([2, 3, 6])
            .zip(expected)
        {
            let property = snapshot.property(purpose, Path::new(path), key).unwrap();
            assert_eq!(property.source.key.as_deref(), Some(key));
            assert_eq!(property.source.line, Some(line));
            assert!(matches!(property.owner_value(), OwnerValue::Text(value) if value == expected));
        }
    }
}

#[test]
fn complete_bindings_distinguish_unknown_unbound_defunct_and_unsafe_settings() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    for (bytes, key, kind) in [
        (
            &b"not-a-real-key=private\n"[..],
            "not-a-real-key",
            DiagnosticKind::UnknownKey,
        ),
        (
            b"catalog.store=memory\n",
            "catalog.store",
            DiagnosticKind::WrongBinding,
        ),
        (
            b"query.low-memory-killer.enabled=true\n",
            "query.low-memory-killer.enabled",
            DiagnosticKind::DefunctKey,
        ),
        (
            b"http-server.authentication.type=PASSWORD\n",
            "http-server.authentication.type",
            DiagnosticKind::Unsupported(Impact::Security),
        ),
        (
            b"sql.default-catalog=ice\n",
            "sql.default-catalog",
            DiagnosticKind::Unsupported(Impact::Result),
        ),
        (
            b"catalog.config-dir=etc/another\n",
            "catalog.config-dir",
            DiagnosticKind::Unsupported(Impact::Persistence),
        ),
        (
            b"join-distribution-type=automatic\n",
            "join-distribution-type",
            DiagnosticKind::Unsupported(Impact::Unclassified),
        ),
    ] {
        let result = prepare(
            &registry,
            ClusterRole::Fe,
            &[file(FilePurpose::Server, "etc/config.properties", bytes)],
            None,
            &[],
            no_env,
        );
        reject(&result, kind, Some(key));
    }
}

#[test]
fn unobserved_upstream_profile_refuses_to_assert_an_unknown_key() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let config = [file(
        FilePurpose::Server,
        "etc/config.properties",
        b"web-ui.enabled=false\nunknown-in-this-profile=private\n",
    )];
    let result = prepare(&registry, ClusterRole::Fe, &config, None, &[], no_env);
    reject(
        &result,
        DiagnosticKind::UnverifiedCoverage,
        Some("unknown-in-this-profile"),
    );
}

#[test]
fn official_role_files_yield_types_defaults_and_no_effect_without_lookup() {
    let registry = DeclarationRegistry::trino_484(&[PropertyDeclaration {
        purpose: FilePurpose::Server,
        key: "http-server.http.enabled",
        roles: Roles::Both,
        policy: Policy::Mapped {
            syntax: ValueSyntax::Boolean,
            setting: "HTTP listener enabled",
        },
        default: DefaultPolicy::Fixed("false"),
        sensitive: false,
        session_property: None,
        description: "Role security policy",
    }])
    .unwrap();
    for (role, bytes) in [
        (
            ClusterRole::Fe,
            include_bytes!("fixtures/coordinator.properties").as_slice(),
        ),
        (
            ClusterRole::Be,
            include_bytes!("fixtures/worker.properties").as_slice(),
        ),
    ] {
        let result = prepare(
            &registry,
            role,
            &[file(FilePurpose::Server, "etc/config.properties", bytes)],
            None,
            &[],
            no_env,
        );
        assert!(result.snapshot.is_some(), "{:?}", result.diagnostics);
        let rows = &result.report.properties;
        let port = rows
            .iter()
            .find(|row| row.property == "http-server.http.port")
            .unwrap();
        assert_eq!(port.default.reference.as_deref(), Some("8080"));
        assert_eq!(port.runtime, RuntimeState::Effective("8080".into()));
        let stricter = rows
            .iter()
            .find(|row| row.property == "http-server.http.enabled")
            .unwrap();
        assert_eq!(stricter.default.source, DefaultSource::FixedByOwner);
        assert_eq!(stricter.runtime, RuntimeState::Effective("false".into()));
    }
    let result = prepare(&registry, ClusterRole::Fe, &[
        file(FilePurpose::Server, "etc/config.properties", b"tracing.enabled=${missing:trace}\nnode-scheduler.include-coordinator=${missing:schedule}\n"),
        file(FilePurpose::Logging, "etc/log.properties", b"com.custom.logger=debug\n"),
    ], None, &[], no_env);
    assert!(result.snapshot.is_some(), "{:?}", result.diagnostics);
    for key in ["tracing.enabled", "node-scheduler.include-coordinator"] {
        let row = result
            .report
            .properties
            .iter()
            .find(|row| row.property == key)
            .unwrap();
        assert_eq!(row.runtime, RuntimeState::AcceptedNoEffect);
        assert_eq!(row.reference, Some(ReferenceUse::Whole));
    }
    assert!(result.report.properties.iter().any(|row| {
        row.property == "com.custom.logger"
            && row.runtime == RuntimeState::Effective("DEBUG".into())
    }));
}

#[test]
fn selected_plugin_paths_use_role_consumers_and_observed_presence() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let access = b"access-control.name=file";
    let present = FileObservation::Present(access);
    let missing = prepare(&registry, ClusterRole::Fe, &[], None, &[], no_env);
    assert!(missing.snapshot.is_some(), "{:?}", missing.diagnostics);
    let active = prepare(
        &registry,
        ClusterRole::Fe,
        &[],
        None,
        &[(ACCESS, present)],
        no_env,
    );
    reject(
        &active,
        DiagnosticKind::UnsupportedPlugin(Impact::Security),
        None,
    );
    assert_eq!(active.diagnostics[0].source.path, Path::new(ACCESS));

    let selected = "security/selected.properties";
    let config = [file(
        FilePurpose::Server,
        "etc/config.properties",
        b"access-control.config-files=security/selected.properties\n",
    )];
    for (state, reason) in [
        (FileObservation::Missing, DiagnosticKind::MissingFile),
        (FileObservation::Unobserved, DiagnosticKind::UnobservedFile),
        (
            FileObservation::Unreadable(ErrorKind::PermissionDenied),
            DiagnosticKind::UnreadableFile(ErrorKind::PermissionDenied),
        ),
        (present, DiagnosticKind::UnsupportedPlugin(Impact::Security)),
    ] {
        let result = prepare(
            &registry,
            ClusterRole::Fe,
            &config,
            None,
            &[(ACCESS, present), (selected, state)],
            no_env,
        );
        reject(&result, reason, None);
        assert!(
            result
                .report
                .plugins
                .iter()
                .any(|row| row.source.path == Path::new(ACCESS)
                    && row.state == PluginState::Replaced)
        );
        assert!(
            result
                .diagnostics
                .iter()
                .any(|item| item.kind == reason && item.source.path == Path::new(selected))
        );
    }
    let files = [(PASSWORD, present), (GROUPS, present)];
    let worker = prepare(&registry, ClusterRole::Be, &[], None, &files, no_env);
    assert!(worker.snapshot.is_some(), "{:?}", worker.diagnostics);
    let coordinator = prepare(&registry, ClusterRole::Fe, &[], None, &files, no_env);
    reject(
        &coordinator,
        DiagnosticKind::UnsupportedPlugin(Impact::ResourceProtection),
        None,
    );
    assert!(
        coordinator.report.plugins.iter().any(
            |row| row.id == "password-authenticator" && row.state == PluginState::NotApplicable
        )
    );

    let form = [file(
        FilePurpose::Server,
        "etc/config.properties",
        b"web-ui.authentication.type=form\n",
    )];
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &form,
        None,
        &[(PASSWORD, present)],
        no_env,
    );
    assert!(
        result
            .diagnostics
            .iter()
            .any(|item| item.source.path == Path::new(PASSWORD)
                && item.kind == DiagnosticKind::UnsupportedPlugin(Impact::Security))
    );
}

struct Memory {
    constrained_to: Option<ProtectionConstraint>,
    node_basis: Option<u64>,
    headroom_basis: Option<u64>,
}

impl ResourceProtectionOwner for Memory {
    fn percentage_basis(&self, key: ProtectionKey, _: ClusterRole) -> Option<CapacityBasis> {
        match key {
            ProtectionKey::NodeQueryMemory => self.node_basis.map(|bytes| CapacityBasis {
                bytes,
                source: "B_config",
            }),
            ProtectionKey::HeapHeadroom => self
                .headroom_basis
                .map(|bytes| CapacityBasis { bytes, source: "P" }),
            _ => None,
        }
    }

    fn assess(&self, requirement: ProtectionRequest) -> OwnerProtection {
        let requested = requirement
            .requested_bytes
            .map(|bytes| ProtectionConstraint {
                scope: requirement.scope,
                metric: requirement.metric,
                mode: requirement.mode,
                kind: requirement.kind,
                bytes,
            });
        let actual = if requirement.key == ProtectionKey::QueryUserMemory {
            self.constrained_to
        } else if matches!(
            requirement.key,
            ProtectionKey::NodeQueryMemory | ProtectionKey::HeapHeadroom
        ) {
            requested
        } else {
            None
        };
        let status = match (requested, actual) {
            (Some(requested), Some(actual)) => actual.compare(requested),
            _ => ProtectionStatus::Unavailable,
        };
        OwnerProtection {
            status,
            actual,
            owner: "Fixture memory owner",
            basis: "Observed hard capacity",
            recovery: "Install a hard limit for this accounting mode",
            sensitive: false,
        }
    }
}

#[test]
fn explicit_protection_requires_equivalence_and_default_gaps_are_public() {
    use novarocks_server_application::deployment_config::ConstraintKind;
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let exact = ProtectionConstraint {
        scope: ProtectionScope::WholeQuery,
        metric: ProtectionMetric::UserMemory,
        mode: ProtectionMode::NonTaskRetryWithoutOvercommit,
        kind: ConstraintKind::MaximumUse,
        bytes: 20 << 30,
    };
    let mut owner = Memory {
        constrained_to: None,
        node_basis: None,
        headroom_basis: None,
    };
    let cases = [
        (
            Some(ProtectionConstraint {
                bytes: 10 << 30,
                ..exact
            }),
            ProtectionStatus::Satisfied,
        ),
        (Some(exact), ProtectionStatus::Satisfied),
        (
            Some(ProtectionConstraint {
                bytes: 30 << 30,
                ..exact
            }),
            ProtectionStatus::Insufficient,
        ),
        (
            Some(ProtectionConstraint {
                scope: ProtectionScope::PerNode,
                bytes: 8 << 30,
                ..exact
            }),
            ProtectionStatus::Incomparable,
        ),
        (
            Some(ProtectionConstraint {
                metric: ProtectionMetric::TotalMemory,
                ..exact
            }),
            ProtectionStatus::Incomparable,
        ),
        (
            Some(ProtectionConstraint {
                mode: ProtectionMode::TaskRetry,
                ..exact
            }),
            ProtectionStatus::Incomparable,
        ),
        (None, ProtectionStatus::Unavailable),
    ];
    for (actual, wanted) in cases {
        owner.constrained_to = actual;
        for (bytes, explicit) in [
            (b"query.max-memory=20GB\n".as_slice(), true),
            (&[][..], false),
        ] {
            let result = prepare(
                &registry,
                ClusterRole::Fe,
                &[file(FilePurpose::Server, "etc/config.properties", bytes)],
                Some(&owner),
                &[],
                no_env,
            );
            assert_eq!(
                result.snapshot.is_some(),
                !explicit || wanted == ProtectionStatus::Satisfied,
                "{:?}",
                result.diagnostics
            );
            let report = result
                .report
                .properties
                .iter()
                .find(|row| row.property == "query.max-memory")
                .unwrap()
                .protection
                .as_ref()
                .unwrap();
            assert_eq!(report.status, wanted);
            assert_eq!(report.requested, Some(exact));
            assert_eq!(report.actual, actual);
            assert_eq!(report.owner, "Fixture memory owner");
            assert_eq!(report.trino_default, "20GB");
            assert!(!report.recovery.is_empty());
            if !explicit && wanted != ProtectionStatus::Satisfied {
                assert!(
                    result
                        .diagnostics
                        .iter()
                        .any(|item| item.kind == DiagnosticKind::MissingDefaultProtection
                            && item.source.key.as_deref() == Some("query.max-memory"))
                );
            }
        }
    }
}

#[test]
fn percentages_are_bound_to_each_memory_key_before_the_owner_decides() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let config = [file(
        FilePurpose::Server,
        "etc/config.properties",
        b"query.max-memory-per-node=30%\nmemory.heap-headroom-per-node=30%\n",
    )];
    let mut owner = Memory {
        constrained_to: None,
        node_basis: Some(11),
        headroom_basis: Some(39),
    };
    let result = prepare(
        &registry,
        ClusterRole::Be,
        &config,
        Some(&owner),
        &[],
        no_env,
    );
    assert!(result.snapshot.is_some(), "{:?}", result.diagnostics);
    for (property, bytes, basis) in [
        ("query.max-memory-per-node", 3, "B_config"),
        ("memory.heap-headroom-per-node", 11, "P"),
    ] {
        let protection = result
            .report
            .properties
            .iter()
            .find(|row| row.property == property)
            .unwrap()
            .protection
            .as_ref()
            .unwrap();
        assert_eq!(protection.requested.unwrap().bytes, bytes);
        assert_eq!(protection.percentage_basis.unwrap().source, basis);
    }
    owner.node_basis = None;
    let result = prepare(
        &registry,
        ClusterRole::Be,
        &config,
        Some(&owner),
        &[],
        no_env,
    );
    reject(
        &result,
        DiagnosticKind::UnfulfilledProtection,
        Some("query.max-memory-per-node"),
    );
    let invalid_global = [file(
        FilePurpose::Server,
        "etc/config.properties",
        b"query.max-memory=30%\n",
    )];
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &invalid_global,
        Some(&owner),
        &[],
        no_env,
    );
    reject(
        &result,
        DiagnosticKind::InvalidValue,
        Some("query.max-memory"),
    );
}

const REST: &str = "connector.name=iceberg\niceberg.catalog.type=rest\nfs.native-s3.enabled=true\niceberg.rest-catalog.uri=https://${ENV:CFG_SECRET_HOST}/private-uri-fragment\niceberg.rest-catalog.warehouse=s3://private-warehouse-fragment/${ENV:CFG_SECRET_WAREHOUSE}/${eNv:CFG_SECRET_SUFFIX}\n";

#[test]
fn checked_in_trino_rest_s3_sample_recognizes_keys_and_refuses_unmapped_credential_policy() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let fixture = include_bytes!(
        "../../../../tests/datasketches-tck/interop/trino/rest-catalog/catalog/iceberg.properties"
    );
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &[file(FilePurpose::Catalog, CATALOG, fixture)],
        None,
        &[],
        |key| {
            assert_eq!(key, "NOVA_TRINO_REST_WAREHOUSE");
            Some("s3://fixture/catalog".into())
        },
    );
    reject(
        &result,
        DiagnosticKind::Unsupported(Impact::Security),
        Some("s3.aws-secret-key"),
    );
    assert!(result.diagnostics.iter().all(|item| !matches!(
        item.kind,
        DiagnosticKind::WrongBinding
            | DiagnosticKind::UnverifiedCoverage
            | DiagnosticKind::UnknownKey
    )));
}

#[test]
fn whole_reference_identity_is_available_to_both_roles_without_consuming_the_worker_value() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let inputs = [file(FilePurpose::Catalog, CATALOG, b"connector.name=iceberg\niceberg.catalog.type=rest\niceberg.rest-catalog.uri=${Env:CFG_URI_IDENTITY}\n")];
    let coordinator = prepare(&registry, ClusterRole::Fe, &inputs, None, &[], |_| {
        Some("https://example.invalid".into())
    });
    let worker = prepare(&registry, ClusterRole::Be, &inputs, None, &[], no_env);
    let coordinator = coordinator.snapshot.unwrap();
    let worker = worker.snapshot.unwrap();
    let key = "iceberg.rest-catalog.uri";
    let reference =
        |snapshot: &novarocks_server_application::deployment_config::PreparedDeployment| {
            snapshot
                .whole_reference(FilePurpose::Catalog, Path::new(CATALOG), key)
                .unwrap()
                .clone()
        };
    assert_eq!(reference(&coordinator), reference(&worker));
    assert!(!format!("{worker:?}").contains("CFG_URI_IDENTITY"));
}

#[test]
fn catalog_binding_conflicts_are_checked_before_resolving_values() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let input = format!("{REST}fs.s3.enabled=${{ENV:MUST_NOT_LOOK_UP}}\n");
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &[file(FilePurpose::Catalog, CATALOG, input.as_bytes())],
        None,
        &[],
        no_env,
    );
    reject(
        &result,
        DiagnosticKind::AliasConflict,
        Some("fs.native-s3.enabled"),
    );
    let input = b"connector.name=iceberg\niceberg.catalog.type=rest\nfs.s3.enabled=false\ns3.region=${ENV:MUST_NOT_LOOK_UP}\n";
    let result = prepare(
        &registry,
        ClusterRole::Be,
        &[file(FilePurpose::Catalog, CATALOG, input)],
        None,
        &[],
        no_env,
    );
    reject(&result, DiagnosticKind::WrongBinding, Some("s3.region"));
}

#[test]
fn roles_skip_lookups_and_iceberg_success_and_failure_redact_private_values() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let files = [file(FilePurpose::Catalog, CATALOG, REST.as_bytes())];
    let worker = prepare(&registry, ClusterRole::Be, &files, None, &[], no_env);
    assert!(worker.snapshot.is_some(), "{:?}", worker.diagnostics);
    assert!(
        worker
            .report
            .properties
            .iter()
            .any(|row| row.property == "iceberg.rest-catalog.uri"
                && row.runtime == RuntimeState::OtherRole)
    );
    let mut lookups = Vec::new();
    let fe = prepare(&registry, ClusterRole::Fe, &files, None, &[], |key| {
        lookups.push(key.to_owned());
        Some(OsString::from(match key {
            "CFG_SECRET_HOST" => "private-host.invalid",
            "CFG_SECRET_WAREHOUSE" => "private-expanded-warehouse",
            "CFG_SECRET_SUFFIX" => "${env:should-stay-literal}",
            _ => panic!("unexpected lookup"),
        }))
    });
    assert_eq!(
        lookups,
        [
            "CFG_SECRET_HOST",
            "CFG_SECRET_WAREHOUSE",
            "CFG_SECRET_SUFFIX"
        ]
    );
    let actual = fe
        .snapshot
        .as_ref()
        .unwrap()
        .iceberg_rest_catalog(Path::new(CATALOG))
        .unwrap();
    assert_eq!(
        actual.rest_uri.as_deref(),
        Some("https://private-host.invalid/private-uri-fragment")
    );
    assert!(
        actual
            .warehouse_uri
            .ends_with("/${env:should-stay-literal}")
    );
    assert!(
        fe.report
            .properties
            .iter()
            .any(|row| row.property == "fs.s3.enabled" && row.legacy_alias)
    );
    for rendered in [format!("{actual:#?}"), format!("{fe:#?}")] {
        for private in [
            "private-host",
            "private-uri-fragment",
            "private-warehouse-fragment",
            "private-expanded-warehouse",
            "CFG_SECRET",
            "should-stay-literal",
        ] {
            assert!(!rendered.contains(private), "leaked {private}");
        }
    }
    let missing = prepare(&registry, ClusterRole::Fe, &files, None, &[], |_| None);
    reject(
        &missing,
        DiagnosticKind::MissingEnvironment,
        Some("iceberg.rest-catalog.uri"),
    );

    let invalid = prepare(&registry, ClusterRole::Fe, &files, None, &[], |key| {
        Some(
            if key == "CFG_SECRET_HOST" {
                "invalid private-host"
            } else {
                "private-expanded-warehouse"
            }
            .into(),
        )
    });
    reject(
        &invalid,
        DiagnosticKind::ProviderConfiguration,
        Some("iceberg.rest-catalog.uri"),
    );
    for error in &invalid.diagnostics {
        let mut chain: Option<&dyn std::error::Error> = Some(error);
        while let Some(error) = chain {
            assert!(!error.to_string().contains("private-host"));
            chain = error.source();
        }
    }
    assert!(!format!("{invalid:?}").contains("private-uri-fragment"));
}

#[test]
fn secrets_declarations_replace_the_builtin_namespace() {
    let registry = DeclarationRegistry::trino_484(&[]).unwrap();
    let config = file(FilePurpose::Catalog, CATALOG, REST.as_bytes());
    let empty = file(FilePurpose::Secrets, "etc/secrets.toml", b"");
    let result = prepare(
        &registry,
        ClusterRole::Fe,
        &[config, empty],
        None,
        &[],
        no_env,
    );
    reject(
        &result,
        DiagnosticKind::UndeclaredNamespace,
        Some("iceberg.rest-catalog.uri"),
    );

    let invalid = file(
        FilePurpose::Secrets,
        "etc/secrets.toml",
        b"[env]\nsecrets-provider.name = 'private-unsupported-provider'\n",
    );
    let result = prepare(&registry, ClusterRole::Fe, &[invalid], None, &[], no_env);
    reject(&result, DiagnosticKind::UnsupportedSecretProvider, None);
    assert!(!format!("{result:?}").contains("private-unsupported-provider"));
}
