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

use std::cell::Cell;
use std::rc::Rc;

use super::*;
use crate::deployment_config::declared;

#[test]
fn retired_workload_settings_name_the_original_file_and_current_migration() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    fs::write(cwd.join("config.properties"), "").unwrap();
    for namespace in ["coordinator-workload", "frontend-workload"] {
        for name in [
            "concurrency-limit",
            "waiting-limit",
            "capacity-wait-timeout-ms",
            "client-result-all-objects-bytes",
            "internal-result-positions",
            "internal-result-all-objects-bytes",
            "control-inflight-limit",
            "control-ready-limit",
            "unknown-creates-limit",
            "obligation-records-limit",
            "scope-records-limit",
            "joint-progress-turn-budget",
            "retired-backing-recheck-ms",
        ] {
            let key = format!("novarocks.runtime.{namespace}.{name}");
            fs::write(cwd.join("novarocks.properties"), format!("{key}=1\n")).unwrap();
            let error = RoleDirectory::read_with_env(
                &cwd,
                &cwd,
                &cwd,
                ClusterRole::Coordinator,
                cfg!(novarocks_dev_controls),
                |_| None,
            )
            .err()
            .expect("retired key")
            .to_string();
            let hint = match name {
                "concurrency-limit" => "query.max-concurrent-queries",
                "waiting-limit" => "query.max-queued-queries",
                _ => "Remove this key",
            };
            for required in [key.as_str(), "novarocks.properties", hint] {
                assert!(error.contains(required), "missing {required} in {error}");
            }
        }
    }
}

#[test]
fn retired_executor_keys_report_the_original_sidecar_key() {
    for key in [
        "novarocks.runtime.query-blocking-worker-threads",
        "novarocks.runtime.query-blocking-queue-capacity",
        "novarocks.runtime.coordinator-workload.planning-idle-keepalive-ms",
        "novarocks.runtime.frontend-workload.planning-idle-keepalive-ms",
    ] {
        let temporary = tempfile::tempdir().unwrap();
        let cwd = temporary.path().canonicalize().unwrap();
        fs::write(cwd.join("config.properties"), "").unwrap();
        let sidecar = cwd.join("novarocks.properties");
        let read = || {
            RoleDirectory::read_with_env(
                &cwd,
                &cwd,
                &cwd,
                ClusterRole::Coordinator,
                cfg!(novarocks_dev_controls),
                |key| panic!("Unexpected environment lookup {key}"),
            )
            .unwrap()
            .finish()
        };
        fs::write(&sidecar, format!("{key}=1\n")).unwrap();
        let diagnostic = read().unwrap_err();
        assert_eq!(diagnostic.kind, DiagnosticKind::UnknownKey);
        assert_eq!(diagnostic.source.purpose, FilePurpose::Sidecar);
        assert_eq!(diagnostic.source.key.as_deref(), Some(key));
        assert!(diagnostic.to_string().contains(key));

        fs::write(&sidecar, "").unwrap();
        read().unwrap();
    }
}

#[test]
fn node_wins_before_reference_resolution_and_data_root_is_literal() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    let etc = cwd.join("role");
    fs::create_dir(&etc).unwrap();
    fs::write(
        etc.join("config.properties"),
        b"node.environment=${ENV:DO_NOT_READ}\nhttp-server.http.port=8080\n",
    )
    .unwrap();
    fs::write(
        etc.join("node.properties"),
        "node.environment=one\nnode.environment=two\nnode.data-dir=work/../café/${ENV:DATA_ROOT}\n",
    )
    .unwrap();
    fs::write(etc.join("jvm.config"), b"-Dhttp-server.http.port=18081\n").unwrap();

    let mut role =
        RoleDirectory::read_with_env(&etc, &cwd, &cwd, ClusterRole::Coordinator, true, |key| {
            panic!("Unexpected lookup {key}")
        })
        .unwrap();
    let env = role
        .take_public(public_declaration("node.environment"))
        .unwrap()
        .unwrap();
    assert_eq!(env.as_str(), "two");
    assert_eq!(env.source.path, etc.join("node.properties"));
    assert_eq!(env.source.line, Some(2));
    assert_eq!(env.reference_use(), ReferenceUse::Literal);
    let port = role
        .take_public(public_declaration("http-server.http.port"))
        .unwrap()
        .unwrap();
    assert_eq!(port.as_str(), "8080");
    assert_eq!(port.source.path, etc.join("config.properties"));

    let expected_data = cwd.join("café/${ENV:DATA_ROOT}");
    assert_eq!(role.data_dir(), expected_data);
    assert_eq!(role.loader_path("catalog"), expected_data.join("catalog"));
    assert_eq!(role.loader_path("./etc/catalog"), etc.join("catalog"));
    assert_eq!(role.loader_path("etc/catalog"), etc.join("catalog"));
    assert_eq!(
        role.loader_path("/else/catalog"),
        Path::new("/else/catalog")
    );
    assert!(!expected_data.exists());
    assert!(role.finish().unwrap().properties.iter().any(|row| {
        row.property == "node.data-dir"
            && row.reference == Some(ReferenceUse::Literal)
            && row.runtime == RuntimeState::Effective(expected_data.to_str().unwrap().into())
    }));
}

#[test]
fn a_whole_reference_has_field_specific_visibility_and_one_lookup() {
    let temp = tempfile::tempdir().unwrap();
    let cwd = temp.path().canonicalize().unwrap();
    fs::write(
        cwd.join("config.properties"),
        b"node.environment=${Site:NAME}\ninternal-communication.shared-secret=${SITE:NAME}\n",
    )
    .unwrap();
    fs::write(
        cwd.join("novarocks.properties"),
        b"novarocks.public-source.node.environment=site:NAME\n",
    )
    .unwrap();
    fs::write(
        cwd.join("secrets.toml"),
        b"[site]\nsecrets-provider.name = 'env'\n",
    )
    .unwrap();

    let lookups = Rc::new(Cell::new(0));
    let observations = Rc::clone(&lookups);
    let mut role = RoleDirectory::read_with_env(
        &cwd,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        true,
        move |key| {
            assert_eq!(key, "NAME");
            observations.set(observations.get() + 1);
            Some(OsString::from("public_canary"))
        },
    )
    .unwrap();
    let public = role
        .take_public(public_declaration("node.environment"))
        .unwrap()
        .unwrap();
    let private = role
        .take_public(public_declaration("internal-communication.shared-secret"))
        .unwrap()
        .unwrap();
    assert_eq!(lookups.get(), 1);
    assert!(!public.is_sensitive());
    assert!(private.is_sensitive());
    assert_eq!(public.as_str(), private.as_str());
    assert!(!format!("{private:?}").contains("public_canary"));

    role.record_value(
        "node.environment",
        &public,
        RuntimeState::Effective(public.as_str().to_owned()),
        "Validated environment",
    );
    role.record_value(
        "internal-communication.shared-secret",
        &private,
        RuntimeState::Effective(private.as_str().to_owned()),
        "Authentication material",
    );
    let report = role.finish().unwrap();
    let outcome = |key| {
        &report
            .properties
            .iter()
            .find(|row| row.property == key)
            .unwrap()
            .runtime
    };
    assert_eq!(
        outcome("node.environment"),
        &RuntimeState::Effective("public_canary".into())
    );
    assert_eq!(
        outcome("internal-communication.shared-secret"),
        &RuntimeState::Redacted
    );
}

#[test]
fn wrong_field_and_mixed_or_case_changed_reference_refuse_without_lookup() {
    let temp = tempfile::tempdir().unwrap();
    let cwd = temp.path().canonicalize().unwrap();
    let read = || {
        RoleDirectory::read_with_env(&cwd, &cwd, &cwd, ClusterRole::Coordinator, true, |key| {
            panic!("Unexpected lookup {key}")
        })
    };
    let sidecar = cwd.join("novarocks.properties");
    for (input, authorization) in [
        (
            "${ENV:NAME}",
            "novarocks.public-source.discovery.uri=env:NAME",
        ),
        (
            "${ENV:NAME}",
            "novarocks.public-source.novarocks.internal-communication.control-port=env:NAME",
        ),
        (
            "blue_${ENV:NAME}",
            "novarocks.public-source.node.environment=env:NAME",
        ),
        (
            "${ENV:Name}",
            "novarocks.public-source.node.environment=env:NAME",
        ),
        ("${ENV:NAME}", "novarocks.public-source.node.id=env:NAME"),
    ] {
        fs::write(
            cwd.join("config.properties"),
            format!("node.environment={input}\n"),
        )
        .unwrap();
        fs::write(&sidecar, authorization).unwrap();
        let refusal = match read() {
            Ok(mut role) => role
                .take_public(public_declaration("node.environment"))
                .unwrap_err(),
            Err(error) => error.downcast::<Diagnostic>().unwrap(),
        };
        assert!(matches!(
            refusal.kind,
            DiagnosticKind::UnauthorizedPublicReference | DiagnosticKind::InvalidPublicSource
        ));
        assert!(!refusal.to_string().contains("env:NAME"));
        assert!(!refusal.to_string().contains("${ENV:"));
    }
}

#[test]
fn role_and_catalog_mode_refuse_before_unselected_reference_resolution() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    for (role, development_controls, settings, expected_key) in [
        (
            ClusterRole::Worker,
            true,
            "catalog.management=${ENV:MODE}",
            "coordinator",
        ),
        (
            ClusterRole::Coordinator,
            false,
            "catalog.management=dynamic\ncatalog.store=${ENV:STORE}",
            CATALOG_MANAGEMENT,
        ),
        (
            ClusterRole::Coordinator,
            true,
            "catalog.store=${ENV:STORE}",
            CATALOG_STORE,
        ),
        (
            ClusterRole::Worker,
            true,
            "coordinator=false\ncatalog.management=dynamic\ncatalog.store=${ENV:STORE}",
            CATALOG_STORE,
        ),
        (
            ClusterRole::Coordinator,
            true,
            "catalog.management=dynamic\ncatalog.store=memory\nplugin.config-dir=${ENV:CATALOG_DIR}",
            "plugin.config-dir",
        ),
    ] {
        fs::write(cwd.join("config.properties"), settings).unwrap();
        fs::create_dir_all(cwd.join("log.properties")).unwrap();
        let refusal =
            RoleDirectory::read_with_env(&cwd, &cwd, &cwd, role, development_controls, |key| {
                panic!("Unexpected lookup {key}");
            })
            .err()
            .expect("a rejected role")
            .downcast::<Diagnostic>()
            .unwrap();
        assert_eq!(refusal.kind, DiagnosticKind::WrongBinding);
        assert_eq!(refusal.source.key.as_deref(), Some(expected_key));
    }
}

#[cfg(unix)]
#[test]
fn selected_publication_pins_sidecar_catalog_root_and_level_file() {
    use std::os::unix::fs::symlink;

    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    let active = cwd.join("current");
    let first = cwd.join("first");
    let second = cwd.join("second");
    for (publication, catalog) in [(&first, "first"), (&second, "second")] {
        fs::create_dir_all(publication.join("catalog")).unwrap();
        fs::write(
            publication
                .join("catalog")
                .join(format!("{catalog}.properties")),
            "connector.name=iceberg\n",
        )
        .unwrap();
        fs::write(
            publication.join("novarocks.properties"),
            format!("novarocks.catalog.skip-catalogs={catalog}\n"),
        )
        .unwrap();
    }
    fs::write(first.join("log.properties"), "novarocks=INFO\n").unwrap();
    fs::write(second.join("log.properties"), "novarocks=ERROR\n").unwrap();
    fs::write(
        first.join("config.properties"),
        "coordinator=${ENV:SELECT_ROLE}\nlog.levels-file=${ENV:SHADOWED}\n",
    )
    .unwrap();
    fs::write(second.join("config.properties"), "coordinator=true\n").unwrap();
    symlink(&first, &active).unwrap();

    let switch = active.clone();
    let replacement = second.clone();
    let mut role = RoleDirectory::read_with_env(
        &active,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        true,
        move |key| {
            assert_eq!(key, "SELECT_ROLE");
            fs::remove_file(&switch).unwrap();
            symlink(&replacement, &switch).unwrap();
            Some(OsString::from("true"))
        },
    )
    .unwrap();
    assert_eq!(role.etc_dir(), first);
    assert!(role.loader_path("etc/catalog/first.properties").is_file());
    let skipped_catalogs = role
        .take_sidecar(declared(
            FilePurpose::Sidecar,
            "novarocks.catalog.skip-catalogs",
        ))
        .unwrap()
        .unwrap();
    assert_eq!(skipped_catalogs.as_str(), "first");
    let levels = role.take_logging_levels().unwrap().unwrap();
    assert_eq!(levels["novarocks"].as_str(), "INFO");
    assert_eq!(
        levels["novarocks"].source.path,
        first.join("log.properties")
    );

    let mut next = RoleDirectory::read_with_env(
        &active,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        cfg!(novarocks_dev_controls),
        |key| std::env::var_os(key),
    )
    .unwrap();
    assert_eq!(next.etc_dir(), second);
    assert!(next.loader_path("etc/catalog/second.properties").is_file());
    assert_eq!(
        next.take_logging_levels().unwrap().unwrap()["novarocks"].as_str(),
        "ERROR"
    );
}

#[test]
fn an_explicit_private_log_file_error_retains_source_without_expanded_path() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    fs::write(
        cwd.join("config.properties"),
        "log.output-file=console\nlog.levels-file=${ENV:LOG}\n",
    )
    .unwrap();
    let canary = "private_logging_path";
    fs::create_dir(cwd.join(canary)).unwrap();

    let mut role = RoleDirectory::read_with_env(
        &cwd,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        true,
        move |key| {
            assert_eq!(key, "LOG");
            Some(OsString::from(canary))
        },
    )
    .unwrap();
    assert_eq!(
        role.take_public(public_declaration("log.path"))
            .unwrap()
            .unwrap()
            .source
            .key
            .as_deref(),
        Some("log.output-file")
    );
    let refusal = role.take_logging_levels().unwrap_err();
    assert_eq!(refusal.source.path, cwd.join("config.properties"));
    assert_eq!(refusal.source.key.as_deref(), Some("log.levels-file"));
    assert_eq!(refusal.source.line, Some(2));
    assert!(matches!(refusal.kind, DiagnosticKind::UnreadableFile(_)));
    assert!(!format!("{refusal:?}").contains(canary));
    assert!(!refusal.to_string().contains(canary));
}

#[test]
fn malformed_private_log_settings_are_attributed_to_the_winning_path_setting() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    let config = cwd.join("config.properties");
    let private_path = "private_log_path_canary";
    fs::write(
        &config,
        "node.environment=blue_\nlog.levels-file=${ENV:LOG}\n",
    )
    .unwrap();

    for (content, kind) in [
        (
            r"private_logger_canary=\uZZZZ",
            DiagnosticKind::InvalidProperties(
                super::super::PropertiesFailure::MalformedUnicodeEscape,
            ),
        ),
        (
            "private_logger_canary=invalid",
            DiagnosticKind::InvalidValue,
        ),
    ] {
        fs::write(cwd.join(private_path), content).unwrap();
        let mut role = RoleDirectory::read_with_env(
            &cwd,
            &cwd,
            &cwd,
            ClusterRole::Coordinator,
            true,
            move |key| {
                assert_eq!(key, "LOG");
                Some(OsString::from(private_path))
            },
        )
        .unwrap();
        let error = role.take_logging_levels().err().unwrap();
        assert_eq!(error.kind, kind);
        assert_eq!(error.source.path, config);
        assert_eq!(error.source.key.as_deref(), Some("log.levels-file"));
        assert_eq!(error.source.line, Some(2));
        let visible = format!("{error} {error:?}");
        assert!(!visible.contains(private_path), "{visible}");
        assert!(!visible.contains("private_logger_canary"), "{visible}");
    }
}

#[test]
fn consumed_public_winner_remains_available_for_later_diagnostics() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    let node_path = cwd.join("node.properties");
    fs::write(
        cwd.join("config.properties"),
        "http-server.http.enabled=true\n",
    )
    .unwrap();
    fs::write(
        &node_path,
        "# Winning source follows\nhttp-server.http.enabled=false\n",
    )
    .unwrap();
    let mut role = RoleDirectory::read_with_env(
        &cwd,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        cfg!(novarocks_dev_controls),
        |key| std::env::var_os(key),
    )
    .unwrap();
    let key = "http-server.http.enabled";
    let winner = role.take_public(public_declaration(key)).unwrap().unwrap();
    role.record_value(
        key,
        &winner,
        RuntimeState::Effective("false".into()),
        "HTTP enabled",
    );
    assert!(!role.contains_public(key));
    let origin = role.observed_public_source(key).unwrap();
    assert_eq!(origin.path, node_path);
    assert_eq!(origin.line, Some(2));
}

#[test]
fn alias_conflicts_and_sidecar_wrong_domain_are_rejected() {
    let temporary = tempfile::tempdir().unwrap();
    let cwd = temporary.path().canonicalize().unwrap();
    fs::write(
        cwd.join("config.properties"),
        "log.path=${ENV:DO_NOT_READ}\n",
    )
    .unwrap();
    fs::write(cwd.join("node.properties"), "log.output-file=console\n").unwrap();
    let refusal = RoleDirectory::read_with_env(
        &cwd,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        cfg!(novarocks_dev_controls),
        |key| std::env::var_os(key),
    )
    .err()
    .unwrap()
    .downcast::<Diagnostic>()
    .unwrap();
    assert_eq!(refusal.kind, DiagnosticKind::AliasConflict);

    fs::write(cwd.join("node.properties"), "").unwrap();
    fs::write(cwd.join("config.properties"), "").unwrap();
    fs::write(cwd.join("novarocks.properties"), "coordinator=false\n").unwrap();
    let role = RoleDirectory::read_with_env(
        &cwd,
        &cwd,
        &cwd,
        ClusterRole::Coordinator,
        cfg!(novarocks_dev_controls),
        |key| std::env::var_os(key),
    )
    .unwrap();
    let refusal = role.finish().unwrap_err();
    assert_eq!(refusal.kind, DiagnosticKind::UnknownKey);
    assert_eq!(refusal.source.purpose, FilePurpose::Sidecar);
}

// Inject the reference before runtime projection so neither the test process
// environment nor another role can supply a public value.
#[test]
fn worker_file_cache_redacts_the_input_derived_pool_and_conflict() {
    use crate::app_config::{NovaRocksConfig, role_settings::apply_runtime_and_state};
    const KEY: &str = "novarocks.runtime.cache.page-cache-capacity";
    let temp = tempfile::tempdir().unwrap();
    let cwd = temp.path().canonicalize().unwrap();
    fs::write(cwd.join("config.properties"), "coordinator=false\n").unwrap();
    fs::write(
        cwd.join("novarocks.properties"),
        format!("novarocks.runtime.mem-limit=1200000000B\n{KEY}=${{ENV:CACHE_BYTES}}\n"),
    )
    .unwrap();
    for bytes in ["67108864", "922222222"] {
        let mut input =
            RoleDirectory::read_with_env(&cwd, &cwd, &cwd, ClusterRole::Worker, true, move |key| {
                assert_eq!(key, "CACHE_BYTES");
                Some(OsString::from(bytes))
            })
            .unwrap();
        let mut config = NovaRocksConfig::default();
        config.cluster.role = ClusterRole::Worker;
        let result = apply_runtime_and_state(&mut input, &mut config);
        if bytes == "67108864" {
            result.unwrap();
            assert!(config.runtime.cache.private_cache_budget);
            for property in [KEY, "novarocks.effective.memory.pool-capacity-bytes"] {
                let row = input
                    .report_mut()
                    .properties
                    .iter()
                    .find(|row| row.property == property)
                    .unwrap();
                assert_eq!(row.runtime, RuntimeState::Redacted);
            }
        } else {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("page-cache-capacity"), "{error}");
            assert!(!error.contains(bytes));
        }
    }
}
