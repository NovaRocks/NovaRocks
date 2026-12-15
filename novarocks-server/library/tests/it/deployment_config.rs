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

use std::fs;
use std::path::{Path, PathBuf};

use novarocks_server_application::deployment_config::{Diagnostic, DiagnosticKind, Impact};
use novarocks_server_application::launch::{
    ResolvedServerLaunch, parse_launch_args, resolve_server_launch,
};

struct Directory {
    root: tempfile::TempDir,
}

impl Directory {
    fn role(role: &str) -> Self {
        let fixture = Self {
            root: tempfile::tempdir().unwrap(),
        };
        let data = fixture.path().join("data");
        fixture.write(
            "node.properties",
            format!(
                "node.environment=deployment_configuration\nnode.data-dir={}\nnode.bind-ip=127.0.0.1\nnode.internal-address=127.0.0.1\n",
                data.display()
            ),
        );
        fixture.config(role, "");
        fixture
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn write(&self, relative: &str, content: impl AsRef<[u8]>) -> PathBuf {
        let path = self.path().join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, content).unwrap();
        path
    }

    fn config(&self, role: &str, extra: &str) {
        self.write(
            "config.properties",
            format!(
                "coordinator={}\nhttp-server.http.port=0\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{}{extra}",
                role == "fe",
                if role == "be" { "discovery.uri=http://127.0.0.1:19080\n" } else { "" }
            ),
        );
        self.write(
            "novarocks.properties",
            match role {
                "fe" => "novarocks.local-client.port=0\n",
                "be" => "novarocks.internal-communication.control-port=19082\n",
                _ => panic!("Unsupported test role {role}"),
            },
        );
    }

    fn prepare(&self, _role: &str) -> anyhow::Result<ResolvedServerLaunch> {
        let options = vec![
            "run".to_owned(),
            "--etc-dir".to_owned(),
            self.path().display().to_string(),
        ];
        let args = parse_launch_args(&options).unwrap().unwrap();
        resolve_server_launch(args)
    }

    fn refuses(&self, role: &str, kind: DiagnosticKind, key: Option<&str>) -> Diagnostic {
        let error = self
            .prepare(role)
            .err()
            .expect("Expected deployment refusal");
        let refusal = error
            .downcast_ref::<Diagnostic>()
            .expect("Expected typed deployment diagnostic");
        assert_eq!(refusal.kind, kind, "{error:#}");
        assert_eq!(refusal.source.key.as_deref(), key, "{error:#}");
        assert!(!self.path().join("data").exists());
        refusal.clone()
    }
}

#[test]
fn active_role_bindings_distinguish_unknown_unbound_defunct_and_unsupported() {
    let fixture = Directory::role("fe");
    for (key, value, kind) in [
        (
            "not-a-real-key",
            "${ENV:CFG_3G_NOT_LOOKED_UP}",
            DiagnosticKind::UnknownKey,
        ),
        ("catalog.store", "memory", DiagnosticKind::WrongBinding),
        (
            "query.low-memory-killer.enabled",
            "true",
            DiagnosticKind::DefunctKey,
        ),
        (
            "sql.default-catalog",
            "ice",
            DiagnosticKind::Unsupported(Impact::Result),
        ),
        (
            "plugin.dir",
            "/usr/lib/trino/plugin",
            DiagnosticKind::Unsupported(Impact::Security),
        ),
        (
            "spiller-spill-path",
            "spill",
            DiagnosticKind::Unsupported(Impact::Persistence),
        ),
        (
            "join-distribution-type",
            "automatic",
            DiagnosticKind::Unsupported(Impact::Unclassified),
        ),
    ] {
        fixture.config("fe", &format!("{key}={value}\n"));
        let error = fixture.refuses("fe", kind, Some(key));
        assert_eq!(error.source.line, Some(4));
        assert!(!format!("{error}").contains("CFG_3G_NOT_LOOKED_UP"));
    }
}

#[test]
fn worker_exchange_buffers_use_positive_trino_data_sizes() {
    let fixture = Directory::role("be");
    let ResolvedServerLaunch::Be(default) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    assert_eq!(
        default.config.runtime.exchange_send_buffer_bytes,
        33_554_432
    );
    assert_eq!(default.config.runtime.partitioning_buffer_bytes, 33_554_432);
    assert_eq!(
        default
            .config
            .runtime
            .exchange_flow_limits()
            .unwrap()
            .receive_window_bytes(),
        33_554_432
    );

    fixture.config(
        "be",
        concat!(
            "exchange.max-buffer-size=1.5MB\n",
            "sink.max-buffer-size=256kB\n",
            "driver.max-page-partitioning-buffer-size=3MB\n",
        ),
    );
    let ResolvedServerLaunch::Be(explicit) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    assert_eq!(explicit.config.runtime.exchange_send_buffer_bytes, 262_144);
    assert_eq!(explicit.config.runtime.partitioning_buffer_bytes, 3_145_728);
    assert_eq!(
        explicit
            .config
            .runtime
            .exchange_flow_limits()
            .unwrap()
            .receive_window_bytes(),
        1_572_864
    );

    let coordinator = Directory::role("fe");
    for key in [
        "exchange.max-buffer-size",
        "sink.max-buffer-size",
        "driver.max-page-partitioning-buffer-size",
    ] {
        coordinator.config("fe", &format!("{key}=1MB\n"));
        coordinator.refuses("fe", DiagnosticKind::WrongBinding, Some(key));
        for invalid in ["0B", "-1B", "1.0XB"] {
            fixture.config("be", &format!("{key}={invalid}\n"));
            fixture.refuses("be", DiagnosticKind::InvalidValue, Some(key));
        }
    }
}

#[test]
fn coordinator_rejects_both_spellings_of_retired_automatic_restart_settings() {
    let fixture = Directory::role("fe");
    let sidecar = fixture.path().join("novarocks.properties");
    let original = fs::read_to_string(&sidecar).unwrap();
    for prefix in ["coordinator-workload", "frontend-workload"] {
        for suffix in [
            "restarts-per-work",
            "old-attempts-per-work",
            "old-attempts-limit",
            "logical-replacement-reservation-ms",
        ] {
            let key = format!("novarocks.runtime.{prefix}.{suffix}");
            fixture.write("novarocks.properties", format!("{original}{key}=1\n"));
            let refusal = fixture.refuses(
                "fe",
                DiagnosticKind::Unsupported(Impact::Result),
                Some(&key),
            );
            assert_eq!(refusal.source.path, sidecar.canonicalize().unwrap());
            assert_eq!(refusal.source.line, Some(2));
            assert!(
                refusal.to_string().contains(
                    "Remove this key. Failed statements are no longer restarted automatically."
                ),
                "{refusal}"
            );
        }
    }
    fixture.write("novarocks.properties", original);
    assert!(matches!(
        fixture.prepare("fe").unwrap(),
        ResolvedServerLaunch::Fe(_)
    ));
}

#[test]
fn worker_retired_exchange_keys_report_their_replacements() {
    let fixture = Directory::role("be");
    let sidecar = fixture.path().join("novarocks.properties");
    let original = fs::read_to_string(sidecar).unwrap();
    for (suffix, replacement) in [
        ("instance-floor-slots", "exchange.max-buffer-size"),
        ("instance-max-slots", "exchange.max-buffer-size"),
        ("floating-slots", "exchange.max-buffer-size"),
        ("stream-window", "exchange.max-buffer-size"),
        ("io-max-inflight-bytes", "sink.max-buffer-size"),
        (
            "max-transmit-batched-bytes",
            "driver.max-page-partitioning-buffer-size",
        ),
    ] {
        let key = format!("novarocks.runtime.exchange-{suffix}");
        fixture.write("novarocks.properties", format!("{original}{key}=1\n"));
        let refusal = fixture.refuses(
            "be",
            DiagnosticKind::Unsupported(Impact::Performance),
            Some(&key),
        );
        assert!(refusal.to_string().contains(replacement), "{refusal}");
    }
}

#[test]
fn worker_refuses_the_retired_batch_size_with_an_explicit_partitioning_budget() {
    let fixture = Directory::role("be");
    fixture.config("be", "driver.max-page-partitioning-buffer-size=1B\n");
    let sidecar = fixture.path().join("novarocks.properties");
    let original = fs::read_to_string(&sidecar).unwrap();
    let key = "novarocks.runtime.exchange-max-transmit-batched-bytes";
    fixture.write("novarocks.properties", format!("{original}{key}=1024\n"));
    let refusal = fixture.refuses(
        "be",
        DiagnosticKind::Unsupported(Impact::Performance),
        Some(key),
    );
    assert_eq!(refusal.source.path, sidecar.canonicalize().unwrap());
    assert_eq!(refusal.source.line, Some(2));
    let message = refusal.to_string();
    assert!(message.contains("Task output policy"), "{message}");
    assert!(
        message.contains("driver.max-page-partitioning-buffer-size in config.properties"),
        "{message}"
    );
}

#[test]
fn observation_properties_do_not_activate_private_references() {
    let fixture = Directory::role("fe");
    fixture.config(
        "fe",
        "tracing.enabled=${missing:trace}\nnode-scheduler.include-coordinator=false\n",
    );
    fixture.write("log.properties", "com.custom.logger=debug\n");
    assert!(fixture.prepare("fe").is_ok());
    assert!(!fixture.path().join("data").exists());
}

#[test]
fn explicit_security_plugin_replaces_default_path_even_when_missing() {
    let fixture = Directory::role("fe");
    let default = fixture.write("access-control.properties", "access-control.name=file\n");
    let denied = fixture.refuses(
        "fe",
        DiagnosticKind::UnsupportedPlugin(Impact::Security),
        None,
    );
    assert_eq!(denied.source.path, default.canonicalize().unwrap());

    fixture.config(
        "fe",
        "access-control.config-files=etc/security/selected.properties\n",
    );
    let missing = fixture.refuses("fe", DiagnosticKind::MissingFile, None);
    let file = fixture.write("security/selected.properties", "access-control.name=file\n");
    assert_eq!(missing.source.path, file.canonicalize().unwrap());
    let denied = fixture.refuses(
        "fe",
        DiagnosticKind::UnsupportedPlugin(Impact::Security),
        None,
    );
    assert_eq!(denied.source.path, file.canonicalize().unwrap());
}

#[test]
fn explicitly_requested_whole_query_protections_require_an_owner() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        for key in ["query.max-memory", "query.max-total-memory"] {
            fixture.config(role, &format!("{key}=20GB\n"));
            fixture.refuses(role, DiagnosticKind::UnfulfilledProtection, Some(key));
        }
    }
}

const SIMPLE_REST: &str = "connector.name=iceberg\niceberg.catalog.type=rest\niceberg.rest-catalog.uri=${ENV:CFG_3G_NOT_LOOKED_UP}\n";

#[test]
fn unused_worker_catalog_references_are_never_resolved() {
    let fixture = Directory::role("be");
    fixture.write("catalog/lake.properties", SIMPLE_REST);
    assert!(fixture.prepare("be").is_ok());
    assert!(!fixture.path().join("data").exists());
}

#[test]
fn role_secrets_replace_the_builtin_namespace() {
    let fixture = Directory::role("fe");
    fixture.write("catalog/lake.properties", SIMPLE_REST);
    fixture.write("secrets.toml", "");
    let missing = fixture
        .prepare("fe")
        .err()
        .expect("Expected undeclared namespace");
    assert!(
        format!("{missing:#}")
            .to_ascii_lowercase()
            .contains("undeclared")
    );
    assert!(!format!("{missing:#}").contains("CFG_3G_NOT_LOOKED_UP"));

    fixture.write(
        "secrets.toml",
        "[env]\nsecrets-provider.name = 'private-unsupported-provider'\n",
    );
    let invalid = fixture.refuses("fe", DiagnosticKind::UnsupportedSecretProvider, None);
    assert!(!format!("{invalid:#}").contains("private-unsupported-provider"));
}
