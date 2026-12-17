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
                "fe" => "",
                "be" => "novarocks.internal-communication.control-port=19082\n",
                _ => panic!("Unsupported test role {role}"),
            },
        );
    }

    fn prepare(&self, _role: &str) -> anyhow::Result<ResolvedServerLaunch> {
        self.prepare_launch(false)
    }

    fn prepare_launch(&self, preview: bool) -> anyhow::Result<ResolvedServerLaunch> {
        let mut options = vec![
            "run".to_owned(),
            "--etc-dir".to_owned(),
            self.path().display().to_string(),
        ];
        if preview {
            options.push("--print-config".to_owned());
        }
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
fn both_roles_apply_the_termination_minimum_before_rounding() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        for (setting, expected) in [
            ("", 60_000),
            ("task.termination-timeout=2s\n", 2_000),
            ("task.termination-timeout=1ms\n", 1),
            ("task.termination-timeout=1000us\n", 1),
            ("task.termination-timeout=1000000ns\n", 1),
            ("task.termination-timeout=0.001s\n", 1),
            ("task.termination-timeout=1.5ms\n", 2),
        ] {
            fixture.config(role, setting);
            let millis = match fixture.prepare(role).unwrap() {
                ResolvedServerLaunch::Fe(config) => {
                    config.config.runtime.task_termination_timeout_ms
                }
                ResolvedServerLaunch::Be(config) => {
                    config.config.runtime.task_termination_timeout_ms
                }
                _ => panic!("expected one role"),
            };
            assert_eq!(millis, expected, "{role} {setting}");
        }
        let key = "task.termination-timeout";
        for value in ["0ms", "-1s", "0.9ms", "999us", "999999ns", "unknown"] {
            fixture.config(role, &format!("{key}={value}\n"));
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(key));
        }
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
            assert_eq!(refusal.source.line, Some(original.lines().count() + 1));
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
    use novarocks_server_application::deployment_config::{ProtectionScope, ProtectionStatus};
    let fixture = Directory::role("fe");
    for (config, user, total) in [
        ("", 20, 40),
        ("query.max-memory=3GB\n", 3, 6),
        ("query.max-total-memory=25GB\n", 20, 25),
        ("query.max-memory=1GB\nquery.max-total-memory=3GB\n", 1, 3),
    ] {
        fixture.config("fe", config);
        let ResolvedServerLaunch::Fe(fe) = fixture.prepare("fe").unwrap() else {
            panic!("Expected FE")
        };
        for (key, amount) in [
            ("query.max-memory", user),
            ("query.max-total-memory", total),
        ] {
            let (_, report) = fe
                .memory_protections()
                .find(|(name, _)| *name == key)
                .unwrap();
            assert_eq!(report.status, ProtectionStatus::Satisfied);
            let actual = report.actual.as_ref().unwrap();
            assert_eq!(actual.scope, ProtectionScope::WholeQuery);
            assert_eq!(actual.bytes, amount * 1024_u64.pow(3));
        }
    }
    let fixture = Directory::role("be");
    for key in ["query.max-memory", "query.max-total-memory"] {
        fixture.config("be", &format!("{key}=20GB\n"));
        fixture.refuses("be", DiagnosticKind::UnfulfilledProtection, Some(key));
    }
}

#[test]
fn cluster_memory_policy_is_required_and_limits_obey_the_deployment_relation() {
    let fixture = Directory::role("fe");
    let key = "query.low-memory-killer.policy";
    for text in ["Total-Reservation", "total-reservation-on-blocked-nodes"] {
        fixture.config("fe", &format!("{key}={text}\n"));
        assert!(matches!(
            fixture.prepare("fe").unwrap(),
            ResolvedServerLaunch::Fe(_)
        ));
    }
    for text in ["none", "NoNe", "NONE", "other"] {
        fixture.config("fe", &format!("{key}={text}\n"));
        fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(key));
    }
    for (key, text) in [
        ("query.max-memory", "90%"),
        ("query.max-total-memory", "19GB"),
        ("query.max-memory", "9223372036854775807B"),
    ] {
        fixture.config("fe", &format!("{key}={text}\n"));
        fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(key));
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

#[test]
fn coordinator_prepares_shared_query_settings_and_rejects_retired_inputs() {
    let fixture = Directory::role("fe");
    fixture.config(
        "fe",
        concat!(
            "query.client.timeout=31s\nquery.max-length=504\n",
            "query.max-run-time=92s\nmax-recursion-depth=17\n",
            "sql.forced-session-time-zone=Asia/Shanghai\n"
        ),
    );
    let ResolvedServerLaunch::Fe(fe) = fixture.prepare("fe").unwrap() else {
        panic!("Expected FE")
    };
    assert_eq!(fe.config.query_settings.client_timeout.as_millis(), 31_000);
    assert_eq!(fe.config.query_settings.query_max_length.units(), 504);
    assert_eq!(
        fe.config.query_settings.forced_time_zone.unwrap().name(),
        "Asia/Shanghai"
    );
    for (key, value) in [
        ("sql.forced-session-time-zone", "Invalid/Zone"),
        ("query.client.timeout", "0.1s"),
        ("query.max-length", "1000000001"),
        ("max-recursion-depth", "0"),
        ("query.max-run-time", "-1m"),
    ] {
        fixture.config("fe", &format!("{key}={value}\n"));
        fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(key));
    }
    fixture.config("fe", "");
    for key in [
        "novarocks.local-client.port",
        "novarocks.local-client.user",
        "novarocks.local-client.default-time-zone",
    ] {
        fixture.write("novarocks.properties", format!("{key}=unused\n"));
        fixture.refuses("fe", DiagnosticKind::UnknownKey, Some(key));
    }
    let retired = "novarocks.public-source.novarocks.local-client.port";
    fixture.write("novarocks.properties", format!("{retired}=unused\n"));
    fixture.refuses("fe", DiagnosticKind::InvalidPublicSource, Some(retired));
}

#[test]
fn listener_preflight_checks_each_role_before_query_availability() {
    let insecure = "http-server.authentication.allow-insecure-over-http";
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        for (key, value, expected) in [
            (
                "http-server.http.enabled",
                "false",
                DiagnosticKind::InvalidValue,
            ),
            (
                "internal-communication.https.required",
                "true",
                DiagnosticKind::InvalidValue,
            ),
            (
                "http-server.net.max-idle-time",
                "-1s",
                DiagnosticKind::InvalidValue,
            ),
            (
                "http-server.net.max-idle-time",
                "1",
                DiagnosticKind::InvalidValue,
            ),
            (
                "http-server.net.max-idle-time",
                "9223372036854777856ms",
                DiagnosticKind::InvalidValue,
            ),
            (
                "http-server.authentication.type",
                "JWT",
                DiagnosticKind::Unsupported(Impact::Security),
            ),
        ] {
            fixture.config(role, &format!("{key}={value}\n"));
            fixture.refuses(role, expected, Some(key));
        }
        fixture.config(role, &format!("{insecure}=false\n"));
        if role == "fe" {
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(insecure));
        } else {
            fixture.prepare(role).unwrap();
        }
        fixture.config(
            role,
            &format!("{insecure}=false\nhttp-server.process-forwarded=true\n"),
        );
        fixture.prepare(role).unwrap();
        fixture.config(role, "http-server.https.enabled=true\n");
        let refusal = fixture.refuses(
            role,
            DiagnosticKind::MissingValue,
            Some("http-server.https.keystore.path"),
        );
        assert!(refusal.to_string().contains("PKCS#12 or JKS"));
        fixture.config(
            role,
            concat!(
                "http-server.https.enabled=true\n",
                "http-server.https.keystore.path=etc/secret-file.pem\n"
            ),
        );
        fixture.write("secret-file.pem", "secret-byte-sequence");
        let error = fixture.refuses(
            role,
            DiagnosticKind::InvalidValue,
            Some("http-server.https.keystore.path"),
        );
        assert!(!format!("{error:?}").contains("secret-"));
        fixture.config(
            role,
            concat!(
                "http-server.https.enabled=true\n",
                "internal-communication.https.required=true\n",
                "http-server.https.ssl-context.refresh-time=999.99ms\n"
            ),
        );
        fixture.refuses(
            role,
            DiagnosticKind::InvalidValue,
            Some("http-server.https.ssl-context.refresh-time"),
        );
    }
}

#[test]
fn automatic_http_certificate_changes_only_the_default_worker_reference_host() {
    for (http_tls, rpc_tls, explicit, source, expected) in [
        (false, true, "", "", "ip"),
        (true, false, "", "", "encoded"),
        (true, false, "", "IP", "ip"),
        (true, true, "fe.example.org", "IP", "fe.example.org"),
        (false, true, "", "IP_ENCODED_AS_HOSTNAME", "encoded"),
    ] {
        let fixture = Directory::role("be");
        let mut node =
            "node.environment=deployment_configuration\nnode.bind-ip=127.0.0.1\n".to_owned();
        if !explicit.is_empty() {
            node.push_str(&format!("node.internal-address={explicit}\n"));
        }
        if !source.is_empty() {
            node.push_str(&format!("node.internal-address-source={source}\n"));
        }
        fixture.write("node.properties", node);
        fixture.write("config.properties", format!(
            "coordinator=false\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\ndiscovery.uri=https://127.0.0.1:8443\nhttp-server.https.enabled={http_tls}\ninternal-communication.https.required={http_tls}\n"
        ));
        if rpc_tls {
            fixture.write(
                "novarocks.properties",
                "novarocks.internal-communication.transport=automatic\n",
            );
        }
        let ResolvedServerLaunch::Be(be) = fixture.prepare("be").unwrap() else {
            panic!("Expected BE")
        };
        let worker = be.rpc_trust.worker().unwrap();
        let host = worker.advertised_endpoint().reference_host();
        assert_eq!(host, worker.control_advertised_endpoint().reference_host());
        match expected {
            "ip" => assert!(host.is_ip()),
            "encoded" => {
                assert!(novarocks_rpc_trust::decode_ip_hostname(&host.to_string()).is_some())
            }
            name => assert_eq!(host.to_string(), name),
        }
    }
}

#[test]
fn selected_authentication_plugins_report_invalid_sources_without_reading_orphans() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        fixture.write(
            "password-authenticator.properties",
            "password-authenticator.name=ldap\n",
        );
        fixture.prepare(role).unwrap();
        fixture.config(role, "http-server.authentication.type=PASSWORD\n");
        fixture.refuses(
            role,
            DiagnosticKind::UnsupportedPlugin(Impact::Security),
            Some("password-authenticator.name"),
        );
        fixture.config(
            role,
            concat!(
                "http-server.authentication.type=PASSWORD\n",
                "password-authenticator.config-files=etc/one.properties,etc/two.properties\n",
            ),
        );
        fixture.write(
            "one.properties",
            "password-authenticator.name=file\nfile.password-file=etc/one.db\n",
        );
        fixture.write(
            "one.db",
            "a:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n",
        );
        fixture.refuses(role, DiagnosticKind::MissingFile, None);
        let second = fixture.write(
            "two.properties",
            "password-authenticator.name=file\nfile.password-file=etc/two.db\n",
        );
        fixture.write("two.db", "a:invalid-private-hash");
        let refusal = fixture.refuses(
            role,
            DiagnosticKind::InvalidValue,
            Some("file.password-file"),
        );
        assert_eq!(refusal.source.path, second.canonicalize().unwrap());
        assert_eq!(refusal.source.line, Some(2));
        assert!(!format!("{refusal:?}").contains("invalid-private-hash"));
        for (key, value) in [
            ("file.refresh-period", "0.99ms"),
            ("file.auth-token-cache.max-size", "-1"),
        ] {
            fixture.write("two.properties", format!("password-authenticator.name=file\nfile.password-file=etc/two.db\n{key}={value}\n"));
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(key));
        }
        fixture.config(
            role,
            concat!(
                "http-server.authentication.insecure.user-mapping.pattern=(.*)\n",
                "http-server.authentication.insecure.user-mapping.file=etc/mapping.json\n"
            ),
        );
        fixture.refuses(
            role,
            DiagnosticKind::InvalidValue,
            Some("http-server.authentication.insecure.user-mapping.pattern"),
        );
        fixture.config(role, "");
        fixture.write(
            "group-provider.properties",
            "group-provider.name=file\nfile.group-file=etc/groups\n",
        );
        fixture.refuses(role, DiagnosticKind::InvalidValue, Some("file.group-file"));
    }
}

#[test]
fn retired_state_store_keys_are_unknown_during_preview_and_startup() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        let sidecar = fixture.path().join("novarocks.properties");
        let initial = fs::read_to_string(sidecar).unwrap();
        for key in [
            "novarocks.application.state-store-policy.max-attempts",
            "novarocks.application.state-store-policy.operation-timeout-ms",
            "novarocks.state-store.cluster-id",
            "novarocks.state-store.limits.max-key-bytes",
            "novarocks.state-store.limits.max-page-size",
            "novarocks.state-store.limits.max-transaction-bytes",
            "novarocks.state-store.limits.max-transaction-operations",
            "novarocks.state-store.limits.max-value-bytes",
            "novarocks.state-store.limits.transaction-timeout-ms",
            "novarocks.state-store.path",
        ] {
            fixture.write("novarocks.properties", format!("{initial}{key}=1\n"));
            for preview in [true, false] {
                let error = fixture.prepare_launch(preview).err().expect("retired key");
                let diagnostic = error
                    .downcast_ref::<Diagnostic>()
                    .expect("typed diagnostic");
                assert_eq!(diagnostic.kind, DiagnosticKind::UnknownKey, "{error:#}");
                assert_eq!(diagnostic.source.key.as_deref(), Some(key));
                assert!(!fixture.path().join("data").exists());
            }
        }
    }
}

#[test]
fn roles_prepare_without_state_store_defaults_or_database_access() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        for preview in [true, false] {
            fixture.prepare_launch(preview).unwrap();
            assert!(!fixture.path().join("data").exists());
        }
        let legacy = fixture.write("data/novarocks/coordinator-state.sqlite", "untouched");
        for preview in [true, false] {
            fixture.prepare_launch(preview).unwrap();
            assert_eq!(fs::read_to_string(&legacy).unwrap(), "untouched");
        }
    }
}

#[test]
fn worker_range_cache_requires_integer_bytes_and_rejects_retired_controls() {
    const KEY: &str = "novarocks.runtime.cache.page-cache-capacity";
    const PORT: &str = "novarocks.internal-communication.control-port=19082\n";
    let fixture = Directory::role("be");
    for invalid in ["-1", "1.5", "64MB", "18446744073709551616"] {
        fixture.write("novarocks.properties", format!("{PORT}{KEY}={invalid}\n"));
        fixture.refuses("be", DiagnosticKind::InvalidValue, Some(KEY));
    }
    for (name, value, action) in [
        ("page-cache-enable", "false", "page-cache-capacity"),
        ("parquet-page-cache-enable", "false", "page-cache-capacity"),
        ("page-cache-evict-probability", "100", "LRU"),
        ("parquet-meta-cache-enable", "false", "metadata"),
        ("parquet-meta-cache-ttl-seconds", "60", "TTL"),
    ] {
        let retired = format!("novarocks.runtime.cache.{name}");
        for setting in ["", "novarocks.runtime.cache.page-cache-capacity=67108864\n"] {
            fixture.write(
                "novarocks.properties",
                format!("{PORT}{setting}{retired}={value}\n"),
            );
            let error = fixture.refuses(
                "be",
                DiagnosticKind::Unsupported(Impact::ResourceProtection),
                Some(&retired),
            );
            assert!(error.to_string().contains(action), "{error}");
        }
    }
    let fe = Directory::role("fe");
    fe.write("novarocks.properties", format!("{KEY}=1\n"));
    fe.refuses("fe", DiagnosticKind::WrongBinding, Some(KEY));
}

#[test]
fn mv_reconciliation_uses_positive_coordinator_milliseconds() {
    const KEY: &str = "novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms";
    let fe = Directory::role("fe");
    for (text, expected) in [(String::new(), 600_000), (format!("{KEY}=1234\n"), 1234)] {
        fe.write("novarocks.properties", text);
        let ResolvedServerLaunch::Fe(launch) = fe.prepare("fe").unwrap() else {
            panic!("expected coordinator")
        };
        assert_eq!(
            launch
                .config
                .runtime
                .mv_rewrite_index_reconciliation_interval_ms,
            expected
        );
        assert!(fe.prepare_launch(true).is_ok());
    }
    for bad in ["0", "18446744073709551616", "1s"] {
        fe.write("novarocks.properties", format!("{KEY}={bad}\n"));
        for preview in [false, true] {
            assert!(
                fe.prepare_launch(preview).is_err(),
                "{bad}, preview={preview}"
            );
        }
    }
    let be = Directory::role("be");
    be.write(
        "novarocks.properties",
        format!("novarocks.internal-communication.control-port=19082\n{KEY}=1\n"),
    );
    assert!(be.prepare("be").is_err());
}
