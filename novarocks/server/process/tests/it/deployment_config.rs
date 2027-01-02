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

use novarocks_server_process::deployment_config::{Diagnostic, DiagnosticKind, Impact};
use novarocks_server_process::launch::{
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

    fn role_with_node_id(role: &str) -> Self {
        // Compare preview and startup on the same node, including its identity.
        let fixture = Self::role(role);
        let node = fs::read_to_string(fixture.path().join("node.properties")).unwrap();
        fixture.write("node.properties", format!("{node}node.id=cache-{role}\n"));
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
            "optimizer.force-single-node-output",
            "true",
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
fn both_roles_accept_a_shutdown_grace_period_and_only_workers_use_it() {
    let key = "shutdown.grace-period";
    let worker = Directory::role("be");
    for (setting, expected) in [
        ("", 120_000),
        ("shutdown.grace-period=0s\n", 0),
        ("shutdown.grace-period=90s\n", 90_000),
    ] {
        worker.config("be", setting);
        let ResolvedServerLaunch::Be(config) = worker.prepare("be").unwrap() else {
            panic!("expected Worker")
        };
        let millis = config.config.runtime.shutdown_grace_period_ms;
        assert_eq!(millis, expected, "{setting}");
    }
    let coordinator = Directory::role("fe");
    coordinator.config("fe", "shutdown.grace-period=90s\n");
    let ResolvedServerLaunch::Fe(config) = coordinator.prepare("fe").unwrap() else {
        panic!("expected Coordinator")
    };
    assert_eq!(config.config.runtime.shutdown_grace_period_ms, 120_000);
    for (role, fixture) in [("fe", coordinator), ("be", worker)] {
        for value in ["-1s", "unknown"] {
            fixture.config(role, &format!("{key}={value}\n"));
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(key));
        }
    }
}

#[test]
fn worker_exchange_target_and_hard_limit_follow_the_receiving_role() {
    const SOFT: &str = "exchange.max-response-size";
    const HARD: &str = "exchange.http-client.max-response-content-length";
    const ALIAS: &str = "exchange.http-client.max-content-length";
    let fixture = Directory::role("be");
    for (settings, soft, hard) in [
        (String::new(), 16 << 20, 64 << 20),
        (format!("{SOFT}=1MB\n{HARD}=128MB\n"), 1 << 20, 128 << 20),
        (format!("{SOFT}=1.5MB\n{ALIAS}=512kB\n"), 1_572_864, 524_288),
    ] {
        fixture.config("be", &settings);
        for preview in [true, false] {
            let ResolvedServerLaunch::Be(worker) = fixture.prepare_launch(preview).unwrap() else {
                panic!("expected Worker")
            };
            let ingress = &worker.config.runtime.native_ingress;
            assert_eq!(ingress.exchange.response_size, soft);
            assert_eq!(ingress.exchange.content_length, hard);
            assert_eq!(
                ingress.exchange.target_bytes().get() as usize,
                soft.min(hard)
            );
            assert_eq!(ingress.ordinary_request_max_bytes, 64 << 20);
            assert_eq!(
                worker
                    .config
                    .runtime
                    .exchange_flow_limits()
                    .unwrap()
                    .max_unit_payload_bytes(),
                hard - novarocks_rpc_codec::exchange_unit_codec::max_delivery_non_payload_bytes()
            );
        }
    }
    for (key, size) in [(SOFT, "1048575B"), (HARD, "1B"), (HARD, "4GB")] {
        fixture.config("be", &format!("{key}={size}\n"));
        fixture.refuses("be", DiagnosticKind::InvalidValue, Some(key));
        assert!(fixture.prepare_launch(true).is_err());
    }
    fixture.config("be", &format!("{ALIAS}=32MB\n{HARD}=32MB\n"));
    let error = fixture.prepare("be").err().unwrap();
    assert_eq!(
        error.downcast_ref::<Diagnostic>().unwrap().kind,
        DiagnosticKind::AliasConflict
    );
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
    assert_eq!(
        default.config.runtime.local_exchange_buffer_bytes,
        134_217_728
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
            "task.max-local-exchange-buffer-size=1B\n",
            "exchange.max-buffer-size=1.5MB\n",
            "sink.max-buffer-size=256kB\n",
            "driver.max-page-partitioning-buffer-size=3MB\n",
        ),
    );
    let ResolvedServerLaunch::Be(explicit) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    assert_eq!(explicit.config.runtime.exchange_send_buffer_bytes, 262_144);
    assert_eq!(explicit.config.runtime.local_exchange_buffer_bytes, 1);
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
        "task.max-local-exchange-buffer-size",
        "exchange.max-response-size",
        "exchange.http-client.max-response-content-length",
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
fn unknown_role_properties_keep_their_source_without_resolving_references() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        let sidecar = fixture.path().join("novarocks.properties");
        let initial = fs::read_to_string(&sidecar).unwrap();
        for (key, kind) in [
            ("novarocks.runtime.unknown", DiagnosticKind::UnknownKey),
            (
                "novarocks.public-source.unknown",
                DiagnosticKind::InvalidPublicSource,
            ),
        ] {
            fixture.write(
                "novarocks.properties",
                format!("{initial}{key}=${{ENV:UNRESOLVED_PRIVATE_VALUE}}\n"),
            );
            for preview in [true, false] {
                let error = fixture.prepare_launch(preview).err().expect("unknown key");
                let diagnostic = error
                    .downcast_ref::<Diagnostic>()
                    .expect("typed diagnostic");
                assert_eq!(diagnostic.kind, kind, "{error:#}");
                assert_eq!(diagnostic.source.key.as_deref(), Some(key));
                assert_eq!(diagnostic.source.path, sidecar.canonicalize().unwrap());
                assert_eq!(diagnostic.source.line, Some(initial.lines().count() + 1));
                assert!(!format!("{error:#}").contains("UNRESOLVED_PRIVATE_VALUE"));
                assert!(!fixture.path().join("data").exists());
            }
        }
    }
}

#[test]
fn coordinator_prepares_heartbeat_settings() {
    let fixture = Directory::role("fe");
    fixture.write(
        "novarocks.properties",
        concat!(
            "novarocks.cluster.heartbeat-interval-ms=2000\n",
            "novarocks.cluster.heartbeat-timeout-retries=5\n",
        ),
    );
    let ResolvedServerLaunch::Fe(fe) = fixture.prepare("fe").unwrap() else {
        panic!("Expected coordinator role configuration");
    };
    assert_eq!(fe.config.cluster.heartbeat_interval_ms(), 2000);
    assert_eq!(fe.config.cluster.heartbeat_timeout_retries(), 5);
}

#[test]
fn worker_prepares_compute_and_scan_settings() {
    let fixture = Directory::role("be");
    let ResolvedServerLaunch::Be(default) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    let runtime = &default.config.runtime;
    assert_eq!(runtime.data_runtime_worker_threads, 0);
    assert_eq!(runtime.data_runtime_max_blocking_threads, 64);
    assert_eq!(runtime.scan_io_worker_threads, 0);
    assert_eq!(runtime.scan_io_max_blocking_threads, 16);
    assert_eq!(runtime.scan_range_process_window, 16);
    assert_eq!(runtime.scan_range_source_window, 4);
    assert_eq!(runtime.scan_range_queue_capacity, 128);
    assert_eq!(runtime.prefetch_input_bytes_per_stream, 64 * 1024 * 1024);
    assert_eq!(runtime.prefetch_max_candidates, 4);
    assert_eq!(runtime.prefetch_pause_release_ms, 500);
    assert_eq!(runtime.prefetch_rearm_ms, 500);
    assert_eq!(runtime.prefetch_progress_bucket_ms, 100);

    fixture.write(
        "novarocks.properties",
        concat!(
            "novarocks.internal-communication.control-port=19082\n",
            "novarocks.runtime.data-runtime-worker-threads=6\n",
            "novarocks.runtime.data-runtime-max-blocking-threads=99\n",
            "novarocks.runtime.scan-io-worker-threads=3\n",
            "novarocks.runtime.scan-io-max-blocking-threads=12\n",
            "novarocks.runtime.scan-range-process-window=10\n",
            "novarocks.runtime.scan-range-source-window=2\n",
            "novarocks.runtime.scan-range-queue-capacity=32\n",
            "novarocks.runtime.prefetch-input-bytes-per-stream=1048576\n",
            "novarocks.runtime.prefetch-max-candidates=2\n",
            "novarocks.runtime.prefetch-pause-release-ms=200\n",
            "novarocks.runtime.prefetch-rearm-ms=300\n",
            "novarocks.runtime.prefetch-progress-bucket-ms=100\n",
        ),
    );
    let ResolvedServerLaunch::Be(worker) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    let runtime = &worker.config.runtime;
    assert_eq!(runtime.data_runtime_worker_threads, 6);
    assert_eq!(runtime.data_runtime_max_blocking_threads, 99);
    assert_eq!(runtime.actual_scan_io_threads(), 3);
    assert_eq!(runtime.scan_io_max_blocking_threads, 12);
    assert_eq!(runtime.scan_range_process_window, 10);
    assert_eq!(runtime.scan_range_source_window, 2);
    assert_eq!(runtime.scan_range_queue_capacity, 32);
    assert_eq!(runtime.prefetch_input_bytes_per_stream, 1_048_576);
    assert_eq!(runtime.prefetch_max_candidates, 2);
    assert_eq!(runtime.prefetch_pause_release_ms, 200);
    assert_eq!(runtime.prefetch_rearm_ms, 300);
    assert_eq!(runtime.prefetch_progress_bucket_ms, 100);
}

#[test]
fn worker_prepares_exchange_and_ingress_limits() {
    let fixture = Directory::role("be");
    fixture.write(
        "novarocks.properties",
        concat!(
            "novarocks.internal-communication.control-port=19082\n",
            "novarocks.runtime.coordination-runtime-worker-threads=2\n",
            "novarocks.runtime.exchange-transport-timeout-ms=71\n",
            "novarocks.runtime.internal-communication-ingress.worker-threads=12\n",
            "novarocks.runtime.internal-communication-ingress.max-blocking-threads=16\n",
            "novarocks.runtime.internal-communication-ingress.control-worker-threads=6\n",
            "novarocks.runtime.internal-communication-ingress.control-request-max-bytes=524288\n",
        ),
    );
    let ResolvedServerLaunch::Be(worker) = fixture.prepare("be").unwrap() else {
        panic!("Expected worker role configuration");
    };
    let runtime = &worker.config.runtime;
    assert_eq!(
        runtime.exchange_flow_limits().unwrap().transport_timeout(),
        std::time::Duration::from_millis(71)
    );
    let ingress = &runtime.native_ingress;
    assert_eq!(ingress.worker_threads, 12);
    assert_eq!(ingress.max_blocking_threads, 16);
    assert_eq!(runtime.coordination_runtime_worker_threads.get(), 2);
    assert_eq!(ingress.control_worker_threads, 6);
    assert_eq!(ingress.control_request_max_bytes, 512 * 1024);
}

#[test]
fn role_preflight_validates_rpc_timeouts_and_ingress_capacity() {
    for (role, setting, field) in [
        (
            "fe",
            "query-control-task-update-rpc-timeout-ms=0",
            "query_control_task_update_rpc_timeout_ms",
        ),
        (
            "be",
            "exchange-transport-timeout-ms=0",
            "exchange_transport_timeout_ms",
        ),
        (
            "be",
            "internal-communication-ingress.max-blocking-threads=0",
            "max_blocking_threads",
        ),
    ] {
        let fixture = Directory::role(role);
        let initial = fs::read_to_string(fixture.path().join("novarocks.properties")).unwrap();
        fixture.write(
            "novarocks.properties",
            format!("{initial}novarocks.runtime.{setting}\n"),
        );
        let error = fixture
            .prepare(role)
            .err()
            .expect("invalid runtime settings");
        assert!(format!("{error:#}").contains(field), "{error:#}");
        assert!(!fixture.path().join("data").exists());
    }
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
        DiagnosticKind::MissingValue,
        Some("security.config-file"),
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
        DiagnosticKind::MissingValue,
        Some("security.config-file"),
    );
    assert_eq!(denied.source.path, file.canonicalize().unwrap());
}

#[test]
fn explicitly_requested_whole_query_protections_require_an_owner() {
    use novarocks_server_process::deployment_config::{ProtectionScope, ProtectionStatus};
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

const CACHE_HOSTS: &str = "node-scheduler.cache-preferred-hosts-count";
const LOCAL_SCHEDULING: &str = "node-scheduler.optimized-local-scheduling";

#[test]
fn split_preferences_are_independent_of_worker_settings_and_cluster_size() {
    let fe = Directory::role("fe");
    let be = Directory::role("be");
    for (count, enabled, worker) in [
        (None, None, None),
        (Some(1), Some(true), Some(false)),
        (Some(2), Some(false), Some(true)),
        (Some(4), None, Some(false)),
        (Some(2_147_483_647_usize), Some(true), None),
    ] {
        let scheduling = |setting: Option<bool>| {
            setting.map_or_else(String::new, |v| format!("{LOCAL_SCHEDULING}={v}\n"))
        };
        let mut settings = scheduling(enabled);
        if let Some(n) = count {
            settings.push_str(&format!("{CACHE_HOSTS}={n}\n"));
        }
        fe.config("fe", &settings);
        be.config("be", &scheduling(worker));
        for preview in [false, true] {
            let ResolvedServerLaunch::Be(_) = be.prepare_launch(preview).unwrap() else {
                panic!("expected BE")
            };
            let ResolvedServerLaunch::Fe(role) = fe.prepare_launch(preview).unwrap() else {
                panic!("expected FE")
            };
            let runtime = &role.config.runtime;
            assert_eq!(runtime.cache_preferred_hosts_count, count.unwrap_or(2));
            assert_eq!(runtime.optimized_local_scheduling, enabled.unwrap_or(true));
        }
    }
}

#[test]
fn split_preferences_validate_the_role_and_value_even_when_disabled() {
    use DiagnosticKind::{InvalidValue, WrongBinding};
    for (role, key, value, kind) in [
        ("be", CACHE_HOSTS, "2", WrongBinding),
        ("fe", CACHE_HOSTS, "0", InvalidValue),
        ("fe", CACHE_HOSTS, "-1", InvalidValue),
        ("fe", CACHE_HOSTS, "1.5", InvalidValue),
        ("fe", CACHE_HOSTS, "2147483648", InvalidValue),
        ("fe", LOCAL_SCHEDULING, "yes", InvalidValue),
        ("be", LOCAL_SCHEDULING, "0", InvalidValue),
    ] {
        let fixture = Directory::role_with_node_id(role);
        let mut settings = String::new();
        if key == CACHE_HOSTS {
            settings.push_str(&format!("{LOCAL_SCHEDULING}=false\n"));
        }
        settings.push_str(&format!("{key}={value}\n"));
        fixture.config(role, &settings);
        let error = fixture.refuses(role, kind, Some(key));
        let line = if role == "fe" { 3 } else { 4 } + settings.lines().count();
        assert_eq!(error.source.line, Some(line));
        assert!(error.source.path.ends_with("config.properties"));
        let preview = fixture.prepare_launch(true).err().expect("preview refused");
        assert_eq!(preview.downcast_ref::<Diagnostic>(), Some(&error));
    }
}

#[test]
fn retry_policy_only_allows_none_on_the_coordinator() {
    let fe = Directory::role("fe");
    fe.config("fe", "retry-policy=NONE\n");
    assert!(matches!(
        fe.prepare_launch(true).unwrap(),
        ResolvedServerLaunch::Fe(_)
    ));
    for value in ["QUERY", "TASK"] {
        fe.config("fe", &format!("retry-policy={value}\n"));
        fe.refuses("fe", DiagnosticKind::InvalidValue, Some("retry-policy"));
    }
}

#[test]
fn join_defaults_are_coordinator_settings_and_validate_at_the_source() {
    let fe = Directory::role("fe");
    let be = Directory::role("be");
    for values in [
        "",
        "join-distribution-type=bRoAdCaSt\njoin-max-broadcast-table-size=0B\n",
        "join-distribution-type=PARTITIONED\njoin-max-broadcast-table-size=1.5MB\n",
        "join-distribution-type=AUTOMATIC\njoin-max-broadcast-table-size=100MB\n",
        "optimizer.join-reordering-strategy=nOnE\noptimizer.max-reordered-joins=2\n",
        "optimizer.join-reordering-strategy=ELIMINATE_CROSS_JOINS\noptimizer.max-reordered-joins=62\n",
    ] {
        fe.config("fe", values);
        for preview in [false, true] {
            assert!(matches!(
                fe.prepare_launch(preview).unwrap(),
                ResolvedServerLaunch::Fe(_)
            ));
        }
    }
    for (key, valid, invalid) in [
        ("join-distribution-type", "AUTOMATIC", &["random", ""][..]),
        (
            "join-max-broadcast-table-size",
            "0B",
            &["-1B", "5XB", "8EB"][..],
        ),
        (
            "optimizer.join-reordering-strategy",
            "NONE",
            &["COST_BASED", ""][..],
        ),
        (
            "optimizer.max-reordered-joins",
            "8",
            &["1", "63", "-1", "2.5", ""][..],
        ),
    ] {
        be.config("be", &format!("{key}={valid}\n"));
        assert_eq!(
            be.refuses("be", DiagnosticKind::WrongBinding, Some(key))
                .source
                .line,
            Some(5)
        );
        for value in invalid {
            fe.config("fe", &format!("{key}={value}\n"));
            assert_eq!(
                fe.refuses("fe", DiagnosticKind::InvalidValue, Some(key))
                    .source
                    .line,
                Some(4)
            );
        }
    }
}

#[test]
fn both_roles_validate_boolean_planning_switches() {
    for key in [
        "optimizer.optimize-metadata-queries",
        "optimizer.skip-redundant-sort",
        "distributed-sort",
        "optimizer.optimize-top-n-ranking",
        "optimizer.optimize-top-n-row-number",
    ] {
        for role in ["fe", "be"] {
            let fixture = Directory::role(role);
            for settings in ["", "true", "FALSE"] {
                let line = match settings {
                    "" => String::new(),
                    value => format!("{key}={value}\n"),
                };
                fixture.config(role, &line);
                fixture.prepare(role).unwrap();
            }
            for value in ["1", "yes", ""] {
                fixture.config(role, &format!("{key}={value}\n"));
                let error = fixture.refuses(role, DiagnosticKind::InvalidValue, Some(key));
                assert!(error.source.path.ends_with("config.properties"));
            }
        }
    }
}

#[test]
fn optimize_top_n_ranking_rejects_conflicting_spellings_on_both_roles() {
    let canonical = "optimizer.optimize-top-n-ranking";
    let alias = "optimizer.optimize-top-n-row-number";
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        fixture.config(role, &format!("{canonical}=true\n{alias}=false\n"));
        fixture.refuses(role, DiagnosticKind::AliasConflict, Some(alias));
    }
}

#[test]
fn coordinator_prepares_shared_query_settings() {
    let fixture = Directory::role("fe");
    fixture.config(
        "fe",
        concat!(
            "query.client.timeout=31s\nquery.max-length=504\n",
            "query.max-run-time=92s\nquery.max-planning-time=0.5ms\nmax-recursion-depth=17\nhide-inaccessible-columns=true\n",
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
        ("hide-inaccessible-columns", "yes"),
        ("max-recursion-depth", "0"),
        ("query.max-run-time", "-1m"),
        ("query.max-planning-time", "-1m"),
        ("query.max-planning-time", "10"),
        ("query.max-planning-time", "1e25d"),
        ("query-manager.required-workers", "0"),
        ("query-manager.required-workers", "-1"),
        ("query-manager.required-workers", "2147483648"),
        ("query-manager.required-workers-max-wait", "-1s"),
        ("query-manager.required-workers-max-wait", "10"),
    ] {
        fixture.config("fe", &format!("{key}={value}\n"));
        fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(key));
    }
}

#[test]
fn query_detail_settings_belong_to_the_coordinator() {
    let fixture = Directory::role("be");
    for key in ["query.max-history", "query.reported-rule-stats-limit"] {
        fixture.config("be", &format!("{key}=10\n"));
        fixture.refuses(
            "be",
            DiagnosticKind::Unsupported(Impact::Unclassified),
            Some(key),
        );
    }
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
        ] {
            fixture.config(role, &format!("{key}={value}\n"));
            fixture.refuses(role, expected, Some(key));
        }
        fixture.config(role, "http-server.authentication.type=OAUTH2\n");
        if role == "fe" {
            fixture.refuses(
                role,
                DiagnosticKind::MissingValue,
                Some("http-server.authentication.oauth2.issuer"),
            );
            fixture.config(role,"http-server.authentication.type=OAUTH2\nhttp-server.authentication.oauth2.issuer=https://issuer.example\nhttp-server.authentication.oauth2.client-id=fe\nhttp-server.authentication.oauth2.client-secret=synthetic\n");
            fixture.prepare(role).unwrap();
        } else {
            fixture.refuses(
                role,
                DiagnosticKind::Unsupported(Impact::Security),
                Some("http-server.authentication.type"),
            );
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
                assert!(novarocks_cluster_types::decode_ip_hostname(&host.to_string()).is_some())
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
            "password-authenticator.name=unsupported\n",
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
        fixture.write(
            "mapping.json",
            r#"{"rules":[{"pattern":"(.+)@corp"},{"pattern":"(hidden|.*)*"}]}"#,
        );
        fixture.config(
            role,
            "http-server.authentication.insecure.user-mapping.file=etc/mapping.json\n",
        );
        let refusal = fixture.refuses(
            role,
            DiagnosticKind::InvalidValue,
            Some("http-server.authentication.insecure.user-mapping.file"),
        );
        let content = refusal.content.as_ref().unwrap();
        assert_eq!(content.path.as_deref(), Some("rules[1].pattern"));
        assert!(content.reason.contains("empty string"), "{refusal}");
        assert!(refusal.to_string().contains("rules[1].pattern"));
        assert!(!format!("{refusal:?}").contains("hidden"));
        fixture.config(role, "");
        fixture.write(
            "group-provider.properties",
            "group-provider.name=file\nfile.group-file=etc/groups\n",
        );
        fixture.refuses(role, DiagnosticKind::InvalidValue, Some("file.group-file"));
    }
}

const GROUPS: &str = "resource-groups.properties";
const MANAGER_KEY: &str = "resource-groups.configuration-manager";
const GROUP_FILE_KEY: &str = "resource-groups.config-file";
const UNSUPPORTED_GROUPS: DiagnosticKind =
    DiagnosticKind::UnsupportedPlugin(Impact::ResourceProtection);

#[test]
fn only_a_selected_coordinator_file_is_a_resource_group_configuration() {
    let worker = Directory::role("be");
    worker.write(GROUPS, "not a = selected\\u00zz file\n");
    worker.prepare("be").unwrap();

    let coordinator = Directory::role("fe");
    coordinator.write("resource-groups.json", "not JSON");
    coordinator.prepare("fe").unwrap();
    fs::create_dir(coordinator.path().join(GROUPS)).unwrap();
    coordinator.refuses(
        "fe",
        DiagnosticKind::UnreadableFile(std::io::ErrorKind::IsADirectory),
        None,
    );
}

#[test]
fn resource_group_properties_select_one_file_manager_and_one_file() {
    use DiagnosticKind::{MissingFile, MissingValue, UnknownKey};
    let fixture = Directory::role("fe");
    let manager = format!("{MANAGER_KEY}=file\n");
    for (text, kind, key, line) in [
        (String::new(), MissingValue, MANAGER_KEY, None),
        (
            format!("{MANAGER_KEY}=\n"),
            MissingValue,
            MANAGER_KEY,
            Some(1),
        ),
        (
            format!("{MANAGER_KEY}=db\nresource-groups.config-db-url=hidden\n"),
            UNSUPPORTED_GROUPS,
            MANAGER_KEY,
            Some(1),
        ),
        // The name is used before references are resolved.
        (
            format!("{MANAGER_KEY}=${{ENV:CFG_RG_NOT_LOOKED_UP}}\n"),
            UNSUPPORTED_GROUPS,
            MANAGER_KEY,
            Some(1),
        ),
        (manager.clone(), MissingValue, GROUP_FILE_KEY, None),
        (
            format!("{manager}{GROUP_FILE_KEY}=\n"),
            MissingValue,
            GROUP_FILE_KEY,
            Some(2),
        ),
        (
            format!("{manager}{GROUP_FILE_KEY}=etc/absent.json\nresource-groups.refresh=1s\n"),
            UnknownKey,
            "resource-groups.refresh",
            Some(3),
        ),
        (
            format!(
                "{manager}{GROUP_FILE_KEY}=etc/first.json\n\n{GROUP_FILE_KEY}=etc/absent.json\n"
            ),
            MissingFile,
            GROUP_FILE_KEY,
            Some(4),
        ),
    ] {
        fixture.write(GROUPS, &text);
        let refusal = fixture.refuses("fe", kind, Some(key));
        assert_eq!(refusal.source.line, line, "{text}");
        assert_eq!(refusal.content, None, "{text}");
        assert!(!format!("{refusal:?}").contains("hidden"));
    }
}

#[test]
fn resource_group_file_paths_follow_the_role_directories() {
    const VALID: &str =
        r#"{"rootGroups":[{"name":"a","hardConcurrencyLimit":1}],"selectors":[{"group":"a"}]}"#;
    let fixture = Directory::role("fe");
    let select = |path: &str| {
        fixture.write(
            GROUPS,
            format!("{MANAGER_KEY}=file\n{GROUP_FILE_KEY}={path}\n"),
        )
    };
    let elsewhere = tempfile::tempdir().unwrap();
    let absolute = elsewhere.path().join("groups.json");
    fs::write(&absolute, VALID).unwrap();
    fixture.write("groups.json", VALID);
    for path in [
        "etc/groups.json",
        "./etc/groups.json",
        absolute.to_str().unwrap(),
    ] {
        select(path);
        fixture.prepare("fe").unwrap();
    }
    // Other relative paths belong to the data directory, which has no file.
    select("groups.json");
    fixture.refuses("fe", DiagnosticKind::MissingFile, Some(GROUP_FILE_KEY));

    let data = tempfile::tempdir().unwrap();
    fs::write(data.path().join("groups.json"), VALID).unwrap();
    fixture.write(
        "node.properties",
        format!(
            "node.environment=deployment_configuration\nnode.data-dir={}\nnode.bind-ip=127.0.0.1\nnode.internal-address=127.0.0.1\n",
            data.path().display()
        ),
    );
    fixture.prepare("fe").unwrap();
}

#[test]
fn resource_group_content_errors_name_the_property_and_the_field() {
    let fixture = Directory::role("fe");
    let broken = r#"{"rootGroups":[{"name":"a","hardConcurrencyLimit":1}],"selectors":[{"group":"a"},{"source":"(?=x)y","group":"a"}]}"#;
    let file = fixture.write("groups.json", broken);
    fixture.write(
        GROUPS,
        format!("{MANAGER_KEY}=file\n{GROUP_FILE_KEY}=etc/groups.json\n"),
    );
    let refusal = fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(GROUP_FILE_KEY));
    assert_eq!(refusal.source.line, Some(2));
    let content = refusal.content.as_ref().unwrap();
    assert_eq!(content.path.as_deref(), Some("selectors[1].source"));
    assert!(content.reason.contains("Lookahead"), "{refusal}");
    assert_eq!(content.file, Some(file.canonicalize().unwrap()));

    fixture.write("groups.json", "{\n  \"rootGroups\": [,]}");
    let refusal = fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(GROUP_FILE_KEY));
    let content = refusal.content.unwrap();
    assert_eq!((content.path, content.line), (None, Some(2)));

    // A referenced path is private, but the field inside the file is not.
    let name = std::env::var("CARGO_PKG_NAME").expect("Cargo sets the package name for tests");
    fixture.write(&format!("{name}.json"), broken);
    fixture.write(
        GROUPS,
        format!("{MANAGER_KEY}=file\n{GROUP_FILE_KEY}=etc/${{ENV:CARGO_PKG_NAME}}.json\n"),
    );
    let refusal = fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(GROUP_FILE_KEY));
    for text in [refusal.to_string(), format!("{refusal:?}")] {
        assert!(text.contains("selectors[1].source"), "{text}");
        assert!(
            !text.contains("CARGO_PKG_NAME") && !text.contains(&name),
            "{text}"
        );
    }
}

#[test]
fn resource_group_quotas_are_prepared_for_both_preview_and_startup() {
    let fixture = Directory::role("fe");
    fixture.write(
        GROUPS,
        format!("{MANAGER_KEY}=file\n{GROUP_FILE_KEY}=etc/groups.json\n"),
    );
    fixture.write("groups.json",r#"{
        "cpuQuotaPeriod":"4s", "physicalDataScanQuotaPeriod":"6s",
        "rootGroups":[
            {"name":"jobs","hardConcurrencyLimit":2,"softCpuLimit":"2s","hardCpuLimit":"4s","hardPhysicalDataScanLimit":"12MB"},
            {"name":"bad","hardConcurrencyLimit":2,"hardCpuLimit":"1e20ms"}
        ],
        "selectors":[{"source":"invalid","group":"bad"},{"group":"jobs"}]
    }"#);
    for preview in [true, false] {
        fixture.prepare_launch(preview).unwrap();
    }
}

#[test]
fn documented_resource_groups_prepare_in_preview_and_startup() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../../novarocks/resource/file-resource-groups/tests/it/fixtures/trino-484/resource-groups-example.json",
    );
    let fixture = Directory::role("fe");
    fixture.write("groups.json", fs::read(example).unwrap());
    fixture.write(
        GROUPS,
        format!("{MANAGER_KEY}=file\n{GROUP_FILE_KEY}=etc/groups.json\n"),
    );
    fixture.prepare_launch(true).unwrap();
    fixture.prepare("fe").unwrap();
}

#[test]
fn roles_prepare_without_creating_data_directories() {
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        for preview in [true, false] {
            fixture.prepare_launch(preview).unwrap();
            assert!(!fixture.path().join("data").exists());
        }
    }
}

#[test]
fn cache_manager_matches_preview_for_automatic_and_explicit_memory_on_each_role() {
    use std::time::Duration;

    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        let memory = |preview| match fixture.prepare_launch(preview).unwrap() {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => {
                role.config.prepared_cache_managers.memory
            }
            _ => panic!("expected one role"),
        };
        fixture.write("unselected.properties", "malformed=\\u00xz\n");
        for preview in [true, false] {
            let config = memory(preview);
            assert_eq!(config.max_size(1_049), 20);
            assert_eq!(config.max_content_length, 8 * 1024 * 1024);
            assert_eq!(config.ttl, Duration::from_secs(3600));
        }
        fixture.config(
            role,
            concat!(
                "cache-manager.config-files=etc/unselected.properties\n",
                "cache-manager.config-files= , etc/selected.properties, ,\n",
            ),
        );
        fixture.write(
            "selected.properties",
            concat!(
                "cache-manager.name=memory\n",
                "fs.memory-cache.max-size=2%\n",
                "fs.memory-cache.max-size=0B\n",
                "fs.memory-cache.max-content-length=15MB\n",
                "fs.memory-cache.ttl=0s\n",
            ),
        );
        for preview in [true, false] {
            let config = memory(preview);
            assert_eq!(config.max_size(1_049), 0);
            assert_eq!(config.max_content_length, 15 * 1024 * 1024);
            assert!(config.ttl.is_zero());
        }
        fixture.write(
            "selected.properties",
            concat!(
                "cache-manager.name=memory\n",
                "fs.memory-cache.max-size=1.5MB\n",
                "fs.memory-cache.ttl=1500us\n",
            ),
        );
        let config = memory(true);
        assert_eq!(config.max_size(1_049), 1_572_864);
        assert_eq!(config.max_content_length, 8 * 1024 * 1024);
        assert_eq!(config.ttl, Duration::from_millis(2));
        fixture.write(
            "selected.properties",
            concat!(
                "cache-manager.name=memory\n",
                "fs.memory-cache.max-size=${ENV:CARGO_PKG_VERSION_MAJOR}MB\n",
            ),
        );
        let major = env!("CARGO_PKG_VERSION_MAJOR").parse::<u64>().unwrap();
        assert_eq!(memory(false).max_size(1_049), major * 1024 * 1024);
        assert!(!fixture.path().join("data").exists());
    }
}

#[test]
fn cache_manager_reports_the_original_file_key_and_line_before_catalog_loading() {
    use DiagnosticKind::{InvalidValue, MissingFile, MissingValue, UnknownKey, UnsupportedPlugin};

    let name = "cache-manager.name";
    let unsupported = UnsupportedPlugin(Impact::Performance);
    for role in ["fe", "be"] {
        let fixture = Directory::role_with_node_id(role);
        fixture.config(role, "cache-manager.config-files=etc/selected.properties\n");
        let missing = fixture.refuses(role, MissingFile, None);
        assert!(missing.source.path.ends_with("selected.properties"));
        for (setting, kind, key, line) in [
            ("", MissingValue, name, None),
            ("cache-manager.name=\n", MissingValue, name, Some(1)),
            ("cache-manager.name=unknown\n", unsupported, name, Some(1)),
            (
                "cache-manager.name=alluxio\n",
                MissingValue,
                "fs.cache.directories",
                None,
            ),
            (
                "cache-manager.name=memory\nfs.cache.page-size=1MB\n",
                UnknownKey,
                "fs.cache.page-size",
                Some(2),
            ),
            (
                "cache-manager.name=alluxio\nfs.memory-cache.ttl=1h\n",
                UnknownKey,
                "fs.memory-cache.ttl",
                Some(2),
            ),
            (
                "cache-manager.name=${ENV:CFG_FSC_NOT_LOOKED_UP}\n",
                unsupported,
                name,
                Some(1),
            ),
            (
                "cache-manager.name=memory\nunknown=hidden\n",
                UnknownKey,
                "unknown",
                Some(2),
            ),
            (
                "cache-manager.name=memory\nfs.memory-cache.max-size=2%\n",
                InvalidValue,
                "fs.memory-cache.max-size",
                Some(2),
            ),
            (
                "cache-manager.name=memory\nfs.memory-cache.max-content-length=15728641B\n",
                InvalidValue,
                "fs.memory-cache.max-content-length",
                Some(2),
            ),
            (
                "cache-manager.name=memory\nfs.memory-cache.ttl=-1s\n",
                InvalidValue,
                "fs.memory-cache.ttl",
                Some(2),
            ),
        ] {
            let path = fixture.write("selected.properties", setting);
            let error = fixture.refuses(role, kind, Some(key));
            assert_eq!(error.source.line, line);
            assert_eq!(error.source.path, path.canonicalize().unwrap());
            assert!(!error.to_string().contains("hidden"));
            let preview = fixture.prepare_launch(true).err().expect("preview refused");
            assert_eq!(preview.downcast_ref::<Diagnostic>(), Some(&error));
        }
        fixture.config(role, "cache-manager.config-files=etc/a, etc/b\n");
        fixture.write("a", "cache-manager.name=memory\n");
        let duplicate = fixture.write("b", "\ncache-manager.name=memory\n");
        let error = fixture.refuses(role, InvalidValue, Some(name));
        assert_eq!(error.source.path, duplicate.canonicalize().unwrap());
        assert_eq!(error.source.line, Some(2));
        fixture.config(role, "fs.memory-cache.ttl=1h\n");
        fixture.refuses(role, UnknownKey, Some("fs.memory-cache.ttl"));
    }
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

#[test]
fn retired_participation_settings_are_unknown_on_start_and_preview() {
    let fixture = Directory::role("fe");
    for suffix in [
        "task-dispatch-create-permits",
        "task-dispatch-update-permits",
        "task-dispatch-lifecycle-permits",
        "task-operation-max-batch-items",
        "task-operation-batch-target-encoded-bytes",
        "task-query-worker-max-queued-operations",
        "task-query-worker-max-queued-bytes",
        "task-worker-max-queued-operations",
        "task-worker-max-queued-bytes",
        "task-operation-queue-residence-ms",
        "participation-lease-min-ms",
        "participation-lease-max-ms",
        "coordinator-workload.logical-participation-admission-issue-capacity",
        "coordinator-workload.logical-participation-establish-capacity",
        "coordinator-workload.logical-remote-cleanup-timeout-ms",
        "frontend-workload.logical-participation-admission-issue-capacity",
        "frontend-workload.logical-participation-establish-capacity",
        "frontend-workload.logical-remote-cleanup-timeout-ms",
        "task-query-backend-max-queued-operations",
        "task-query-backend-max-queued-bytes",
        "task-backend-max-queued-operations",
        "task-backend-max-queued-bytes",
    ] {
        let key = format!("novarocks.runtime.{suffix}");
        fixture.write("novarocks.properties", format!("{key}=32\n"));
        fixture.refuses("fe", DiagnosticKind::UnknownKey, Some(&key));
        assert!(fixture.prepare_launch(true).is_err(), "{key}");
    }
}

#[test]
fn role_deadlines_are_effective_and_independent() {
    let fe = Directory::role("fe");
    let be = Directory::role("be");
    for preview in [false, true] {
        for custom in [false, true] {
            fe.config(
                "fe",
                if custom {
                    "query.remote-task.max-error-duration=4s\n"
                } else {
                    ""
                },
            );
            be.config(
                "be",
                if custom {
                    "task.client.timeout=8s\ntask.info.max-age=0.4ms\n"
                } else {
                    ""
                },
            );
            if custom {
                fe.write("novarocks.properties","novarocks.runtime.task-operation-create-wait-cap-ms=2000\nnovarocks.runtime.task-operation-update-wait-cap-ms=1000\n");
            }
            let ResolvedServerLaunch::Fe(f) = fe.prepare_launch(preview).unwrap() else {
                panic!("expected FE")
            };
            let ResolvedServerLaunch::Be(b) = be.prepare_launch(preview).unwrap() else {
                panic!("expected BE")
            };
            let f = &f.config.runtime;
            let b = &b.config.runtime;
            let e = f.remote_task_max_error_duration_ms;
            let r = f
                .task_operation_create_wait_cap_ms
                .max(f.task_operation_update_wait_cap_ms);
            let a = b.task_client_timeout_ms;
            let h = b.task_info_max_age_ms;
            assert_eq!(
                (e, r, a, h),
                if custom {
                    (4000, 2000, 8000, 0)
                } else {
                    (60000, 15000, 120000, 300000)
                }
            );
            assert!(e.checked_add(r).unwrap() < a);
            if !custom {
                use novarocks_rpc_codec::rpc::{
                    SUBSCRIPTION_KEEPALIVE_INTERVAL, SUBSCRIPTION_KEEPALIVE_TIMEOUT,
                };
                let detection = SUBSCRIPTION_KEEPALIVE_INTERVAL + SUBSCRIPTION_KEEPALIVE_TIMEOUT;
                assert!(detection < std::time::Duration::from_millis(e));
            }
        }
    }
}

#[test]
fn role_deadlines_reject_invalid_local_values_without_assuming_a_peer() {
    for (role, key, refused, accepted) in [
        (
            "fe",
            "query.remote-task.max-error-duration",
            &["0ms", "999us", "-1s", "unknown"][..],
            &["1ms"][..],
        ),
        (
            "fe",
            "task.info-update-interval",
            &["0s", "0.9999ms", "10.0001s", "-1s", "unknown"],
            &["1ms", "10s", "10000000us"],
        ),
        (
            "be",
            "task.client.timeout",
            &["0ms", "4.9999s", "-1s", "unknown"],
            &["5s", "5000ms"],
        ),
        (
            "be",
            "task.info.max-age",
            &["-1s", "unknown"],
            &["0s", "0.4ms", "30s"],
        ),
    ] {
        let fixture = Directory::role(role);
        for value in accepted {
            fixture.config(role, &format!("{key}={value}\n"));
            for preview in [false, true] {
                assert!(fixture.prepare_launch(preview).is_ok(), "{key}={value}");
            }
        }
        for value in refused {
            fixture.config(role, &format!("{key}={value}\n"));
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(key));
            assert!(fixture.prepare_launch(true).is_err());
        }
    }
}

#[test]
fn task_cpu_timers_are_worker_switches_that_default_to_on() {
    const KEYS: [&str; 2] = [
        "task.cpu-timer-enabled",
        "task.per-operator-cpu-timer-enabled",
    ];
    let be = Directory::role("be");
    let timers = |directory: &Directory, preview| {
        let ResolvedServerLaunch::Be(role) = directory.prepare_launch(preview).unwrap() else {
            panic!("expected BE")
        };
        let runtime = &role.config.runtime;
        (
            runtime.task_cpu_timer_enabled,
            runtime.task_per_operator_cpu_timer_enabled,
        )
    };
    for preview in [false, true] {
        be.config("be", "");
        assert_eq!(timers(&be, preview), (true, true));
        for expected in [(true, true), (true, false), (false, true), (false, false)] {
            let (task, operators) = expected;
            be.config(
                "be",
                &format!("{}={task}\n{}={operators}\n", KEYS[0], KEYS[1]),
            );
            assert_eq!(timers(&be, preview), expected);
        }
    }
    for key in KEYS {
        be.config("be", &format!("{key}=on\n"));
        be.refuses("be", DiagnosticKind::InvalidValue, Some(key));
    }
}

#[test]
fn role_coordination_threads_resolve_before_runtime_construction() {
    const KEY: &str = "novarocks.runtime.coordination-runtime-worker-threads";
    let automatic = std::thread::available_parallelism().unwrap_or(std::num::NonZeroUsize::MIN);
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        let base = fs::read_to_string(fixture.path().join("novarocks.properties")).unwrap();
        for (input, expected) in [
            (None, automatic.get()),
            (Some("0"), automatic.get()),
            (Some("3"), 3),
        ] {
            if let Some(input) = input {
                fixture.write("novarocks.properties", format!("{base}{KEY}={input}\n"));
            }
            let prepared = match fixture.prepare(role).unwrap() {
                ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => role,
                _ => panic!("expected a single role"),
            };
            assert_eq!(
                prepared
                    .config
                    .runtime
                    .coordination_runtime_worker_threads
                    .get(),
                expected
            );
        }
        for invalid in ["-1", "1.5", "auto", "18446744073709551616"] {
            fixture.write("novarocks.properties", format!("{base}{KEY}={invalid}\n"));
            fixture.refuses(role, DiagnosticKind::InvalidValue, Some(KEY));
        }
    }
}

#[test]
fn oauth2_aliases_and_modes_report_the_selected_property() {
    let fixture = Directory::role("fe");
    let settings = "http-server.authentication.type=oauth2\nhttp-server.authentication.oauth2.issuer=https://issuer.example\nhttp-server.authentication.oauth2.client-id=fe\nhttp-server.authentication.oauth2.client-secret=synthetic\n";
    let prefix = "http-server.authentication.oauth2";
    fixture.config(
        "fe",
        &format!("{settings}{prefix}.challenge-timeout=999us\n"),
    );
    fixture.refuses(
        "fe",
        DiagnosticKind::InvalidValue,
        Some("http-server.authentication.oauth2.challenge-timeout"),
    );
    fixture.config("fe", &format!("{settings}{prefix}.challenge-timeout=1ms\n{prefix}.state-key=synthetic-state\n{prefix}.domain-hint=example.org\n"));
    fixture.prepare("fe").unwrap();
    fixture.config("fe", &format!("{settings}{prefix}.audience=job\n"));
    fixture.prepare("fe").unwrap();
    fixture.config(
        "fe",
        &format!("{settings}{prefix}.audience=job\n{prefix}.additional-audiences=other\n"),
    );
    fixture.refuses(
        "fe",
        DiagnosticKind::AliasConflict,
        Some("http-server.authentication.oauth2.audience"),
    );
    fixture.config("fe", &format!("{settings}{prefix}.oidc.discovery=false\n"));
    fixture.refuses(
        "fe",
        DiagnosticKind::MissingValue,
        Some("http-server.authentication.oauth2.auth-url"),
    );
    fixture.config("fe", &format!("{settings}{prefix}.max-clock-skew=-1s\n"));
    fixture.refuses(
        "fe",
        DiagnosticKind::InvalidValue,
        Some("http-server.authentication.oauth2.max-clock-skew"),
    );
}

#[test]
fn oauth2_refresh_key_is_checked_before_provider_discovery() {
    let fixture = Directory::role("fe");
    let prefix = "http-server.authentication.oauth2";
    let base = format!(
        "http-server.authentication.type=oauth2\n{prefix}.issuer=https://issuer.example\n{prefix}.client-id=fe\n{prefix}.client-secret=synthetic\n{prefix}.refresh-tokens=true\n"
    );
    fixture.config("fe", &base);
    fixture.prepare("fe").unwrap();
    let key = "http-server.authentication.oauth2.refresh-tokens.secret-key";
    fixture.config("fe", &format!("{base}{key}=invalid-secret-value\n"));
    let err = fixture.refuses("fe", DiagnosticKind::InvalidValue, Some(key));
    assert!(!format!("{err:?}").contains("invalid-secret-value"));
}

#[test]
fn cache_manager_alluxio_prepares_ordered_byte_and_percentage_limits_without_writing() {
    use std::time::Duration;

    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        fixture.config(role, "cache-manager.config-files=etc/disk.properties\n");
        let root = fixture.path().join("new");
        let prepare = |preview| match fixture.prepare_launch(preview).unwrap() {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => {
                let prepared = role.config.prepared_cache_managers;
                assert_eq!(prepared.memory.max_size(1_049), 20);
                prepared.disk.unwrap()
            }
            _ => panic!("expected one role"),
        };
        let settings = format!(
            "cache-manager.name=alluxio\nfs.cache.directories={0}/b, {0}/a, {0}/c\n",
            root.display()
        );
        fixture.write(
            "disk.properties",
            format!("{settings}fs.cache.max-sizes=0B,1B,1.5MB\n"),
        );
        let config = prepare(true);
        assert_eq!(config, prepare(false));
        assert_eq!(config.page_size, 1024 * 1024);
        assert_eq!(config.ttl, Duration::from_secs(7 * 24 * 3600));
        assert_eq!(config.directories.len(), 3);
        for (dir, (name, capacity)) in
            config
                .directories
                .iter()
                .zip([("b", 0), ("a", 1), ("c", 1_572_864)])
        {
            assert_eq!(dir.path, root.join(name));
            assert_eq!(dir.capacity, capacity);
        }
        for (page, bytes, ttl, micros) in [
            ("64kB", 65_536, "0s", 0),
            ("15MB", 15 * 1024 * 1024, "499.9ms", 499_900),
        ] {
            fixture.write(
                "disk.properties",
                format!(
                    "{settings}fs.cache.max-disk-usage-percentages=100,1,0\nfs.cache.page-size={page}\nfs.cache.ttl={ttl}\n"
                ),
            );
            let config = prepare(true);
            assert_eq!(config, prepare(false));
            assert_eq!(config.page_size, bytes);
            assert_eq!(config.ttl, Duration::from_micros(micros));
            assert!(config.effective_ttl().is_zero());
            let total = config.directories[0].capacity;
            assert!(total > 0);
            assert_eq!(config.directories[1].capacity, (total + 50) / 100);
            assert_eq!(config.directories[2].capacity, 0);
        }
        assert!(!root.exists());
    }
}

#[test]
fn cache_manager_alluxio_rejects_invalid_limits_and_inaccessible_directories_at_the_source() {
    use DiagnosticKind::{InvalidValue, MissingValue};

    let fixture = Directory::role("fe");
    fixture.config("fe", "cache-manager.config-files=etc/disk.properties\n");
    let root = fixture.path().join("new");
    let settings = format!(
        "cache-manager.name=alluxio\nfs.cache.directories={}\n",
        root.display()
    );
    let sizes = "fs.cache.max-sizes";
    let percentages = "fs.cache.max-disk-usage-percentages";
    let page = "fs.cache.page-size";
    let file = fixture.path().join("node.properties");
    for (key, value, has_size) in [
        (sizes, "0B,1MB", false),
        (sizes, "1%", false),
        (percentages, "0,1", false),
        (percentages, "1%", false),
        (percentages, "-1", false),
        (percentages, "101", false),
        (percentages, "1", true),
        (page, "63kB", true),
        (page, "16MB", true),
        ("fs.cache.ttl", "-1s", true),
        ("fs.cache.directories", "relative", true),
        ("fs.cache.directories", file.to_str().unwrap(), true),
    ] {
        let size = if has_size {
            "fs.cache.max-sizes=0B\n"
        } else {
            ""
        };
        let source = fixture.write(
            "disk.properties",
            format!("{settings}{size}{key}={value}\n"),
        );
        let error = fixture.refuses("fe", InvalidValue, Some(key));
        assert_eq!(error.source.line, Some(if has_size { 4 } else { 3 }));
        assert_eq!(error.source.path, source.canonicalize().unwrap());
    }
    fixture.write("disk.properties", &settings);
    fixture.refuses("fe", MissingValue, Some(sizes));
    fixture.write(
        "disk.properties",
        format!("{settings}fs.cache.max-sizes=0B\n"),
    );
    fixture.write("second.properties", "cache-manager.name=alluxio\n");
    fixture.config(
        "fe",
        "cache-manager.config-files=etc/disk.properties,etc/second.properties\n",
    );
    let duplicate = fixture.refuses("fe", InvalidValue, Some("cache-manager.name"));
    assert!(duplicate.source.path.ends_with("second.properties"));
    assert!(!root.exists());
}

#[test]
fn ldap_group_provider_is_selected_by_either_role() {
    let provider = "group-provider.name=ldap\nldap.url=ldaps://directory.test\nldap.admin-user=\nldap.admin-password=\nldap.user-base-dn=dc=test\n";
    for role in ["fe", "be"] {
        let fixture = Directory::role(role);
        fixture.write("group-provider.properties", provider);
        assert!(fixture.prepare(role).is_ok());
        let file = fixture.write(
            "group-provider.properties",
            format!("{provider}ldap.group-base-dn=dc=test\n"),
        );
        let refused = fixture.refuses(
            role,
            DiagnosticKind::WrongBinding,
            Some("ldap.group-base-dn"),
        );
        assert_eq!(refused.source.path, file.canonicalize().unwrap());
        assert_eq!(refused.source.line, Some(6));
    }
}
