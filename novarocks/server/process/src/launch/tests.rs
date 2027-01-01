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

use super::*;
use std::fs;

const DEFAULT_DISCOVERY: &str = "discovery.uri=http://localhost:18040\n";

fn write_config(
    path: &Path,
    coordinator: bool,
    bind: &str,
    ports: (u16, u16, u16),
    public: &str,
    sidecar: &str,
) {
    let (rpc_port, primary, secondary) = ports;
    fs::create_dir_all(path).unwrap();
    fs::write(
        path.join("node.properties"),
        format!("node.environment=blue_\nnode.bind-ip={bind}\nnode.internal-address=localhost\n"),
    )
    .unwrap();
    let discovery = if coordinator { "" } else { DEFAULT_DISCOVERY };
    fs::write(
        path.join("config.properties"),
        format!(
            "coordinator={coordinator}\nhttp-server.http.port={primary}\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{discovery}{public}"
        ),
    )
    .unwrap();
    let ports = if coordinator {
        String::new()
    } else {
        format!(
            "novarocks.internal-communication.port={rpc_port}\nnovarocks.internal-communication.control-port={secondary}\n"
        )
    };
    fs::write(
        path.join("novarocks.properties"),
        format!("{ports}{sidecar}"),
    )
    .unwrap();
}

pub(crate) fn worker_for_shutdown(path: &Path) -> RoleConfig {
    let listeners: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let port = |index: usize| listeners[index].local_addr().unwrap().port();
    write_config(
        path,
        false,
        "127.0.0.1",
        (port(0), port(1), port(2)),
        "",
        "",
    );
    drop(listeners);
    single(ClusterRole::Worker, path).unwrap()
}

fn parse(args: &[&str]) -> Result<Option<LaunchArgs>, String> {
    parse_launch_args(&args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
}

fn single(role: ClusterRole, path: &Path) -> Result<RoleConfig> {
    let location = LaunchLocation::observe()?;
    prepare_role(
        &location,
        &mut RoleObservation::new(path.to_owned(), Some(role), false),
        None,
        None,
        None,
    )
}

/// Exercise role-specific task inputs through the same preparation as startup.
pub(crate) fn prepare_task_config(
    path: &Path,
    role: ClusterRole,
    public: &str,
    sidecar: &str,
) -> Result<RoleConfig> {
    write_config(
        path,
        role == ClusterRole::Coordinator,
        "127.0.0.1",
        (19081, 18041, 19082),
        public,
        sidecar,
    );
    single(role, path)
}

fn pair(fe: &Path, be: &Path) -> Result<ResolvedServerLaunch> {
    let args = parse(&[
        "all-in-one",
        "--coordinator-etc-dir",
        fe.to_str().unwrap(),
        "--worker-etc-dir",
        be.to_str().unwrap(),
    ])
    .unwrap()
    .unwrap();
    resolve_server_launch(args)
}

fn launch_error<T>(result: Result<T>) -> String {
    match result {
        Ok(_) => panic!("launch unexpectedly resolved"),
        Err(error) => format!("{error:#}"),
    }
}

#[test]
fn deployment_config_query_defaults_reach_the_session_registry() {
    use novarocks_query::sql::session::registry::{
        SessionPropertyOrigin, SessionPropertyRegistry, SessionPropertyValue,
    };
    let fixture = tempfile::tempdir().unwrap();
    let varchar = |value: &str| SessionPropertyValue::Varchar(value.into());
    for (public, distribution, size, strategy, joins, planning, workers, max_wait, sort_switch) in [
        (
            "",
            "AUTOMATIC",
            "100MB",
            "AUTOMATIC",
            8,
            "10.00m",
            1,
            "5.00m",
            true,
        ),
        (
            concat!(
                "join-distribution-type=partITioned\njoin-max-broadcast-table-size=0B\n",
                "optimizer.join-reordering-strategy=eliminate_Cross_joins\n",
                "optimizer.max-reordered-joins=62\nquery.max-planning-time=90s\n",
                "query-manager.required-workers=3\nquery-manager.required-workers-max-wait=0s\n",
                "optimizer.skip-redundant-sort=FALSE\ndistributed-sort=false\n",
                "optimizer.optimize-top-n-ranking=false\n",
            ),
            "PARTITIONED",
            "0B",
            "ELIMINATE_CROSS_JOINS",
            62,
            "90.00s",
            3,
            "0.00s",
            false,
        ),
    ] {
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19081, 18041, 19082),
            public,
            "",
        );
        let role = single(ClusterRole::Coordinator, fixture.path()).unwrap();
        let baseline = role.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        for (name, expected) in [
            ("join_distribution_type", varchar(distribution)),
            ("join_max_broadcast_table_size", varchar(size)),
            ("join_reordering_strategy", varchar(strategy)),
            ("max_reordered_joins", SessionPropertyValue::Integer(joins)),
            ("query_max_planning_time", varchar(planning)),
            (
                "required_workers_count",
                SessionPropertyValue::Integer(workers),
            ),
            ("required_workers_max_wait_time", varchar(max_wait)),
            (
                "skip_redundant_sort",
                SessionPropertyValue::Boolean(sort_switch),
            ),
            (
                "distributed_sort",
                SessionPropertyValue::Boolean(sort_switch),
            ),
            (
                "optimize_top_n_ranking",
                SessionPropertyValue::Boolean(sort_switch),
            ),
        ] {
            let property = registry
                .lookup_system(name, SessionPropertyOrigin::Header)
                .unwrap();
            assert_eq!(property.default_value(), Some(&expected));
        }
    }
}

#[test]
fn the_deployed_execution_policy_becomes_the_session_default_unchecked() {
    use novarocks_query::sql::session::registry::{
        SessionPropertyOrigin, SessionPropertyRegistry, SessionPropertyValue,
    };
    let fixture = tempfile::tempdir().unwrap();
    for (public, expected) in [
        ("", "phased"),
        ("query.execution-policy=all-at-once\n", "all-at-once"),
        ("query.execution-policy=PHASED\n", "PHASED"),
    ] {
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19081, 18041, 19082),
            public,
            "",
        );
        let role = single(ClusterRole::Coordinator, fixture.path()).unwrap();
        let baseline = role.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let property = registry
            .lookup_system("execution_policy", SessionPropertyOrigin::Header)
            .unwrap();
        assert_eq!(
            property.default_value(),
            Some(&SessionPropertyValue::Varchar(expected.into()))
        );
    }
}

#[test]
fn coordinator_statement_limits_use_positive_trino_integers() {
    let fixture = tempfile::tempdir().unwrap();
    let prepare = |public: &str| {
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19081, 18041, 19082),
            public,
            "",
        );
        single(ClusterRole::Coordinator, fixture.path())
    };
    for (public, running, waiting) in [
        ("", 1000, 5000),
        (
            "query.max-concurrent-queries=257\nquery.max-queued-queries=1\n",
            257,
            1,
        ),
        (
            "query.max-concurrent-queries=1\nquery.max-queued-queries=2147483647\n",
            1,
            2147483647,
        ),
    ] {
        let workload = prepare(public).unwrap().config.runtime.coordinator_workload;
        assert_eq!(
            (workload.concurrency_limit, workload.waiting_limit),
            (running, waiting)
        );
    }
    for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
        for value in ["0", "-1", "2147483648", "1.5"] {
            let error = launch_error(prepare(&format!("{key}={value}\n")));
            assert!(
                error.contains(key) && error.contains("config.properties"),
                "{error}"
            );
        }
    }
}

#[test]
fn query_history_properties_use_trino_bounds_and_duration_rounding() {
    let fixture = tempfile::tempdir().unwrap();
    let prepare = |public: &str| {
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19081, 18041, 19082),
            public,
            "",
        );
        single(ClusterRole::Coordinator, fixture.path())
    };
    let settings = |role: RoleConfig| role.config.runtime.coordinator_workload.query_history;
    let defaults = settings(prepare("").unwrap());
    assert_eq!(defaults.max_history, 100);
    assert_eq!(defaults.min_expire_age, std::time::Duration::from_secs(900));
    assert_eq!(defaults.reported_rule_stats_limit, 10);
    for limit in [1, 2_147_483_647] {
        let role = prepare(&format!("query.reported-rule-stats-limit={limit}\n")).unwrap();
        assert_eq!(settings(role).reported_rule_stats_limit, limit);
    }

    let maxima =
        settings(prepare("query.max-history=2147483647\nquery.min-expire-age=500us\n").unwrap());
    assert_eq!(maxima.max_history, 2_147_483_647);
    assert_eq!(maxima.min_expire_age, std::time::Duration::from_millis(1));
    let minima = settings(prepare("query.max-history=0\nquery.min-expire-age=0ms\n").unwrap());
    assert_eq!(minima.max_history, 0);
    assert!(minima.min_expire_age.is_zero());
    assert!(
        settings(prepare("query.min-expire-age=499us\n").unwrap())
            .min_expire_age
            .is_zero()
    );

    for (property, assigned) in [
        ("query.max-history", "-1"),
        ("query.max-history", "2147483648"),
        ("query.reported-rule-stats-limit", "0"),
        ("query.reported-rule-stats-limit", "2147483648"),
        ("query.min-expire-age", "-1ms"),
        ("query.min-expire-age", "10000000000000000d"),
    ] {
        let error = launch_error(prepare(&format!("{property}={assigned}\n")));
        assert!(error.contains(property), "{error}");
    }
}

#[test]
fn exact_cli_shapes_are_enforced() {
    assert!(parse(&["run", "--etc-dir", "fe"]).is_ok());
    let parsed = parse(&["--etc-dir=dispatch", "-D", "node.id=local_1", "run"])
        .unwrap()
        .unwrap();
    assert_eq!(parsed.etc_dir, Some(PathBuf::from("dispatch")));
    assert_eq!(parsed.node_id.as_deref(), Some("local_1"));
    assert!(
        parse(&[
            "all-in-one",
            "--coordinator-etc-dir",
            "fe",
            "--worker-etc-dir",
            "be"
        ])
        .is_ok()
    );
    for invalid in [
        vec![],
        vec!["all-in-one", "--etc-dir", "one"],
        vec!["all-in-one", "--coordinator-etc-dir", "fe"],
        vec!["run", "--port", "9030"],
        vec!["run", "--etc-dir", "fe", "--etc-dir", "again"],
        vec!["run", "--etc-dir", ""],
        vec!["run", "--config=fe.toml"],
        vec!["run", "-Dcoordinator=false"],
        vec!["run", "-Xmx2g"],
    ] {
        assert!(parse(&invalid).is_err(), "{invalid:?} must fail");
    }
}

#[test]
fn role_mismatch_precedes_the_catalog_files() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("role");
    write_config(
        &path,
        false,
        "127.0.0.1",
        (19081, 18041, 19082),
        "catalog.config-dir=missing\n",
        "",
    );
    let message = launch_error(single(ClusterRole::Coordinator, &path));
    assert!(
        message.contains("coordinator") && message.contains("WrongBinding"),
        "{message}"
    );
    assert!(!message.contains("catalog.config-dir"), "{message}");
}

#[test]
fn same_role_and_cross_role_socket_coverage_is_checked_before_startup() {
    let fixture = tempfile::tempdir().unwrap();
    let fe = fixture.path().join("fe");
    let be = fixture.path().join("be");
    write_config(
        &fe,
        true,
        "127.0.0.1",
        (19080, 19030, 19030),
        "http-server.https.enabled=true\nhttp-server.https.port=19030\ninternal-communication.https.required=true\n",
        "",
    );
    assert!(
        launch_error(single(ClusterRole::Coordinator, &fe)).contains("cannot share a fixed port")
    );

    write_config(&fe, true, "0.0.0.0", (19080, 19080, 19030), "", "");
    write_config(&be, false, "127.0.0.1", (19081, 18041, 19080), "", "");
    let message = launch_error(pair(&fe, &be));
    assert!(
        message.contains("bind endpoint conflict") && message.contains("Control"),
        "{message}"
    );

    write_config(&fe, true, "127.0.0.1", (19080, 0, 19030), "", "");
    write_config(&be, false, "127.0.0.2", (19080, 0, 19082), "", "");
    assert!(matches!(
        pair(&fe, &be),
        Ok(ResolvedServerLaunch::AllInOne { .. })
    ));
}

#[test]
fn ipv6_wildcard_overlaps_loopback_ipv4_only_with_dual_stack_coverage() {
    let fixed = BindEndpoint::observe(
        ClusterRole::Coordinator,
        "SQL",
        "127.0.0.1:18180".parse().unwrap(),
    )
    .unwrap();
    for ipv6_only in [false, true] {
        let wildcard = BindEndpoint {
            role: ClusterRole::Worker,
            kind: "primary",
            address: "[::]:18180".parse().unwrap(),
            ipv6_only,
        };
        assert_eq!(endpoints_overlap(&fixed, &wildcard), !ipv6_only);
    }
}

#[test]
fn be_control_port_must_be_addressable_and_independent() {
    let fixture = tempfile::tempdir().unwrap();
    for port in [0, 19081, 18041] {
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, port),
            "",
            "",
        );
        assert!(single(ClusterRole::Worker, fixture.path()).is_err());
    }
    fs::write(
        fixture.path().join("novarocks.properties"),
        "novarocks.internal-communication.port=9081\n",
    )
    .unwrap();
    let message = launch_error(single(ClusterRole::Worker, fixture.path()));
    assert!(
        message.contains("novarocks.internal-communication.control-port"),
        "{message}"
    );
}

#[test]
fn worker_ports_default_independently_and_allow_distinct_nat_ports() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    write_config(root, false, "127.0.0.1", (19081, 18041, 19082), "", "");
    let sidecar = root.join("novarocks.properties");
    fs::remove_file(&sidecar).unwrap();
    let role = single(ClusterRole::Worker, root).unwrap();
    let listeners = role.worker_rpc_listeners.unwrap();
    let published = role.rpc_trust.worker().unwrap();
    assert_eq!(listeners.bind_ip, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!((listeners.data_port, listeners.control_port), (9080, 9081));
    assert_eq!(
        published.advertised_endpoint().as_host_port(),
        "localhost:9080"
    );
    assert_eq!(
        published.control_advertised_endpoint().as_host_port(),
        "localhost:9081"
    );

    fs::write(
        &sidecar,
        "novarocks.internal-communication.port=10080\nnovarocks.internal-communication.bind-ip=127.0.0.2\nnovarocks.internal-communication.advertise-port=29080\nnovarocks.internal-communication.advertise-control-port=29081\n",
    ).unwrap();
    let role = single(ClusterRole::Worker, root).unwrap();
    let listeners = role.worker_rpc_listeners.unwrap();
    let published = role.rpc_trust.worker().unwrap();
    assert_eq!(listeners.bind_ip, "127.0.0.2".parse::<IpAddr>().unwrap());
    assert_eq!((listeners.data_port, listeners.control_port), (10080, 9081));
    assert_eq!(
        published.advertised_endpoint().as_host_port(),
        "localhost:29080"
    );
    assert_eq!(
        published.control_advertised_endpoint().as_host_port(),
        "localhost:29081"
    );

    fs::write(
        &sidecar,
        "novarocks.internal-communication.advertise-control-port=9080\n",
    )
    .unwrap();
    assert!(
        launch_error(single(ClusterRole::Worker, root))
            .contains("advertised Control port must differ")
    );
    fs::write(
        &sidecar,
        "novarocks.internal-communication.advertise-port=0\n",
    )
    .unwrap();
    assert!(launch_error(single(ClusterRole::Worker, root)).contains("RPC port must be nonzero"));
}

#[test]
fn coordinator_validates_optional_discovery_and_refuses_worker_listener_settings() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    write_config(root, true, "127.0.0.1", (19080, 18040, 19030), "", "");
    let role = single(ClusterRole::Coordinator, root).unwrap();
    assert!(role.discovery_announce_urls.is_empty());
    assert!(role.worker_rpc_listeners.is_none());
    assert!(role.rpc_trust.worker().is_none());
    assert_eq!(role.endpoints.len(), 1);
    let config_path = root.join("config.properties");
    let original = fs::read_to_string(&config_path).unwrap();
    fs::write(&config_path, format!("{original}{DEFAULT_DISCOVERY}")).unwrap();
    let role = single(ClusterRole::Coordinator, root).unwrap();
    assert!(role.discovery_announce_urls.is_empty());
    fs::write(
        &config_path,
        format!("{original}discovery.uri=/not-absolute\n"),
    )
    .unwrap();
    assert!(launch_error(single(ClusterRole::Coordinator, root)).contains("discovery.uri"));
    fs::write(&config_path, original).unwrap();

    for key in [
        "novarocks.internal-communication.port",
        "novarocks.internal-communication.control-port",
        "novarocks.internal-communication.bind-ip",
        "novarocks.internal-communication.advertise-port",
        "novarocks.internal-communication.advertise-control-port",
        "novarocks.internal-communication.tls.certificate-chain-path",
        "novarocks.internal-communication.tls.private-key-path",
        "novarocks.public-source.novarocks.internal-communication.advertise-port",
    ] {
        fs::write(
            root.join("novarocks.properties"),
            format!("{key}=value-canary\n"),
        )
        .unwrap();
        let diagnostic = launch_error(single(ClusterRole::Coordinator, root));
        assert!(
            diagnostic.contains(key) && diagnostic.contains("coordinator has no RPC listener"),
            "{diagnostic}"
        );
        assert!(!diagnostic.contains("value-canary"), "{diagnostic}");
    }
}

#[test]
fn worker_discovery_requires_a_complete_uri_list_and_https_with_rpc_tls() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    write_config(
        root,
        false,
        "127.0.0.1",
        (19081, 18041, 19082),
        "",
        "novarocks.internal-communication.transport=automatic\n",
    );
    let config_path = root.join("config.properties");
    let original = fs::read_to_string(&config_path).unwrap();
    fs::write(&config_path, original.replace(DEFAULT_DISCOVERY, "")).unwrap();
    let diagnostic = launch_error(single(ClusterRole::Worker, root));
    assert!(diagnostic.contains("MissingValue") && diagnostic.contains("discovery.uri"));
    for invalid_uri in [
        "",
        "relative/path",
        "https://",
        "https:///missing-host",
        "https://entry.test,,https://other.test",
        "https://entry.test,",
        "https://user:secret-canary@entry.test",
        "https://user%3Asecret-canary@entry.test",
        "https://user%3Asecret-canary%40entry.test",
        "https://@entry.test",
        "https://entry.test?password=secret-canary",
        "https://entry.test\\#secret-canary",
        "https://entry.test/prefix%2G",
        "ftp://entry.test",
        "https://entry.test,http://other.test",
    ] {
        fs::write(
            &config_path,
            original.replace(DEFAULT_DISCOVERY, &format!("discovery.uri={invalid_uri}\n")),
        )
        .unwrap();
        let diagnostic = launch_error(single(ClusterRole::Worker, root));
        assert!(
            diagnostic.contains("discovery.uri"),
            "{invalid_uri}: {diagnostic}"
        );
        assert!(!diagnostic.contains("secret-canary"), "{diagnostic}");
    }
    let sidecar_path = root.join("novarocks.properties");
    let sidecar = fs::read_to_string(&sidecar_path).unwrap();
    fs::write(
        &sidecar_path,
        sidecar.replace("transport=automatic", "transport=pem"),
    )
    .unwrap();
    fs::write(&config_path, &original).unwrap();
    let diagnostic = launch_error(single(ClusterRole::Worker, root));
    assert!(diagnostic.contains("must use HTTPS"), "{diagnostic}");
    fs::write(&sidecar_path, sidecar).unwrap();
    fs::write(&config_path, original.replace(
        DEFAULT_DISCOVERY,
        "discovery.uri=https://ENTRY.test:443/analytics/, https://entry.test/analytics, https://[2001:db8::1]:8443/prefix%2Fpart/\n",
    )).unwrap();
    let role = single(ClusterRole::Worker, root).unwrap();
    assert_eq!(
        role.discovery_announce_urls
            .iter()
            .map(url::Url::as_str)
            .collect::<Vec<_>>(),
        [
            "https://entry.test/analytics/novarocks/v1/announce",
            "https://[2001:db8::1]:8443/prefix%2Fpart/novarocks/v1/announce",
        ]
    );
}

#[test]
fn process_settings_mismatch_does_not_create_data_or_logs() {
    let fixture = tempfile::tempdir().unwrap();
    let log_dir = fixture.path().join("must-not-exist");
    let fe = fixture.path().join("fe");
    let be = fixture.path().join("be");
    write_config(
        &fe,
        true,
        "127.0.0.1",
        (19080, 18040, 19030),
        &format!("log.path={}/server.log\n", log_dir.display()),
        "",
    );
    write_config(&be, false, "127.0.0.1", (19081, 18041, 19082), "", "");
    let data = fe.join("data");
    fs::write(fe.join("node.properties"), format!("node.environment=blue_\nnode.bind-ip=127.0.0.1\nnode.internal-address=localhost\nnode.data-dir={}\n", data.display())).unwrap();
    assert!(launch_error(pair(&fe, &be)).contains("process configuration mismatch"));
    assert!(!data.exists());
    assert!(!log_dir.exists());
}

#[test]
fn backend_reports_pool_capacity_and_one_query_memory_limit_per_node() {
    use crate::deployment_config::{ProtectionStatus, RuntimeState};
    let fixture = tempfile::tempdir().unwrap();
    for (settings, expected_limit) in [
        ("", 324_000_000),
        ("query.max-memory-per-node=100MB\n", 100 << 20),
    ] {
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            settings,
            "novarocks.runtime.mem-limit=1200000000B\n",
        );
        let role = single(ClusterRole::Worker, fixture.path()).unwrap();
        let layout = role
            .config
            .runtime
            .effective_worker_memory_layout()
            .unwrap();
        assert_eq!(
            layout.query_memory_limit_per_node_bytes().get(),
            expected_limit
        );
        assert_eq!(layout.headroom_bytes(), 324_000_000);
        assert_eq!(layout.pool_capacity_bytes(), 756_000_000);
        assert!(role.report.properties.iter().any(|row| {
            row.property == "query.max-memory-per-node"
                && row.protection.as_ref().is_some_and(|value| {
                    value.status == ProtectionStatus::Satisfied
                        && value
                            .actual
                            .is_some_and(|constraint| constraint.bytes == expected_limit)
                })
        }));
        assert!(role.report.properties.iter().any(|row| {
            row.property == "novarocks.effective.memory.pool-capacity-bytes"
                && row.runtime == RuntimeState::Effective("756000000".into())
        }));
    }
}

#[test]
fn both_memory_percentages_use_the_process_bound() {
    use crate::deployment_config::ProtectionStatus;
    let fixture = tempfile::tempdir().unwrap();
    write_config(
        fixture.path(),
        false,
        "127.0.0.1",
        (19081, 18041, 19082),
        "memory.heap-headroom-per-node=25%\nquery.max-memory-per-node=75%\n",
        "novarocks.runtime.mem-limit=1200000000B\n",
    );
    let role = single(ClusterRole::Worker, fixture.path()).unwrap();
    let layout = role
        .config
        .runtime
        .effective_worker_memory_layout()
        .unwrap();
    assert_eq!(
        layout.pool_capacity_bytes(),
        layout.query_memory_limit_per_node_bytes().get()
    );
    for (name, bytes) in [
        ("memory.heap-headroom-per-node", 270_000_000),
        ("query.max-memory-per-node", 810_000_000),
    ] {
        let protection = role
            .report
            .properties
            .iter()
            .find(|row| row.property == name)
            .and_then(|row| row.protection.as_ref())
            .expect("the role must report the percentage protection");
        assert_eq!(protection.status, ProtectionStatus::Satisfied);
        assert_eq!(protection.percentage_basis.unwrap().bytes, 1_080_000_000);
        assert_eq!(protection.requested.unwrap().bytes, bytes);
        assert_eq!(protection.actual.unwrap().bytes, bytes);
    }
}

#[test]
fn worker_rejects_overcommitted_or_empty_memory_layouts() {
    let fixture = tempfile::tempdir().unwrap();
    for value in ["75%", "100%"] {
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            &format!("memory.heap-headroom-per-node={value}\n"),
            "novarocks.runtime.mem-limit=1200000000B\n",
        );
        let message = launch_error(single(ClusterRole::Worker, fixture.path()));
        assert!(
            message.contains("cannot be larger than the available memory"),
            "{message}"
        );
    }
}

#[test]
fn coordinator_rejects_an_explicit_query_memory_limit_per_node_without_a_local_owner() {
    let fixture = tempfile::tempdir().unwrap();
    write_config(
        fixture.path(),
        true,
        "127.0.0.1",
        (19080, 18040, 19030),
        "query.max-memory-per-node=100MB\n",
        "",
    );
    let message = launch_error(single(ClusterRole::Coordinator, fixture.path()));
    assert!(
        message.contains("query.max-memory-per-node") && message.contains("UnfulfilledProtection"),
        "{message}"
    );
}

#[test]
fn tcp_logging_is_rejected_for_the_formal_key_and_its_alias() {
    let fixture = tempfile::tempdir().unwrap();
    for key in ["log.path", "log.output-file"] {
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19080, 18040, 19030),
            &format!("{key}=tcp://logbox:5514\n"),
            "",
        );
        let message = launch_error(single(ClusterRole::Coordinator, fixture.path()));
        assert!(
            message.contains(key) && message.contains("TCP log targets"),
            "{message}"
        );
        assert!(!fixture.path().join("tcp:").exists());
        assert!(!message.contains("logbox:5514"), "{message}");
    }
}

// The role report preserves the winning input source separately from the
// derived pool. Both are private until launch has completed projection.
#[test]
fn worker_pool_matches_the_prepared_layout() {
    let pool = 756_000_000;
    use crate::deployment_config::RuntimeState;
    let fixture = tempfile::tempdir().unwrap();
    write_config(
        fixture.path(),
        false,
        "127.0.0.1",
        (19081, 18041, 19082),
        "",
        "novarocks.runtime.mem-limit=1200000000B\n",
    );
    let role = single(ClusterRole::Worker, fixture.path()).unwrap();
    let layout = role
        .config
        .runtime
        .effective_worker_memory_layout()
        .unwrap();
    assert_eq!(layout.headroom_bytes(), 324_000_000);
    assert_eq!(
        layout.query_memory_limit_per_node_bytes().get(),
        324_000_000
    );
    assert_eq!(layout.pool_capacity_bytes(), pool);
    assert!(role.report.properties.iter().any(|row| {
        row.property == "novarocks.effective.memory.pool-capacity-bytes"
            && row.runtime == RuntimeState::Effective(pool.to_string())
    }));
}

#[test]
fn coordination_settings_are_role_local_and_preview_the_resolved_value() {
    use crate::deployment_config::RuntimeState;

    let fixture = tempfile::tempdir().unwrap();
    let fe = fixture.path().join("coordinator");
    let be = fixture.path().join("worker");
    let key = "novarocks.runtime.coordination-runtime-worker-threads";
    let automatic = std::thread::available_parallelism()
        .unwrap_or(std::num::NonZeroUsize::MIN)
        .get();
    for (setting, expected) in [
        (String::new(), automatic),
        (format!("{key}=0\n"), automatic),
        (format!("{key}=2\n"), 2),
    ] {
        write_config(&fe, true, "127.0.0.1", (19080, 0, 19030), "", &setting);
        write_config(
            &be,
            false,
            "127.0.0.2",
            (19080, 0, 19082),
            "",
            &format!("{key}=3\n"),
        );
        let ResolvedServerLaunch::AllInOne { fe, be } = pair(&fe, &be).unwrap() else {
            panic!("expected both roles");
        };
        for (role, threads) in [(fe, expected), (be, 3)] {
            let row = role
                .report
                .properties
                .iter()
                .find(|row| row.property == key)
                .unwrap();
            assert_eq!(row.runtime, RuntimeState::Effective(threads.to_string()));
            assert_eq!(
                role.config
                    .runtime
                    .coordination_runtime_worker_threads
                    .get(),
                threads
            );
        }
    }
}

#[test]
fn file_admission_uses_the_prepared_manager_without_reopening_files() {
    use novarocks_query_admission::{
        QueryAdmission, QueryPriority, SelectionCriteria, StatementScheduling,
    };
    let fixture = tempfile::tempdir().unwrap();
    let dir = fixture.path();
    let properties = dir.join("resource-groups.properties");
    let groups = dir.join("groups.json");
    fs::write(
        &properties,
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/groups.json\n",
    )
    .unwrap();
    fs::write(&groups, r#"{
        "cpuQuotaPeriod":"4s",
        "physicalDataScanQuotaPeriod":"6s",
        "rootGroups":[
            {"name":"jobs","hardConcurrencyLimit":2,"softCpuLimit":"2s","hardCpuLimit":"4s","hardPhysicalDataScanLimit":"12MB"},
            {"name":"bad","hardConcurrencyLimit":2,"hardCpuLimit":"1e20ms"}
        ],
        "selectors":[{"source":"invalid","group":"bad"},{"group":"jobs"}]
    }"#).unwrap();
    let prepare = |public: &str| {
        write_config(dir, true, "127.0.0.1", (19081, 18041, 19082), public, "");
        single(ClusterRole::Coordinator, dir)
    };
    for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
        for value in ["0", "2147483648"] {
            let error = launch_error(prepare(&format!("{key}={value}\n")));
            assert!(error.contains(key), "{error}");
        }
    }
    let role = prepare("query.max-concurrent-queries=1\nquery.max-queued-queries=1\n").unwrap();
    fs::remove_file(properties).unwrap();
    let origin = groups.canonicalize().unwrap();
    fs::remove_file(&groups).unwrap();
    let manager = role.config.prepared_resource_groups.unwrap();
    let admission = QueryAdmission::with_manager(manager, std::task::Waker::wake);
    admission.open();
    let submit = |source: Option<&str>| {
        let group = admission
            .select(SelectionCriteria {
                user: "alice",
                groups: &[],
                original_user: "alice",
                authenticated_user: None,
                source,
                client_tags: &Default::default(),
                estimates: Default::default(),
                query_text: "SELECT 1",
                query_type: None,
            })
            .unwrap();
        admission.statement().submit(
            StatementScheduling {
                group,
                priority: QueryPriority::DEFAULT,
            },
            None,
            std::sync::Arc::new(
                novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
            ),
        )
    };
    let err = submit(Some("invalid"))
        .err()
        .expect("duration out of range");
    assert!(!err.is_rejection());
    assert_eq!(
        err,
        novarocks_query_admission::AdmissionError::InvalidQuotaDuration {
            file: Some(std::sync::Arc::from(origin)),
            field: "rootGroups[1].hardCpuLimit".into(),
        }
    );
    let claims = [submit(None).unwrap(), submit(None).unwrap()];
    assert_eq!(admission.snapshot().admitted_queries, 2);
    drop(claims);
    assert_eq!(admission.snapshot().admitted_queries, 0);
}
