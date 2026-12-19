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

use std::sync::{Arc, Mutex};
use std::time::Duration;

use novarocks_cluster_types::ClusterRole;
use novarocks_node_management::node_metrics::register_node_info;
use novarocks_query::cpu::ElasticExecutorObservation;
use once_cell::sync::Lazy;
use prometheus::{
    Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
};

use crate::control_runtime::{CoordinatorAttemptRuntime, metrics::CoordinatorRuntimeMetrics};

pub(crate) mod dml_publication;

mod executors;
mod http;
pub(crate) mod lifecycle_debug;
mod management;
pub(crate) mod mv_reconciliation;
mod process_memory;
mod query_history;
pub(crate) mod rpc_transport;
mod serving;
pub(crate) mod task_creation;
pub(crate) use http::LateBoundQueryLifecycleConvergenceReader;
pub(crate) use management::coordinator_management_router_with_readers;
pub use process_memory::CoordinatorProcessMemoryObservation;

static TASK_SCHEDULED_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(Opts::new(
        "novarocks_task_scheduled_total",
        "Total number of plan fragment instances scheduled to workers.",
    ))
    .expect("register novarocks_task_scheduled_total")
});

static HEARTBEAT_RTT_SECONDS: Lazy<Histogram> = Lazy::new(|| {
    Histogram::with_opts(HistogramOpts::new(
        "novarocks_heartbeat_rtt_seconds",
        "Worker heartbeat round-trip time in seconds.",
    ))
    .expect("register novarocks_heartbeat_rtt_seconds")
});

static BACKEND_REGISTRY_ENTRIES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_worker_registrations",
        "Number of registered worker Control addresses, including addresses with no observed process.",
    ))
    .expect("register novarocks_worker_registrations")
});

static BACKEND_IDENTITY_VERIFIED: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_worker_identity_verified",
        "Number of worker processes whose identity was verified through a coordinator heartbeat.",
    ))
    .expect("register novarocks_worker_identity_verified")
});

static BACKEND_REPORTED_STATE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_worker_reported_state",
            "Number of worker processes by self-reported process state.",
        ),
        &["state"],
    )
    .expect("register novarocks_worker_reported_state")
});

static BACKEND_ENDPOINT_OWNERSHIP: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_worker_endpoint_ownership",
            "Number of worker processes by verified Data endpoint ownership.",
        ),
        &["state"],
    )
    .expect("register novarocks_worker_endpoint_ownership")
});

static BACKEND_ELIGIBLE: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_eligible_workers",
        "Number of workers eligible for placement in new queries.",
    ))
    .expect("register novarocks_eligible_workers")
});

static BACKEND_TOPOLOGY_REVISION: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_worker_topology_revision",
        "Current revision of the eligible worker process and endpoint set.",
    ))
    .expect("register novarocks_worker_topology_revision")
});

static BACKEND_ANNOUNCE_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "novarocks_worker_announce_total",
            "Cumulative outcomes of worker announcements handled by the coordinator registry.",
        ),
        &["outcome"],
    )
    .expect("register novarocks_worker_announce_total")
});

static BACKEND_HEARTBEAT_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "novarocks_worker_heartbeat_total",
            "Cumulative outcomes of coordinator heartbeat probes to workers.",
        ),
        &["outcome"],
    )
    .expect("register novarocks_worker_heartbeat_total")
});

/// Explicit collector registry owned by one Coordinator management host.
///
/// This keeps FE's metrics surface role-local even when a process supervises
/// both Coordinator and Backend application hosts.
pub(crate) struct CoordinatorMetricsRegistry {
    registry: Registry,
    scrape: Mutex<()>,
    process_memory: Option<process_memory::ProcessMemoryGauges>,
    control_runtime: Option<CoordinatorRuntimeMetrics>,
    query_history: std::sync::OnceLock<query_history::QueryHistoryGauges>,
    cluster_memory: std::sync::OnceLock<crate::cluster_memory::Metrics>,
    mv_reconciliation: std::sync::OnceLock<Arc<mv_reconciliation::Metrics>>,
}

impl CoordinatorMetricsRegistry {
    #[cfg(test)]
    pub(crate) fn new() -> Result<Arc<Self>, String> {
        Self::with_role_observations(None, None)
    }

    /// Bind the original role runtime and optional Server memory sampler.
    /// Each scrape refreshes these observations before gathering.
    pub(crate) fn with_role_observations(
        observation: Option<CoordinatorProcessMemoryObservation>,
        attempt_runtime: Option<&CoordinatorAttemptRuntime>,
    ) -> Result<Arc<Self>, String> {
        refresh_coordinator_gauges();
        let registry = Registry::new();
        register_node_info(&registry, ClusterRole::Coordinator)?;
        for collector in [
            Box::new(TASK_SCHEDULED_TOTAL.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(HEARTBEAT_RTT_SECONDS.clone()),
            Box::new(BACKEND_REGISTRY_ENTRIES.clone()),
            Box::new(BACKEND_IDENTITY_VERIFIED.clone()),
            Box::new(BACKEND_REPORTED_STATE.clone()),
            Box::new(BACKEND_ENDPOINT_OWNERSHIP.clone()),
            Box::new(BACKEND_ELIGIBLE.clone()),
            Box::new(BACKEND_TOPOLOGY_REVISION.clone()),
            Box::new(BACKEND_ANNOUNCE_TOTAL.clone()),
            Box::new(BACKEND_HEARTBEAT_TOTAL.clone()),
        ] {
            registry.register(collector).map_err(|error| {
                format!("register coordinator metric collector failed: {error}")
            })?;
        }
        dml_publication::register_collectors(&registry)?;
        task_creation::register_collectors(&registry)?;
        rpc_transport::register_collectors(&registry)?;
        let process_memory = observation
            .map(|observation| {
                process_memory::ProcessMemoryGauges::register(&registry, observation)
            })
            .transpose()?;
        if let Some(runtime) = attempt_runtime {
            runtime.termination.register(&registry)?;
        }
        let control_runtime = attempt_runtime
            .map(|runtime| runtime.metrics(&registry))
            .transpose()?;
        Ok(Arc::new(Self {
            registry,
            scrape: Mutex::new(()),
            process_memory,
            control_runtime,
            query_history: std::sync::OnceLock::new(),
            cluster_memory: std::sync::OnceLock::new(),
            mv_reconciliation: std::sync::OnceLock::new(),
        }))
    }

    pub(crate) fn install_trino(
        &self,
        observation: &novarocks_trino_http::TrinoProtocolObservation,
    ) -> Result<(), String> {
        observation
            .register(&self.registry)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn install_executor_observations(
        &self,
        dispatcher: ElasticExecutorObservation,
        connector: ElasticExecutorObservation,
    ) -> Result<(), String> {
        executors::register(&self.registry, dispatcher, connector)
    }

    pub(crate) fn install_cluster_memory(
        &self,
        metrics: crate::cluster_memory::Metrics,
    ) -> Result<(), String> {
        metrics.register(&self.registry)?;
        self.cluster_memory
            .set(metrics)
            .map_err(|_| "cluster memory observation already installed".into())
    }

    pub(crate) fn install_mv_reconciliation(
        &self,
        count_entries: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Result<Arc<mv_reconciliation::Metrics>, String> {
        let metrics = Arc::new(
            mv_reconciliation::Metrics::register(&self.registry, count_entries)
                .map_err(|error| error.to_string())?,
        );
        self.mv_reconciliation
            .set(metrics.clone())
            .map_err(|_| "MV reconciliation metrics already installed".to_string())?;
        Ok(metrics)
    }

    pub(crate) fn install_query_history(
        &self,
        owner: novarocks_query::session_control::QueryControlService,
    ) -> Result<(), String> {
        if owner.client_query_history_status().is_none() {
            return Ok(());
        }
        let metrics = query_history::QueryHistoryGauges::register(&self.registry, owner)?;
        self.query_history
            .set(metrics)
            .map_err(|_| "query history observation already installed".into())
    }

    pub(super) fn gather(&self) -> Vec<prometheus::proto::MetricFamily> {
        // Sampling and collection happen in one scrape order.
        let _scrape = self.scrape.lock().expect("coordinator metrics scrape lock");
        if let Some(memory) = &self.process_memory {
            memory.publish();
        }
        if let Some(runtime) = &self.control_runtime {
            runtime.sample();
        }
        if let Some(metrics) = self.query_history.get() {
            metrics.sample();
        }
        if let Some(metrics) = self.cluster_memory.get() {
            metrics.sample();
        }
        if let Some(metrics) = self.mv_reconciliation.get() {
            metrics.sample();
        }
        self.registry.gather()
    }
}

pub(crate) fn observe_tasks_scheduled(count: usize) {
    Lazy::force(&TASK_SCHEDULED_TOTAL).inc_by(count as u64);
}

/// Record an FE-owned backend heartbeat observation without coupling the
/// heartbeat transport to Core's former gRPC client implementation.
pub fn observe_worker_heartbeat_rtt(duration: Duration) {
    Lazy::force(&HEARTBEAT_RTT_SECONDS).observe(duration.as_secs_f64());
}

pub(crate) fn record_worker_announce(outcome: &'static str) {
    BACKEND_ANNOUNCE_TOTAL.with_label_values(&[outcome]).inc();
}

pub(crate) fn record_worker_heartbeat(outcome: &'static str) {
    BACKEND_HEARTBEAT_TOTAL.with_label_values(&[outcome]).inc();
}

/// Publishes already-counted backend registry facts as neutral scalars.
///
/// The runtime registry remains the membership owner. This module owns only
/// the stable metric names and label sets, so observability does not become a
/// second membership authority.
pub(crate) fn publish_worker_topology_metrics(
    snapshot: crate::topology_metrics::WorkerTopologyMetricsSnapshot,
) {
    let crate::topology_metrics::WorkerTopologyMetricsSnapshot {
        entries,
        identity_verified,
        reported_running,
        reported_draining,
        endpoint_owned,
        endpoint_unowned,
        eligible,
        revision,
    } = snapshot;
    Lazy::force(&BACKEND_REGISTRY_ENTRIES).set(entries as i64);
    Lazy::force(&BACKEND_IDENTITY_VERIFIED).set(identity_verified as i64);
    Lazy::force(&BACKEND_ELIGIBLE).set(eligible as i64);
    Lazy::force(&BACKEND_TOPOLOGY_REVISION).set(revision as i64);
    for (metric, states) in [
        (
            &*BACKEND_REPORTED_STATE,
            [
                ("running", reported_running),
                ("draining", reported_draining),
                ("unspecified", 0),
            ],
        ),
        (
            &*BACKEND_ENDPOINT_OWNERSHIP,
            [
                ("owned", endpoint_owned),
                ("unowned", endpoint_unowned),
                ("unknown", 0),
            ],
        ),
    ] {
        for (state_name, count) in states {
            metric.with_label_values(&[state_name]).set(count as i64);
        }
    }
}
#[cfg(test)]
pub(crate) fn render_metrics(registry: &CoordinatorMetricsRegistry) -> Result<String, String> {
    novarocks_node_management::metrics_encoding::MetricsFormat::Prometheus
        .encode_text(&registry.gather())
        .map_err(|error| error.to_string())
        .and_then(|body| String::from_utf8(body).map_err(|error| error.to_string()))
}

#[cfg(test)]
fn render_metrics_json(registry: &CoordinatorMetricsRegistry) -> Result<String, String> {
    novarocks_node_management::management_http::encode_metrics_json(&registry.gather())
}

fn refresh_coordinator_gauges() {
    Lazy::force(&TASK_SCHEDULED_TOTAL);
    Lazy::force(&HEARTBEAT_RTT_SECONDS);
    Lazy::force(&BACKEND_REGISTRY_ENTRIES);
    Lazy::force(&BACKEND_IDENTITY_VERIFIED);
    Lazy::force(&BACKEND_REPORTED_STATE);
    Lazy::force(&BACKEND_ENDPOINT_OWNERSHIP);
    Lazy::force(&BACKEND_ELIGIBLE);
    Lazy::force(&BACKEND_TOPOLOGY_REVISION);
    Lazy::force(&BACKEND_ANNOUNCE_TOTAL);
    Lazy::force(&BACKEND_HEARTBEAT_TOTAL);
    dml_publication::ensure_label_families();
    ensure_coordinator_metric_label_families();
}

/// Make the documented FE metric families observable before their first event
/// without resetting values already published by their application owner.
fn ensure_coordinator_metric_label_families() {
    for state in ["running", "draining", "unspecified"] {
        let _ = BACKEND_REPORTED_STATE.get_metric_with_label_values(&[state]);
    }
    for state in ["owned", "unowned", "unknown"] {
        let _ = BACKEND_ENDPOINT_OWNERSHIP.get_metric_with_label_values(&[state]);
    }
    for outcome in ["accepted", "rejected"] {
        let _ = BACKEND_ANNOUNCE_TOTAL.get_metric_with_label_values(&[outcome]);
    }
    for outcome in [
        "verified",
        "failed",
        "retired_responder",
        "control_endpoint_mismatch",
        "deployment_mismatch",
        "descriptor_conflict",
        "invalid_catalog_commitment",
    ] {
        let _ = BACKEND_HEARTBEAT_TOTAL.get_metric_with_label_values(&[outcome]);
    }
}

#[cfg(test)]
pub(crate) fn test_auth(allow: bool) -> std::sync::Arc<dyn novarocks_http_access::Authenticator> {
    use novarocks_http_security::{PreparedAuthentication, config::*};
    PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: allow,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        jwt: None,
        passwords: vec![],
        groups: None,
    })
    .unwrap()
    .start(1)
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinator_registry() -> Arc<CoordinatorMetricsRegistry> {
        CoordinatorMetricsRegistry::new().expect("create coordinator metrics registry")
    }

    #[test]
    fn process_memory_readings_refresh_on_every_scrape() {
        use novarocks_memory::observe::{AllocatorInternalsReading, PhysicalMemoryReading};
        use std::sync::atomic::{AtomicU64, Ordering};
        let resident = Arc::new(AtomicU64::new(4096));
        let sampled = Arc::clone(&resident);
        let registry = CoordinatorMetricsRegistry::with_role_observations(
            Some(CoordinatorProcessMemoryObservation {
                allocator: "jemalloc",
                sample: Arc::new(move || PhysicalMemoryReading {
                    cgroup_anonymous_bytes: None,
                    process_resident_bytes: Some(sampled.load(Ordering::SeqCst)),
                    allocator_internals: Some(AllocatorInternalsReading {
                        allocated_bytes: 100,
                        active_bytes: 200,
                        resident_bytes: 300,
                    }),
                }),
            }),
            None,
        )
        .expect("create coordinator metrics registry");
        let body = render_metrics(registry.as_ref()).expect("render metrics");
        assert!(body.contains(r#"novarocks_process_allocator_info{allocator="jemalloc"} 1"#));
        assert!(
            body.contains(r#"novarocks_process_allocator_memory_bytes{statistic="allocated"} 100"#)
        );
        assert!(
            body.contains(r#"novarocks_process_allocator_memory_bytes{statistic="resident"} 300"#)
        );
        assert!(body.contains(
            r#"novarocks_process_physical_memory_bytes{source="process_resident"} 4096"#
        ));
        assert!(!body.contains(r#"source="cgroup_anonymous""#));
        resident.store(8192, Ordering::SeqCst);
        let body = render_metrics(registry.as_ref()).expect("render metrics");
        assert!(body.contains(
            r#"novarocks_process_physical_memory_bytes{source="process_resident"} 8192"#
        ));
        assert!(
            !render_metrics(coordinator_registry().as_ref())
                .expect("render metrics")
                .contains("novarocks_process_allocator_info")
        );
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn elastic_executor_metrics_keep_role_local_owner_labels_and_absolute_counters() {
        use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
        use novarocks_query::cpu::{
            CoordinatorCpuExecutorConfig, CoordinatorCpuExecutorOwner, DispatchExecutorOwner,
            ElasticPublishRefusal, ExecutorJobReceipt,
        };
        use std::{num::NonZeroUsize, time::Instant};

        type Job = Box<dyn FnOnce() + Send>;

        fn expect_samples(registry: &CoordinatorMetricsRegistry, expected: &[[u64; 3]; 2]) {
            let text = render_metrics(registry).unwrap();
            let json: Vec<serde_json::Value> =
                serde_json::from_str(&render_metrics_json(registry).unwrap()).unwrap();
            let labels = ["dispatcher", "connector_io"];
            let metrics = [
                "novarocks_coordinator_executor_threads",
                "novarocks_coordinator_executor_running_jobs",
                "novarocks_coordinator_executor_thread_spawn_failures_total",
            ];
            for (label, values) in labels.into_iter().zip(expected) {
                for (metric, value) in metrics.into_iter().zip(values) {
                    let sample = format!(r#"{metric}{{executor="{label}"}} {value}"#);
                    assert!(text.lines().any(|line| line == sample), "missing {sample}");
                    assert_eq!(
                        json.iter()
                            .filter(|row| row["tags"]
                                == serde_json::json!({
                                    "metric": metric,
                                    "executor": label,
                                }))
                            .map(|row| row["value"].as_f64().unwrap())
                            .collect::<Vec<_>>(),
                        [*value as f64],
                    );
                }
            }
        }

        async fn observe_job(
            registry: &CoordinatorMetricsRegistry,
            expected: &mut [[u64; 3]; 2],
            owner_index: usize,
            start: impl Fn(Job) -> Result<ExecutorJobReceipt<()>, ElasticPublishRefusal>,
            fault: impl FnOnce(std::io::Error),
        ) {
            fault(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "reported thread failure",
            ));
            assert!(start(Box::new(|| panic!("a refused job must never run"))).is_err());
            expected[owner_index][2] = 1;
            expect_samples(registry, expected);

            let (entered, running) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::sync_channel(1);
            let mut receipt = start(Box::new(move || {
                entered.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(5))
                    .expect("release test executor job");
            }))
            .unwrap();
            tokio::time::timeout(Duration::from_secs(5), running)
                .await
                .unwrap()
                .unwrap();
            expected[owner_index] = [1, 1, 1];
            expect_samples(registry, expected);

            release.send(()).unwrap();
            std::future::poll_fn(|cx| receipt.poll_result(cx))
                .await
                .unwrap();
            std::future::poll_fn(|cx| receipt.poll_actual_exit(cx))
                .await
                .unwrap();
            expected[owner_index] = [1, 0, 1];
            expect_samples(registry, expected);
        }

        let mut dispatcher = DispatchExecutorOwner::new();
        let mut connector = ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
        let registry = coordinator_registry();
        registry
            .install_executor_observations(dispatcher.observation(), connector.observation())
            .unwrap();
        let separate_dispatcher = DispatchExecutorOwner::new();
        let separate_connector =
            ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
        let separate_registry = coordinator_registry();
        separate_registry
            .install_executor_observations(
                separate_dispatcher.observation(),
                separate_connector.observation(),
            )
            .unwrap();

        let mut expected = [[0; 3]; 2];
        expect_samples(&registry, &expected);
        let dispatch = dispatcher.executor();
        let observe_dispatch = dispatch.submitter();
        observe_job(
            &registry,
            &mut expected,
            0,
            |work| observe_dispatch.start_job(work),
            |error| observe_dispatch.fail_next_thread_spawn_for_test(error),
        )
        .await;
        observe_job(
            &registry,
            &mut expected,
            1,
            |work| connector.executor_for_test().start_job(work),
            |error| {
                connector
                    .executor_for_test()
                    .fail_next_thread_spawn_for_test(error)
            },
        )
        .await;
        expect_samples(&separate_registry, &[[0; 3]; 2]);

        let one = NonZeroUsize::new(1).unwrap();
        let mut cpu =
            CoordinatorCpuExecutorOwner::try_new(CoordinatorCpuExecutorConfig::new(one, one))
                .unwrap();
        let cpu_executor = cpu.executor();
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::sync_channel(1);
        let work = cpu_executor.execute_preserving(move || {
            entered.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5))
                .expect("release fixed CPU job");
        });
        let observe = async {
            tokio::time::timeout(Duration::from_secs(5), running)
                .await
                .unwrap()
                .unwrap();
            expect_samples(&registry, &expected);
            release.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(work, observe);
        result.unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        cpu.shutdown_until(deadline).await.unwrap();
        dispatcher.shutdown_until(deadline).await.unwrap();
        connector.shutdown_until(deadline).await.unwrap();
        expect_samples(&registry, &[[0, 0, 1]; 2]);
    }

    #[test]
    fn rendered_metrics_include_cluster_core_names() {
        observe_tasks_scheduled(1);
        observe_worker_heartbeat_rtt(Duration::from_millis(5));

        let registry = coordinator_registry();
        let body = render_metrics(registry.as_ref()).expect("render metrics");
        assert!(body.contains("novarocks_task_scheduled_total"));
        assert!(body.contains("novarocks_heartbeat_rtt_seconds"));
        assert!(body.contains("novarocks_worker_registrations"));
        assert!(body.contains("novarocks_eligible_workers"));
        assert!(body.contains("novarocks_worker_announce_total"));
        assert!(body.contains("novarocks_worker_heartbeat_total"));
        let node_samples = body
            .lines()
            .filter(|line| line.starts_with("novarocks_node_info{"))
            .collect::<Vec<_>>();
        assert_eq!(
            node_samples,
            [r#"novarocks_node_info{role="coordinator"} 1"#]
        );
    }

    #[test]
    fn coordinator_registry_renders_dml_publication_collectors() {
        dml_publication::observe_terminal(
            novarocks_connector_types::LakePublicationFamily::Ctas,
            crate::dml::attempt::DmlPublicationPhase::PublicationPossible,
            novarocks_connector_types::LakePublicationDisposition::KnownCommitted,
            crate::dml::attempt::DmlPublicationFinalization::Failed,
        );

        let registry = coordinator_registry();
        let body = render_metrics(registry.as_ref()).expect("render metrics");
        assert!(
            body.contains("novarocks_dml_publication_terminal_total"),
            "{body}"
        );
        let line = body
            .lines()
            .find(|line| {
                line.starts_with("novarocks_dml_publication_terminal_total")
                    && line.contains("family=\"ctas\"")
                    && line.contains("finalization=\"failed\"")
                    && line.contains("phase=\"publication_possible\"")
                    && line.contains("disposition=\"known_committed\"")
            })
            .expect("rendered CTAS finalization-failure metric");
        let value = line
            .rsplit_once(' ')
            .expect("metric line has a value")
            .1
            .parse::<u64>()
            .expect("metric value is an integer");
        assert!(value >= 1, "{line}");
    }

    #[test]
    fn worker_topology_gauges_preserve_the_last_nonzero_coordinator_snapshot() {
        publish_worker_topology_metrics(crate::topology_metrics::WorkerTopologyMetricsSnapshot {
            entries: 11,
            identity_verified: 6,
            reported_running: 5,
            reported_draining: 4,
            endpoint_owned: 9,
            endpoint_unowned: 2,
            eligible: 5,
            revision: 42,
        });

        let registry = coordinator_registry();
        let first = render_metrics(registry.as_ref()).expect("render first metrics snapshot");
        let second = render_metrics(registry.as_ref()).expect("render second metrics snapshot");

        for body in [&first, &second] {
            assert!(body.contains("novarocks_worker_registrations 11"), "{body}");
            assert!(
                body.contains("novarocks_worker_identity_verified 6"),
                "{body}"
            );
            assert!(
                body.contains("novarocks_worker_reported_state{state=\"running\"} 5"),
                "{body}"
            );
            assert!(body.contains("novarocks_eligible_workers 5"), "{body}");
            assert!(
                body.contains("novarocks_worker_endpoint_ownership{state=\"owned\"} 9"),
                "{body}"
            );
            assert!(
                body.contains("novarocks_worker_topology_revision 42"),
                "{body}"
            );
        }
    }

    #[test]
    fn rendered_json_metrics_are_fe_metrics_compatible_array() {
        observe_tasks_scheduled(1);
        let registry = coordinator_registry();
        let body = render_metrics_json(registry.as_ref()).expect("render json metrics");
        let value: serde_json::Value = serde_json::from_str(&body).expect("parse json metrics");
        let rows = value.as_array().expect("json metrics array");
        assert!(rows.iter().any(|row| {
            row.get("tags")
                .and_then(|tags| tags.get("metric"))
                .and_then(serde_json::Value::as_str)
                == Some("novarocks_task_scheduled_total")
        }));
    }

    #[test]
    fn coordinator_registry_excludes_foreign_process_collectors() {
        let foreign = prometheus::IntGauge::new(
            "novarocks_backend_foreign_registry_test_gauge",
            "Foreign collector used to prove Coordinator registry isolation.",
        )
        .expect("create foreign collector");
        prometheus::default_registry()
            .register(Box::new(foreign))
            .expect("register foreign process collector");

        let registry = coordinator_registry();
        let body = render_metrics(registry.as_ref()).expect("render coordinator metrics");
        assert!(
            !body.contains("novarocks_backend_foreign_registry_test_gauge"),
            "Coordinator endpoint must not gather process-global collector families: {body}"
        );
    }
}
