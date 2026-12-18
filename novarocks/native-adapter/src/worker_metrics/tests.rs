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

//! These tests observe the private Worker registry, its scrape lock and metric encoders.

mod file_cache;

use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier};

use prometheus::{IntGauge, Opts, Registry};

use super::*;

#[test]
fn exchange_json_requires_the_original_runtime_and_reports_its_exact_limits() {
    use novarocks_execution::runtime::execution_runtime::{
        ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig,
    };
    let absent = WorkerMetricsRegistry::new().unwrap();
    let absent_rows: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&absent).unwrap()).unwrap();
    assert!(absent_rows.as_array().unwrap().iter().any(|row| {
        row["tags"]["metric"] == "novarocks_exchange_flow_snapshot_available"
            && row["value"].as_f64() == Some(0.0)
    }));
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice: novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 4096,
                partitioning_buffer_bytes: novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                operator_buffer_chunks: 1,
                local_exchange_buffer_mem_limit_per_driver: 4096,
                local_exchange_max_buffered_rows: 32,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            crate::test_catalogue::execution_function_set(),
            crate::worker_test_support::test_local_memory(),
            ExchangeFlowLimits::try_new(
                8 * 1024,
                std::time::Duration::from_millis(7),
                std::num::NonZeroUsize::new(
                    novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
                )
                .expect("unit bound"),
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let metrics = WorkerMetricsRegistry::new()
        .unwrap()
        .with_exchange_flow(runtime);
    assert!(
        render_metrics(&metrics)
            .unwrap()
            .contains("novarocks_memory_waits_active 0\n")
    );
    let rows: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&metrics).unwrap()).unwrap();
    let rows = rows.as_array().unwrap();
    for (metric, label, name, value) in [
        (
            "novarocks_exchange_receive_window_bytes",
            "state",
            "limit_per_instance",
            8192,
        ),
        (
            "novarocks_exchange_send_buffer_bytes",
            "state",
            "threshold_per_output",
            4096,
        ),
        (
            "novarocks_exchange_send_buffer_bytes",
            "state",
            "retained",
            0,
        ),
        (
            "novarocks_exchange_flow_limits",
            "limit",
            "transport_timeout_ms",
            7,
        ),
        (
            "novarocks_exchange_receive_window_bytes",
            "state",
            "granted_not_received",
            0,
        ),
        ("novarocks_exchange_send_activity", "resource", "calls", 0),
    ] {
        assert!(
            rows.iter().any(|row| row["tags"]["metric"] == metric
                && row["tags"][label] == name
                && row["value"].as_f64() == Some(f64::from(value))),
            "missing {metric}/{name}"
        );
    }
    assert!(rows.iter().any(|row| row["tags"]["metric"]
        == "novarocks_exchange_flow_snapshot_available"
        && row["value"].as_f64() == Some(1.0)));
    for (metric, label, names) in [
        (
            "novarocks_exchange_send_events_total",
            "event",
            &[
                "data_rpcs",
                "data_units",
                "replay_units",
                "piggybacked_backlogs",
                "piggybacked_ends",
                "standalone_backlogs",
                "standalone_ends",
            ][..],
        ),
        (
            "novarocks_exchange_send_wire_bytes_total",
            "kind",
            &["all", "replay"][..],
        ),
    ] {
        for name in names {
            assert!(
                rows.iter().any(|row| row["tags"]["metric"] == metric
                    && row["tags"][label] == *name
                    && row["value"].as_f64() == Some(0.0)),
                "missing idle {metric}/{name}"
            );
        }
    }

    // Repeated scrapes of a cumulative value must contribute only its delta.
    let counter = IntCounter::new("sample_total", "Repeated samples").unwrap();
    for value in [2, 2, 3, 3] {
        update_exchange_counter(&counter, "data_units", value).unwrap();
        assert_eq!(counter.get(), value);
    }
}

struct UnusedPreparationHost;

impl novarocks_worker::ParticipationHost for UnusedPreparationHost {
    fn materialize(
        &self,
        _: novarocks_worker::SharedFactsRequest<'_>,
    ) -> Result<(), novarocks_worker::HostRejection> {
        panic!("metrics fixture must not materialize a participation")
    }
    fn release(
        &self,
        _: novarocks_execution_types::ParticipationRef,
    ) -> novarocks_worker::ReleasedParticipationEvidence {
        panic!("metrics fixture must not release a participation")
    }
    fn advance_shared_domain(
        &self,
        _: novarocks_execution_types::ParticipationRef,
        _: &novarocks_execution_types::task_execution::operation::ParticipationDomainUpdate,
    ) -> Result<(), novarocks_worker::HostRejection> {
        panic!("metrics fixture must not advance a participation")
    }
}

impl novarocks_worker::TaskExecutionHost for UnusedPreparationHost {
    fn close_participation_admission(&self, _: novarocks_execution_types::ParticipationRef) {}

    fn forget_participation_admission(&self, _: novarocks_execution_types::ParticipationRef) {}
    fn install_receiver(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
        _: novarocks_execution_types::task_execution::creation::TaskCreationInput,
        _preparation_stop: novarocks_worker::TaskPreparationContext<'_>,
    ) -> Result<novarocks_worker::PreparedTaskInstallation, novarocks_worker::HostRejection> {
        panic!("metrics fixture must not install a task")
    }
    fn remove_receiver(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
    ) {
    }
    fn retire_receiver_checked(
        &self,
        _: &novarocks_execution_types::TaskDescriptor,
        _: novarocks_worker::TaskIngressRetirement,
    ) -> Result<(), novarocks_worker::HostRejection> {
        panic!("metrics fixture must not retire a receiver")
    }
    fn install_inbound_capability(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
    ) -> Result<(), novarocks_worker::HostRejection> {
        panic!("metrics fixture must not install an inbound capability")
    }
    fn remove_inbound_capability(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
    ) {
    }
    fn submit_runnable(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
        _: novarocks_worker::TaskStatusReporter,
    ) -> Result<Arc<dyn novarocks_worker::RunnableTask>, novarocks_worker::HostRejection> {
        panic!("metrics fixture must not submit a task")
    }
    fn apply_task_domain(
        &self,
        _: &novarocks_execution_types::task_execution::descriptor::TaskDescriptor,
        _: &novarocks_execution_types::task_execution::operation::TaskDomainUpdate,
        _operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<u64>, novarocks_worker::HostRejection> {
        panic!("metrics fixture must not advance a task")
    }
}

fn preparation_owner() -> crate::worker_task_execution::tests::node_fixture::RpcNodeFixture {
    use crate::worker_task_execution::tests::node_fixture::{RpcNodeFixture, factory_from_host};
    RpcNodeFixture::start(
        novarocks_cluster_types::testkit::worker_process_id(),
        factory_from_host(Arc::new(UnusedPreparationHost)),
        Arc::new(UnusedPreparationHost),
        Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::default()),
        1,
    )
}

#[cfg(novarocks_dev_controls)]
#[test]
fn root_ownership_scrape_observes_original_node_and_omits_absent_samples_in_both_formats() {
    let absent = WorkerMetricsRegistry::new().unwrap();
    absent
        .root_ownership_gauges
        .with_label_values(&["channels"])
        .set(123);
    for (render, is_text) in [
        (
            render_metrics as fn(&WorkerMetricsRegistry) -> Result<String, String>,
            true,
        ),
        (render_metrics_json, false),
    ] {
        let text = render(&absent).unwrap();
        if is_text {
            assert!(text.contains("novarocks_root_ownership_snapshot_available 0"));
            assert!(!text.contains("novarocks_root_ownership{"));
        } else {
            let rows: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert!(
                !rows
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["tags"]["metric"] == "novarocks_root_ownership")
            );
            assert!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["tags"]["metric"]
                        == "novarocks_root_ownership_snapshot_available"
                        && row["value"].as_f64() == Some(0.0))
            );
        }
    }
    let owner = preparation_owner();
    let backend = WorkerMetricsRegistry::new()
        .unwrap()
        .with_worker_node(owner.control.clone());
    for render in [
        render_metrics as fn(&WorkerMetricsRegistry) -> Result<String, String>,
        render_metrics_json,
    ] {
        let text = render(&backend).unwrap();
        assert!(text.contains("novarocks_root_ownership"), "{text}");
    }
    assert!(
        render_metrics(&backend)
            .unwrap()
            .contains("novarocks_root_ownership_snapshot_available 1")
    );
}

fn assert_preparation_unavailable(prometheus: &str, json: &str) {
    assert!(prometheus.contains("novarocks_task_preparation_snapshot_available 0"));
    assert!(
        !prometheus.contains("novarocks_task_preparation{"),
        "{prometheus}"
    );
    let rows: serde_json::Value = serde_json::from_str(json).expect("metrics JSON");
    let rows = rows.as_array().expect("metric rows");
    assert!(rows.iter().any(|row| row["tags"]["metric"]
        == "novarocks_task_preparation_snapshot_available"
        && row["value"].as_f64() == Some(0.0)));
    assert!(
        !rows
            .iter()
            .any(|row| row["tags"]["metric"] == "novarocks_task_preparation")
    );
}

#[test]
fn preparation_without_owner_is_unavailable_in_both_formats() {
    let backend = WorkerMetricsRegistry::new().expect("Backend metrics");
    backend
        .preparation_gauges
        .with_label_values(&["positions", "used"])
        .set(123);
    assert_preparation_unavailable(
        &render_metrics(&backend).unwrap(),
        &render_metrics_json(&backend).unwrap(),
    );
    backend
        .protocol_retention_gauges
        .with_label_values(&["inbound", "records"])
        .set(123);
    let text = render_metrics(&backend).unwrap();
    assert!(!text.contains("novarocks_protocol_retention{"));
    for owner in ["participation", "ticket", "control", "inbound"] {
        assert!(text.contains(&format!(
            "novarocks_protocol_retention_snapshot_available{{owner=\"{owner}\"}} 0"
        )));
    }
    let json: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&backend).unwrap()).unwrap();
    assert!(
        !json
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["tags"]["metric"] == "novarocks_protocol_retention")
    );
}

#[test]
fn preparation_projects_exact_owner_ledger_in_both_formats() {
    let owner = preparation_owner();
    let snapshot = owner
        .control
        .try_preparation_snapshot()
        .unwrap()
        .expect("actual preparation owner sample");
    let backend = WorkerMetricsRegistry::new()
        .expect("Backend metrics")
        .with_worker_node(owner.control.clone());
    backend
        .preparation_gauges
        .with_label_values(&["positions", "used"])
        .set(123);
    let prometheus = render_metrics(&backend).expect("exact preparation scrape");
    let json = render_metrics_json(&backend).expect("exact preparation JSON");
    assert!(prometheus.contains("novarocks_task_preparation_snapshot_available 1"));
    let rows: serde_json::Value = serde_json::from_str(&json).unwrap();
    let rows = rows.as_array().unwrap();
    assert!(rows.iter().any(|row| row["tags"]["metric"]
        == "novarocks_task_preparation_snapshot_available"
        && row["value"].as_f64() == Some(1.0)));
    for (resource, dimension, value) in [
        ("positions", "used", snapshot.positions),
        ("waiting", "used", snapshot.waiting),
        ("queued_positions", "used", snapshot.queued_positions),
        ("workers", "used", snapshot.workers),
        ("workers", "limit", snapshot.worker_limit),
        ("bytes", "used", snapshot.bytes),
        ("withdrawn", "total", snapshot.withdrawn),
        ("exited", "total", snapshot.exited),
    ] {
        {
            assert!(prometheus.contains(&format!("novarocks_task_preparation{{dimension=\"{dimension}\",resource=\"{resource}\"}} {value}")), "{prometheus}");
            assert!(
                rows.iter()
                    .any(|row| row["tags"]["metric"] == "novarocks_task_preparation"
                        && row["tags"]["resource"] == resource
                        && row["tags"]["dimension"] == dimension
                        && row["value"].as_f64() == Some(value as f64)),
                "{json}"
            );
        }
    }
}

#[test]
fn query_resource_scrape_replaces_stale_gauge() {
    let active = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&active);
    let backend = WorkerMetricsRegistry::new()
        .expect("construct Backend registry")
        .with_rpc_query_resources(Arc::new(move || RpcQueryExecutionResourceSnapshot {
            active_contexts: observed.load(AtomicOrdering::Relaxed),
            active_fragments: 0,
        }));

    publish_backend_query_execution_resource("native_query_contexts_active", 1);
    let rendered = render_metrics(&backend).expect("render refreshed Backend metrics");
    assert!(rendered.contains(
        "novarocks_query_execution_resources{resource=\"native_query_contexts_active\"} 0"
    ));

    active.store(2, AtomicOrdering::Relaxed);
    let rendered = render_metrics(&backend).expect("render changed Backend metrics");
    assert!(rendered.contains(
        "novarocks_query_execution_resources{resource=\"native_query_contexts_active\"} 2"
    ));
}

#[test]
fn role_registry_excludes_foreign_registry_families() {
    let foreign = Registry::new();
    let foreign_metric = IntGauge::with_opts(Opts::new(
        "novarocks_coordinator_only_fixture",
        "A foreign role metric for isolation coverage.",
    ))
    .expect("construct foreign collector");
    foreign
        .register(Box::new(foreign_metric))
        .expect("register foreign collector");

    let backend = WorkerMetricsRegistry::new().expect("construct Backend registry");
    let rendered = render_metrics(&backend).expect("render Backend metrics");
    assert!(rendered.contains("novarocks_query_execution_resources"));
    assert!(rendered.contains("novarocks_task_execution_tasks_created_total"));
    assert!(rendered.contains("novarocks_exchange_shuffle_bytes_total"));
    assert!(!rendered.contains("novarocks_coordinator_only_fixture"));
    let node_samples = rendered
        .lines()
        .filter(|line| line.starts_with("novarocks_node_info{"))
        .collect::<Vec<_>>();
    assert_eq!(node_samples, [r#"novarocks_node_info{role="worker"} 1"#]);
    assert!(
        rendered.contains("novarocks_control_runtime_observation_available{source=\"counters\"} 0")
    );
    assert!(!rendered.contains("novarocks_control_runtime_inputs{"));
    assert!(!rendered.contains("novarocks_control_runtime_inventory{"));
    assert!(rendered.contains("novarocks_saturation_source_available{source=\"exchange_slot\"} 0"));
}

#[test]
fn worker_projection_and_unavailable_exchange_are_rendered_in_both_formats() {
    let owner = preparation_owner();
    let inbound = novarocks_worker::TaskInboundCapabilities::new();
    let backend = WorkerMetricsRegistry::new()
        .expect("construct Backend registry")
        .with_worker_node(owner.control.clone())
        .with_inbound_retention(Arc::clone(&inbound));
    let rendered = render_metrics(&backend).expect("render Backend metrics");
    for (owner, resource) in [
        ("participation", "compact_participations"),
        ("participation", "failed_custodians"),
        ("ticket", "ticket_records"),
        ("control", "directory_records"),
        ("inbound", "records"),
    ] {
        assert!(
            rendered.contains(&format!(
                "novarocks_protocol_retention{{owner=\"{owner}\",resource=\"{resource}\"}} 0"
            )),
            "{rendered}"
        );
    }
    assert!(rendered.contains("novarocks_worker_node_snapshot_available 1"));
    assert!(
        rendered.contains("novarocks_control_runtime_observation_available{source=\"counters\"} 1")
    );
    assert!(
        rendered
            .contains("novarocks_control_runtime_inputs{class=\"lifecycle\",resource=\"steps\"}")
    );
    assert!(
        rendered.contains("novarocks_control_runtime_ledger{resource=\"blocking_lock_attempts\"}")
    );
    for resource in [
        "active_tasks",
        "preparing_tasks",
        "preparing_bytes",
        "requests",
        "participations",
    ] {
        assert!(
            rendered.contains(&format!(
                "novarocks_worker_node_resources{{resource=\"{resource}\"}} 0"
            )),
            "{rendered}"
        );
    }
    let json = render_metrics_json(&backend).expect("render Backend JSON");
    let rows: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    assert!(rows.as_array().is_some_and(|rows| rows.iter().any(|row| {
        row["tags"]["metric"] == "novarocks_control_runtime_inputs"
            && row["tags"]["class"] == "control"
            && row["tags"]["resource"] == "steps"
            && row["value"].as_f64().is_some_and(|value| value >= 0.0)
    })));
    assert!(rows.as_array().is_some_and(|rows| rows.iter().any(|row| {
        row["tags"]["metric"] == "novarocks_protocol_retention"
            && row["tags"]["owner"] == "ticket"
            && row["tags"]["resource"] == "ticket_records"
            && row["value"].as_f64() == Some(0.0)
    })));
    assert!(rows.as_array().is_some_and(|rows| rows.iter().any(|row| {
        row["tags"]["metric"] == "novarocks_saturation_source_available"
            && row["tags"]["source"] == "exchange_slot"
            && row["value"].as_f64() == Some(0.0)
    })));
    for resource in [
        "active_tasks",
        "preparing_tasks",
        "preparing_bytes",
        "requests",
        "participations",
    ] {
        assert!(
            rows.as_array()
                .unwrap()
                .iter()
                .any(
                    |row| row["tags"]["metric"] == "novarocks_worker_node_resources"
                        && row["tags"]["resource"] == resource
                        && row["value"].as_f64() == Some(0.0)
                ),
            "{json}"
        );
    }
}

fn process_memory(
    allocator: &'static str,
    allocator_settings: Vec<(&'static str, i64)>,
    sample: impl Fn() -> PhysicalMemoryReading + Send + Sync + 'static,
) -> ProcessMemoryObservation {
    ProcessMemoryObservation {
        pressure: None,
        memory_pool: None,
        file_cache: Arc::new(|| FileCacheSnapshot::Disabled),
        allocator,
        allocator_settings,
        visible_memory: Some((16 << 30, "cgroup")),
        sample: Arc::new(move || {
            let mut counted = AttributionSnapshot::default();
            counted.process.small.live_bytes = 1024;
            counted.process.tagged.live_bytes = 3072;
            counted.process.total.live_bytes = 4096;
            (counted, sample())
        }),
    }
}

fn attribution_fixture() -> AttributionSnapshot {
    use novarocks_memory::attribution::readout::ClassFacts;
    use novarocks_memory::lane::{MAX_RECORDS, RegionSnapshot, UNATTRIBUTED_RECORDS};
    let mut sample = AttributionSnapshot::default();
    sample.process.small.live_bytes = 80;
    sample.process.small.allocated_total_bytes = 100;
    sample.process.small.deallocated_total_bytes = 20;
    sample.process.small.allocations = 3;
    sample.process.small.reallocations = 4;
    sample.process.small.failures = 5;
    sample.process.small_deallocations = 2;
    sample.process.tagged.live_bytes = 1024;
    sample.process.tagged.allocated_total_bytes = 2048;
    sample.process.tagged.deallocated_total_bytes = 1024;
    sample.process.tagged.allocations = 7;
    sample.process.tagged.reallocations = 8;
    sample.process.tagged.failures = 9;
    sample.process.tagged_deallocations = 6;
    sample.process.total_deallocations = 8;
    sample.classified = [
        ClassFacts {
            tagged_bytes: 512,
            r1_small_bytes: 20,
        },
        ClassFacts {
            tagged_bytes: 200,
            r1_small_bytes: 15,
        },
        ClassFacts {
            tagged_bytes: 256,
            r1_small_bytes: 5,
        },
    ];
    sample.unattributed_tagged_bytes = 56;
    sample.thread_roles[1] = Some("driver");
    sample.unattributed_by_role[0] = 16;
    sample.unattributed_by_role[1] = 40;
    let region_capacity = (MAX_RECORDS - UNATTRIBUTED_RECORDS) / 2;
    sample.regions = [
        RegionSnapshot {
            capacity: region_capacity,
            active: 1,
            residual_retained: 2,
            pending_reclaim: 3,
            residual_tagged_bytes: 1032,
            residual_r1_small_bytes: 7,
        },
        RegionSnapshot {
            capacity: region_capacity,
            active: 4,
            residual_retained: 5,
            pending_reclaim: 6,
            residual_tagged_bytes: 2056,
            residual_r1_small_bytes: 11,
        },
    ];
    sample.ledger_blind_spot_bytes = 40;
    sample.tagged_reconciliation_bytes = 0;
    sample.records = [
        [1, 2, 3],
        [4, 5, 6],
        [7, 8, 9],
        [u64::from(UNATTRIBUTED_RECORDS), 0, 0],
    ];
    sample.record_capacity = MAX_RECORDS;
    sample.record_high_water = UNATTRIBUTED_RECORDS + 45;
    sample.draining_records = 3;
    sample.record_segment_requested_bytes = 262144;
    sample.observation_metadata_bytes = Some(2048);
    sample.faults.binding_failures = 1;
    sample.faults.record_exhaustions = 2;
    sample.faults.orphan_events = 3;
    sample.faults.residual_growth_events = 4;
    sample.faults.scope_refusals = 5;
    sample.faults.reclaim_nonzero_events = 6;
    sample.faults.generation_exhaustions = 7;
    sample.faults.pinned_slots = 2;
    sample.sampled_at_unix_millis = Some(1_700_000_000_000);
    sample.sequence_sum = 42;
    sample
}

fn attribution_backend(
    sample: impl Fn() -> AttributionSnapshot + Send + Sync + 'static,
) -> WorkerMetricsRegistry {
    WorkerMetricsRegistry::new()
        .unwrap()
        .with_process_memory(ProcessMemoryObservation {
            pressure: None,
            memory_pool: None,
            file_cache: Arc::new(|| FileCacheSnapshot::Disabled),
            allocator: "system",
            allocator_settings: Vec::new(),
            visible_memory: None,
            sample: Arc::new(move || (sample(), PhysicalMemoryReading::default())),
        })
        .unwrap()
}

#[test]
fn worker_pool_gauges_follow_query_close_and_actual_refund() {
    let memory =
        Arc::new(novarocks_memory::LocalMemoryManager::for_worker(1000, 300, 650).unwrap());
    let query = memory
        .open_query(novarocks_memory::ExternalRef::new(7, 9), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(1),
        )
        .unwrap();
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600 - ATTRIBUTION_TOKEN_BYTES, 8).unwrap();
    // SAFETY: the original nonzero block is returned below with the same layout.
    let block = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    let mut observation = process_memory("system", Vec::new(), PhysicalMemoryReading::default);
    observation.memory_pool = Some(memory);
    let backend = WorkerMetricsRegistry::new()
        .unwrap()
        .with_process_memory(observation)
        .unwrap();

    let text = render_metrics(&backend).unwrap();
    for (name, value) in [
        ("pool_capacity_bytes", 700),
        ("pool_accounted_bytes", 600),
        ("pool_residual_bytes", 0),
        ("query_contexts", 1),
        ("query_accounted_bytes", 600),
    ] {
        assert!(text.contains(&format!("novarocks_memory_{name} {value}\n")));
    }
    drop(query);
    drop(scope);
    let text = render_metrics(&backend).unwrap();
    assert!(text.contains("novarocks_memory_pool_accounted_bytes 600\n"));
    assert!(text.contains("novarocks_memory_pool_residual_bytes 600\n"));
    assert!(text.contains("novarocks_memory_query_contexts 0\n"));
    assert!(text.contains("novarocks_memory_query_accounted_bytes 0\n"));
    unsafe { allocator.dealloc(block, layout) };
    let rows: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&backend).unwrap()).unwrap();
    for name in ["pool_accounted_bytes", "pool_residual_bytes"] {
        assert!(rows.as_array().unwrap().iter().any(|row| {
            row["tags"]["metric"] == format!("novarocks_memory_{name}")
                && row["value"].as_f64() == Some(0.0)
        }));
    }
}

#[test]
fn attribution_families_export_all_bounded_dimensions_in_text_and_json() {
    use novarocks_memory::lane::{MAX_RECORDS, UNATTRIBUTED_RECORDS};
    let backend = attribution_backend(attribution_fixture);
    let rendered = render_metrics(&backend).unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&backend).unwrap()).unwrap();
    for (suffix, labels, value) in [
        ("process_counted_live_bytes", vec![("band", "small")], 80),
        ("process_counted_live_bytes", vec![("band", "tagged")], 1024),
        (
            "process_counted_operations_total",
            vec![("band", "small"), ("kind", "dealloc")],
            2,
        ),
        (
            "process_counted_operations_total",
            vec![("band", "tagged"), ("kind", "failure")],
            9,
        ),
        (
            "process_counted_requested_bytes_total",
            vec![("band", "small"), ("flow", "deallocated")],
            20,
        ),
        (
            "memory_attributed_bytes",
            vec![("band", "tagged"), ("class", "query")],
            512,
        ),
        (
            "memory_attributed_bytes",
            vec![("band", "r1_small"), ("class", "residual")],
            15,
        ),
        (
            "memory_attributed_bytes",
            vec![("band", "tagged"), ("class", "service")],
            256,
        ),
        ("memory_unattributed_bytes", vec![("role", "unknown")], 16),
        ("memory_unattributed_bytes", vec![("role", "driver")], 40),
        (
            "memory_lane_record_region_capacity",
            vec![("region", "funding")],
            i64::from((MAX_RECORDS - UNATTRIBUTED_RECORDS) / 2),
        ),
        (
            "memory_lane_record_region_capacity",
            vec![("region", "observation")],
            i64::from((MAX_RECORDS - UNATTRIBUTED_RECORDS) / 2),
        ),
        (
            "memory_lane_record_region",
            vec![("region", "funding"), ("state", "active")],
            1,
        ),
        (
            "memory_lane_record_region",
            vec![("region", "funding"), ("state", "residual_retained")],
            2,
        ),
        (
            "memory_lane_record_region",
            vec![("region", "funding"), ("state", "pending_reclaim")],
            3,
        ),
        (
            "memory_lane_record_region",
            vec![("region", "observation"), ("state", "active")],
            4,
        ),
        (
            "memory_lane_record_region",
            vec![("region", "observation"), ("state", "residual_retained")],
            5,
        ),
        (
            "memory_lane_record_region",
            vec![("region", "observation"), ("state", "pending_reclaim")],
            6,
        ),
        (
            "memory_lane_record_region_residual_bytes",
            vec![("band", "tagged"), ("region", "funding")],
            1032,
        ),
        (
            "memory_lane_record_region_residual_bytes",
            vec![("band", "r1_small"), ("region", "funding")],
            7,
        ),
        (
            "memory_lane_record_region_residual_bytes",
            vec![("band", "tagged"), ("region", "observation")],
            2056,
        ),
        (
            "memory_lane_record_region_residual_bytes",
            vec![("band", "r1_small"), ("region", "observation")],
            11,
        ),
        ("memory_ledger_blind_spot_bytes", vec![], 40),
        ("memory_attribution_reconcile_bytes", vec![], 0),
        (
            "memory_lane_records",
            vec![("class", "query"), ("production", "sealed")],
            2,
        ),
        (
            "memory_lane_records",
            vec![("class", "residual"), ("production", "stopped")],
            6,
        ),
        (
            "memory_lane_records",
            vec![("class", "unattributed"), ("production", "producing")],
            i64::from(UNATTRIBUTED_RECORDS),
        ),
        (
            "memory_lane_record_capacity",
            vec![],
            i64::from(MAX_RECORDS),
        ),
        (
            "memory_lane_record_high_water",
            vec![],
            i64::from(UNATTRIBUTED_RECORDS + 45),
        ),
        ("memory_lane_records_draining", vec![], 3),
        ("memory_lane_record_segment_requested_bytes", vec![], 262144),
        ("memory_observation_metadata_bytes", vec![], 2048),
        (
            "memory_attribution_faults_total",
            vec![("kind", "binding_failure")],
            1,
        ),
        (
            "memory_attribution_faults_total",
            vec![("kind", "generation_exhaustion")],
            7,
        ),
        ("memory_bound_threads", vec![], 2),
        (
            "memory_attribution_sample_unixtime_seconds",
            vec![],
            1700000000,
        ),
        ("memory_attribution_sequence_sum", vec![], 42),
    ] {
        let name = format!("novarocks_{suffix}");
        let text_labels = if labels.is_empty() {
            String::new()
        } else {
            format!(
                "{{{}}}",
                labels
                    .iter()
                    .map(|(key, value)| format!("{key}=\"{value}\""))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        };
        let line = format!("{name}{text_labels} {value}");
        assert!(rendered.contains(&line), "missing {line}\n{rendered}");
        assert!(
            json.as_array()
                .unwrap()
                .iter()
                .any(|row| row["tags"]["metric"] == name
                    && labels
                        .iter()
                        .all(|(key, value)| row["tags"][*key] == *value)
                    && row["value"].as_f64() == Some(value as f64)),
            "missing {line} in {json}"
        );
    }
    let rows = json.as_array().unwrap();
    for (family, count) in [
        ("memory_attributed_bytes", 6),
        ("memory_unattributed_bytes", 2),
        ("memory_lane_record_region_capacity", 2),
        ("memory_lane_record_region", 6),
        ("memory_lane_record_region_residual_bytes", 4),
        ("memory_lane_records", 12),
        ("memory_attribution_faults_total", 7),
        ("process_counted_operations_total", 8),
        ("process_counted_requested_bytes_total", 4),
    ] {
        let name = format!("novarocks_{family}");
        assert_eq!(
            rows.iter()
                .filter(|row| row["tags"]["metric"] == name)
                .count(),
            count
        );
    }
    assert!(!rendered.contains("novarocks_process_counted_live_bytes  "));
    assert!(!rendered.contains("novarocks_process_counted_live_bytes 80"));
    assert!(!rendered.contains("novarocks_memory_unattributed_bytes 56"));
    assert!(rendered.contains("Pending slot balances and in-flight events"));
    assert!(rendered.contains("Sampled pins of thread-local allocation attribution slots"));
}

#[test]
fn attribution_refresh_preserves_signed_samples_removes_unknowns_and_does_not_accumulate_reads() {
    let sample = Arc::new(Mutex::new(attribution_fixture()));
    let captured = Arc::clone(&sample);
    let backend = attribution_backend(move || *captured.lock().unwrap());
    let initial = render_metrics(&backend).unwrap();
    assert!(initial.contains("novarocks_memory_observation_metadata_bytes 2048"));
    assert!(initial.contains("novarocks_memory_unattributed_bytes{role=\"driver\"} 40"));
    {
        let mut current = sample.lock().unwrap();
        current.classified[0].tagged_bytes = -5;
        current.thread_roles[1] = None;
        current.unattributed_by_role[0] = -13;
        current.unattributed_by_role[1] = 0;
        current.unattributed_tagged_bytes = -13;
        current.regions[1].active = 0;
        current.regions[1].residual_tagged_bytes = -17;
        current.regions[1].residual_r1_small_bytes = -19;
        current.ledger_blind_spot_bytes = -7;
        current.tagged_reconciliation_bytes = 8;
        current.observation_metadata_bytes = None;
        current.sampled_at_unix_millis = None;
    }
    for _ in 0..2 {
        let rendered = render_metrics(&backend).unwrap();
        assert!(
            rendered
                .contains("novarocks_memory_attributed_bytes{band=\"tagged\",class=\"query\"} -5")
        );
        assert!(rendered.contains("novarocks_memory_ledger_blind_spot_bytes -7"));
        assert!(rendered.contains("novarocks_memory_attribution_reconcile_bytes 8"));
        assert!(rendered.contains("novarocks_memory_unattributed_bytes{role=\"unknown\"} -13"));
        assert!(!rendered.contains("novarocks_memory_unattributed_bytes{role=\"driver\"}"));
        assert!(rendered.contains(
            "novarocks_memory_lane_record_region{region=\"observation\",state=\"active\"} 0"
        ));
        assert!(rendered.contains(
            "novarocks_memory_lane_record_region_residual_bytes{band=\"tagged\",region=\"observation\"} -17"
        ));
        assert!(rendered.contains(
            "novarocks_memory_lane_record_region_residual_bytes{band=\"r1_small\",region=\"observation\"} -19"
        ));
        assert!(rendered.contains(
            "novarocks_process_counted_operations_total{band=\"small\",kind=\"dealloc\"} 2"
        ));
        assert!(!rendered.contains("novarocks_memory_observation_metadata_bytes "));
        assert!(!rendered.contains("novarocks_memory_work_records{"));
        assert!(!rendered.contains("novarocks_memory_work_bytes{"));
        assert!(!rendered.contains("novarocks_memory_work_observation_revision "));
        assert!(!rendered.contains("novarocks_memory_attribution_sample_unixtime_seconds "));
    }
    let rows: serde_json::Value =
        serde_json::from_str(&render_metrics_json(&backend).unwrap()).unwrap();
    assert!(!rows.as_array().unwrap().iter().any(|row| matches!(
        row["tags"]["metric"].as_str(),
        Some(
            "novarocks_memory_observation_metadata_bytes"
                | "novarocks_memory_attribution_sample_unixtime_seconds"
        )
    )));
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .any(
                |row| row["tags"]["metric"] == "novarocks_memory_ledger_blind_spot_bytes"
                    && row["value"].as_f64() == Some(-7.0)
            )
    );
    let rows = rows.as_array().unwrap();
    assert!(!rows.iter().any(|row| row["tags"]["role"] == "driver"));
    for (name, labels, value) in [
        (
            "novarocks_memory_unattributed_bytes",
            vec![("role", "unknown")],
            -13.0,
        ),
        (
            "novarocks_memory_lane_record_region",
            vec![("region", "observation"), ("state", "active")],
            0.0,
        ),
        (
            "novarocks_memory_lane_record_region_residual_bytes",
            vec![("band", "tagged"), ("region", "observation")],
            -17.0,
        ),
        (
            "novarocks_memory_lane_record_region_residual_bytes",
            vec![("band", "r1_small"), ("region", "observation")],
            -19.0,
        ),
    ] {
        assert!(rows.iter().any(|row| {
            row["tags"]["metric"] == name
                && labels
                    .iter()
                    .all(|(key, value)| row["tags"][*key] == *value)
                && row["value"].as_f64() == Some(value)
        }));
    }
}

#[test]
fn attribution_registry_ownership_and_signed_range_are_preserved() {
    let backend = attribution_backend(attribution_fixture);
    assert!(
        render_metrics(&backend)
            .unwrap()
            .contains("novarocks_memory_unattributed_bytes{role=\"unknown\"} 16")
    );
    let empty = WorkerMetricsRegistry::new().unwrap();
    let empty_text = render_metrics(&empty).unwrap();
    let empty_json = render_metrics_json(&empty).unwrap();
    for name in [
        "novarocks_memory_unattributed_bytes",
        "novarocks_memory_lane_record_region",
        "novarocks_memory_lane_record_region_capacity",
        "novarocks_memory_lane_record_region_residual_bytes",
    ] {
        assert!(!empty_text.contains(name));
        assert!(!empty_json.contains(name));
    }
    assert!(
        !render_metrics(&empty)
            .unwrap()
            .contains("novarocks_memory_attributed_bytes")
    );
    assert!(
        !render_metrics_json(&empty)
            .unwrap()
            .contains("novarocks_process_counted_live_bytes")
    );
    assert_eq!(signed_gauge_value(i128::MIN), i64::MIN);
    assert_eq!(signed_gauge_value(-1), -1);
    assert_eq!(signed_gauge_value(i128::MAX), i64::MAX);
}

#[test]
fn process_memory_readings_are_rendered_in_both_formats() {
    let reading = PhysicalMemoryReading {
        cgroup_anonymous_bytes: Some(3000),
        process_resident_bytes: None,
        allocator_internals: Some(novarocks_memory::observe::AllocatorInternalsReading {
            allocated_bytes: 100,
            active_bytes: 120,
            resident_bytes: 150,
        }),
    };
    let backend = WorkerMetricsRegistry::new()
        .expect("construct Backend registry")
        .with_process_memory(process_memory(
            "jemalloc",
            vec![("background_thread", 1), ("dirty_decay_ms", 10_000)],
            move || reading,
        ))
        .expect("register process memory");
    let rendered = render_metrics(&backend).expect("render Backend metrics");
    for line in [
        "novarocks_process_visible_memory_bytes{bound=\"cgroup\"} 17179869184",
        "novarocks_process_allocator_info{allocator=\"jemalloc\"} 1",
        "novarocks_process_allocator_setting{setting=\"background_thread\"} 1",
        "novarocks_process_allocator_setting{setting=\"dirty_decay_ms\"} 10000",
        "novarocks_process_physical_memory_bytes{source=\"cgroup_anonymous\"} 3000",
        "novarocks_process_allocator_memory_bytes{statistic=\"allocated\"} 100",
        "novarocks_process_allocator_memory_bytes{statistic=\"active\"} 120",
        "novarocks_process_allocator_memory_bytes{statistic=\"resident\"} 150",
        "novarocks_process_counted_live_bytes{band=\"small\"} 1024",
        "novarocks_process_counted_live_bytes{band=\"tagged\"} 3072",
    ] {
        assert!(rendered.contains(line), "missing {line}\n{rendered}");
    }
    assert!(
        !rendered.contains("source=\"process_resident\""),
        "an unread source must be absent, not zero\n{rendered}"
    );
    let json = render_metrics_json(&backend).expect("render Backend JSON");
    let rows: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    assert!(rows.as_array().is_some_and(|rows| rows.iter().any(|row| {
        row["tags"]["metric"] == "novarocks_process_allocator_memory_bytes"
            && row["tags"]["statistic"] == "resident"
            && row["value"].as_f64() == Some(150.0)
    })));
}

#[test]
fn a_system_allocator_exports_no_allocator_statistics_or_settings() {
    let backend = WorkerMetricsRegistry::new()
        .expect("construct Backend registry")
        .with_process_memory(process_memory("system", Vec::new(), || {
            PhysicalMemoryReading {
                process_resident_bytes: Some(5000),
                ..PhysicalMemoryReading::default()
            }
        }))
        .expect("register process memory");
    let rendered = render_metrics(&backend).expect("render Backend metrics");
    assert!(rendered.contains("novarocks_process_allocator_info{allocator=\"system\"} 1"));
    assert!(
        rendered
            .contains("novarocks_process_physical_memory_bytes{source=\"process_resident\"} 5000")
    );
    let json = render_metrics_json(&backend).unwrap();
    assert!(!json.contains("novarocks_process_allocator_memory_bytes"));
    assert!(!json.contains("novarocks_process_allocator_setting"));
    assert!(
        !rendered.contains("novarocks_process_allocator_memory_bytes{"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("novarocks_process_allocator_setting{"),
        "{rendered}"
    );
}

#[test]
fn a_reading_that_disappears_is_removed_not_left_stale() {
    let readable = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let observed = Arc::clone(&readable);
    let backend = WorkerMetricsRegistry::new()
        .expect("construct Backend registry")
        .with_process_memory(process_memory("system", Vec::new(), move || {
            PhysicalMemoryReading {
                process_resident_bytes: observed.load(AtomicOrdering::Relaxed).then_some(5000),
                ..PhysicalMemoryReading::default()
            }
        }))
        .expect("register process memory");
    let series = "novarocks_process_physical_memory_bytes{source=\"process_resident\"}";
    assert!(render_metrics(&backend).expect("render").contains(series));
    readable.store(false, AtomicOrdering::Relaxed);
    assert!(!render_metrics(&backend).expect("render").contains(series));
}

#[test]
fn async_and_blocking_queue_samples_are_rendered() {
    rpc_async_first_poll_lag("ordinary", std::time::Duration::from_millis(2));
    rpc_blocking_queue_wait("apply_task_operations", std::time::Duration::from_millis(3));
    let backend = WorkerMetricsRegistry::new().expect("construct Backend registry");
    let rendered = render_metrics(&backend).expect("render Backend metrics");
    assert!(
        rendered.contains("novarocks_rpc_async_first_poll_lag_seconds_count{class=\"ordinary\"}")
    );
    assert!(rendered.contains(
        "novarocks_rpc_blocking_queue_wait_seconds_count{method=\"apply_task_operations\"}"
    ));
}

#[test]
fn driver_turn_and_step_metric_families_render() {
    use novarocks_execution::runtime::dispatch_metrics::{
        DRIVER_READY_ENQUEUES_TOTAL, DRIVER_STEP_DURATION_SECONDS, DRIVER_TURN_DURATION_SECONDS,
        DRIVER_TURN_STEPS,
    };

    let backend = WorkerMetricsRegistry::new().expect("construct worker registry");
    let prometheus = render_metrics(&backend).expect("render Prometheus metrics");
    let json = render_metrics_json(&backend).expect("render JSON metrics");
    for metric in [
        DRIVER_TURN_DURATION_SECONDS,
        DRIVER_TURN_STEPS,
        DRIVER_STEP_DURATION_SECONDS,
    ] {
        assert!(prometheus.contains(&format!("# TYPE {metric} histogram")));
        assert!(json.contains(metric));
    }
    for end in [
        "slice",
        "wait",
        "pending_finish",
        "finished",
        "failure_or_cancel",
    ] {
        assert!(prometheus.contains(&format!(
            r#"{DRIVER_TURN_DURATION_SECONDS}_count{{end="{end}"}}"#
        )));
    }
    assert!(!prometheus.contains(r#"end="funding""#));
    assert!(prometheus.contains(&format!(
        r#"{DRIVER_STEP_DURATION_SECONDS}_count{{kind="operator"}}"#
    )));
    assert!(!prometheus.contains(r#"kind="inline_settlement""#));
    assert!(!prometheus.contains(r#"kind="settlement_page""#));
    assert!(prometheus.contains(&format!("# TYPE {DRIVER_READY_ENQUEUES_TOTAL} counter")));
    assert!(json.contains(DRIVER_READY_ENQUEUES_TOTAL));
    for cause in ["first_dispatch", "notify", "deadline_recheck", "yield"] {
        assert!(prometheus.contains(&format!(
            r#"{DRIVER_READY_ENQUEUES_TOTAL}{{cause="{cause}"}}"#
        )));
    }
}

#[test]
fn worker_metrics_omit_retired_memory_settlement_families() {
    let backend = attribution_backend(attribution_fixture);
    let metrics = render_metrics(&backend).unwrap();
    assert!(!metrics.contains("novarocks_memory_settlement_"));
    assert!(!metrics.contains("novarocks_memory_batch_"));
    assert!(metrics.contains("novarocks_memory_bound_threads 2"));
}

#[test]
fn prepared_set_peak_is_monotonic_under_concurrent_publication() {
    let peak = Arc::new(AtomicU64::new(0));
    let gauge = Arc::new(
        IntGauge::with_opts(Opts::new(
            "connector_write_root_peak_concurrency_fixture",
            "Concurrent peak publication fixture.",
        ))
        .expect("construct peak fixture"),
    );
    publish_monotonic_peak(&peak, &gauge, 73);

    let values = [72_u64, 1, 37, 1_024, 511, 73, 999, 8];
    let start = Arc::new(Barrier::new(values.len() + 1));
    let threads = values
        .into_iter()
        .map(|value| {
            let peak = Arc::clone(&peak);
            let gauge = Arc::clone(&gauge);
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                publish_monotonic_peak(&peak, &gauge, value);
            })
        })
        .collect::<Vec<_>>();
    start.wait();
    for thread in threads {
        thread.join().expect("peak publisher");
    }

    assert_eq!(peak.load(Ordering::Acquire), 1_024);
    assert_eq!(gauge.get(), 1_024);
    publish_monotonic_peak(&peak, &gauge, 2);
    assert_eq!(
        gauge.get(),
        1_024,
        "a late lower value must not erase the peak"
    );
}

#[test]
fn pressure_scrapes_keep_decision_inputs_independent_of_live_readings() {
    use novarocks_memory::{
        observe::{
            AllocatorInternalsReading, AllocatorSample, AllocatorUnavailable, JemallocStats,
        },
        pressure::decide,
    };
    use std::time::{Duration, Instant, UNIX_EPOCH};

    let layout = WorkerMemoryLayout::with_cache_budget(1000, Some(100), Some(100), 100).unwrap();
    let pool = Arc::new(novarocks_memory::LocalMemoryManager::from_worker_layout(layout).unwrap());
    let owner = WorkerPressureObservation::new(layout, Some(pool.create_service_observation()));
    let mut observation = process_memory("jemalloc", vec![], || PhysicalMemoryReading {
        process_resident_bytes: Some(3200),
        allocator_internals: Some(AllocatorInternalsReading {
            allocated_bytes: 1,
            active_bytes: 2,
            resident_bytes: 3,
        }),
        ..Default::default()
    });
    observation.memory_pool = Some(pool.clone());
    observation.pressure = Some(owner.clone());
    observation.file_cache = Arc::new(|| FileCacheSnapshot::Enabled {
        budget_bytes: 100,
        indexed_bytes: 60,
        tagged_bytes: 40,
    });
    let registry = WorkerMetricsRegistry::new()
        .unwrap()
        .with_process_memory(observation)
        .unwrap();
    let first = render_metrics(&registry).unwrap();
    assert!(!first.contains("novarocks_process_allocator_memory_bytes"));
    assert!(!first.contains("novarocks_memory_pressure_sample_bytes"));
    assert!(
        first.contains(
            "novarocks_process_physical_memory_bytes{source=\"process_resident\"} 3200\n"
        )
    );
    assert!(first.contains("novarocks_memory_layout_bytes{component=\"pool\"} 800\n"));

    let process = novarocks_cluster_types::testkit::worker_process_id();
    let initial = PressureSample {
        allocator: AllocatorSample {
            sampled_at: UNIX_EPOCH + Duration::from_millis(1234),
            stats: Ok(JemallocStats {
                epoch: 9,
                allocated_bytes: Ok(120),
                active_bytes: Ok(350),
                resident_bytes: Ok(900),
            }),
        },
        accounted_bytes: Some(200),
        residual_bytes: Some(20),
        outstanding_growth_bytes: Some(10),
        cache_tagged_bytes: Some(-5),
    };
    let mut after = PressureSample {
        allocator: AllocatorSample {
            sampled_at: UNIX_EPOCH + Duration::from_millis(1256),
            stats: Ok(JemallocStats {
                epoch: 10,
                allocated_bytes: Err("allocated".into()),
                active_bytes: Ok(300),
                resident_bytes: Ok(1000),
            }),
        },
        accounted_bytes: Some(-2),
        cache_tagged_bytes: Some(140),
        ..initial.clone()
    };
    let cycle = |purge| {
        decide(
            layout,
            800,
            800,
            None,
            Instant::now(),
            initial.clone(),
            purge,
        )
    };
    let decision = cycle(PurgeOutcome::Succeeded(after.clone()));
    assert_eq!(decision.target_bytes, Some(700));
    owner.publish(decision.clone(), process, None);
    let snapshot = owner.snapshot().unwrap();
    assert_eq!(snapshot.process, process);
    assert_eq!(snapshot.decision, decision);
    pool.pool().unwrap().publish_capacity_bytes(400);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let metrics = render_metrics(&registry).unwrap();
                for line in [
                    "novarocks_memory_pool_capacity_bytes 400",
                    "novarocks_memory_pool_accounted_bytes 0",
                    "novarocks_file_cache_tagged_bytes 40",
                    "novarocks_memory_pressure_sample_timestamp_milliseconds{stage=\"initial\"} 1234",
                    "novarocks_memory_pressure_sample_timestamp_milliseconds{stage=\"after_purge\"} 1256",
                    "novarocks_memory_pressure_decision_bytes{component=\"cache_deduction\"} 100",
                    "novarocks_memory_pressure_decision_bytes{component=\"target\"} 700",
                    "novarocks_memory_pressure_decision_bytes{component=\"effective_capacity\"} 700",
                    "novarocks_process_allocator_memory_bytes{statistic=\"active\"} 300",
                    "novarocks_process_allocator_memory_bytes{statistic=\"resident\"} 1000",
                ] {
                    assert!(metrics.lines().any(|row| row == line), "missing {line}");
                }
                for (stage, source, value) in [
                    ("initial", "cache_tagged", -5),
                    ("initial", "resident", 900),
                    ("after_purge", "accounted", -2),
                    ("after_purge", "residual", 20),
                    ("after_purge", "outstanding_growth", 10),
                    ("after_purge", "cache_tagged", 140),
                ] {
                    assert!(metrics.lines().any(|line| line.starts_with("novarocks_memory_pressure_sample_bytes{")
                        && line.contains(&format!("source=\"{source}\""))
                        && line.contains(&format!("stage=\"{stage}\""))
                        && line.ends_with(&format!(" {value}"))));
                }
                assert!(!metrics.contains("novarocks_process_allocator_memory_bytes{statistic=\"allocated\"}"));
            });
        }
    });
    assert!(Arc::ptr_eq(&snapshot, &owner.snapshot().unwrap()));

    after.allocator.stats = Err(AllocatorUnavailable::JemallocRefreshFailed("epoch".into()));
    owner.publish(cycle(PurgeOutcome::Succeeded(after)), process, None);
    let failed = render_metrics(&registry).unwrap();
    assert!(!failed.contains("novarocks_process_allocator_memory_bytes"));
    assert!(!failed.contains("novarocks_memory_pressure_decision_bytes{component=\"target\"}"));
    assert!(failed.contains(
        "novarocks_memory_pressure_sample_timestamp_milliseconds{stage=\"after_purge\"} 1256"
    ));
    assert!(failed.lines().any(|line| {
        line.starts_with("novarocks_memory_pressure_sample_available{")
            && line.contains("source=\"epoch\"")
            && line.contains("stage=\"after_purge\"")
            && line.ends_with(" 0")
    }));

    owner.publish(
        cycle(PurgeOutcome::Failed(PurgeError::Mallctl(11))),
        process,
        None,
    );
    let failed = render_metrics(&registry).unwrap();
    assert!(failed.contains("novarocks_memory_pressure_purge{outcome=\"mallctl_failed\"} 1"));
    assert!(!failed.contains("stage=\"after_purge\""));
    assert!(
        failed.contains("novarocks_process_allocator_memory_bytes{statistic=\"allocated\"} 120")
    );
    assert_eq!(owner.snapshot().unwrap().submissions, 0);
}

#[test]
fn memory_wait_metrics_project_absolute_scheduler_counts_and_elapsed_time() {
    use novarocks_execution::runtime::node_memory::MemoryParkingStats;

    let registry = Registry::new();
    let metrics = MemoryWaitMetrics::new(&registry).unwrap();
    let stats = MemoryParkingStats {
        count: 22,
        active: 1,
        elapsed_nanos: 1_250_000_000,
        capacity: 1,
        guarantee: 2,
        control: 3,
        deadline: 4,
        other: 5,
        abandoned: 6,
    };
    metrics.publish(stats);
    metrics.publish(stats);
    assert_eq!(metrics.count.with_label_values(&[]).get(), 22);
    assert_eq!(metrics.active.with_label_values(&[]).get(), 1);
    assert_eq!(metrics.elapsed.with_label_values(&[]).get(), 1.25);
    for (index, reason) in [
        "capacity",
        "guarantee",
        "control",
        "deadline",
        "other",
        "abandoned",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(
            metrics.ended.with_label_values(&[reason]).get(),
            index as u64 + 1
        );
    }
}
