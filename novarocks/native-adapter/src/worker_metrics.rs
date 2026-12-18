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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
mod runtime_control;

use crate::management_http::RoleMetricsRenderer;
use crate::node_metrics::register_gauge as gauge;
use crate::node_metrics::{ProcessMemoryMetrics, RpcTransportMetrics, register_node_info};
use crate::worker_task_execution::RpcQueryExecutionResourceSnapshot;
use novarocks_cluster_types::{ClusterRole, WorkerProcessId};
use novarocks_memory::attribution::readout::{
    AttributionSnapshot, CLASS_LABELS, PRODUCTION_LABELS,
};
use novarocks_memory::lane::REGION_LABELS;
use novarocks_memory::observe::PhysicalMemoryReading;
use novarocks_memory::{
    pressure::{PressureDecision, PressureSample, PurgeError, PurgeOutcome},
    protection::WorkerMemoryLayout,
};
use once_cell::sync::Lazy;
use prometheus::{
    HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    core::{Atomic, GenericCounterVec},
};

/// Explicitly-owned Backend metric registry.  It is intentionally separate
/// from Prometheus' process-global registry so an all-in-one process cannot
/// leak a foreign role's metric families through the BE management endpoint.
pub struct WorkerMetricsRegistry {
    registry: Registry,
    rpc_query_resources:
        Option<std::sync::Arc<dyn Fn() -> RpcQueryExecutionResourceSnapshot + Send + Sync>>,
    worker_node: Option<novarocks_worker::WorkerTaskControl>,
    worker_node_gauges: IntGaugeVec,
    worker_node_snapshot_available: IntGauge,
    preparation_gauges: IntGaugeVec,
    preparation_snapshot_available: IntGauge,
    root_ownership_gauges: IntGaugeVec,
    root_ownership_snapshot_available: IntGauge,
    control_plane_gauges: IntGaugeVec,
    control_plane_snapshot_available: IntGauge,
    runtime_control: runtime_control::RuntimeControlMetrics,
    execution_quiescence_gauges: IntGaugeVec,
    execution_quiescence_snapshot_available: IntGauge,
    admission_gauges: IntGaugeVec,
    admission_snapshot_available: IntGauge,
    protocol_retention_gauges: IntGaugeVec,
    protocol_retention_available: IntGaugeVec,
    inbound_retention: Option<Arc<novarocks_worker::TaskInboundCapabilities>>,
    process_memory: Option<(ProcessMemoryObservation, ProcessMemoryGauges)>,
    transport_memory: Option<(novarocks_memory::LaneShards, IntGauge, IntGauge)>,
    memory_wait: MemoryWaitMetrics,
    exchange_flow: ExchangeFlowMetrics,
    exchange_runtime:
        Option<Arc<novarocks_execution::runtime::execution_runtime::ExecutionRuntime>>,
    scrape_lock: std::sync::Mutex<()>,
}

struct ExchangeFlowMetrics {
    available: IntGauge,
    operations: IntGaugeVec,
    limits: IntGaugeVec,
    receive_window: IntGaugeVec,
    send_buffer: IntGaugeVec,
    credit_events: IntCounterVec,
    send_events: IntCounterVec,
    sent_wire_bytes: IntCounterVec,
    receive_events: IntCounterVec,
    received_wire_bytes: IntCounter,
    activity: IntGaugeVec,
    replays: IntCounter,
}

impl ExchangeFlowMetrics {
    fn new(registry: &Registry) -> Result<Self, String> {
        let available = IntGauge::with_opts(Opts::new(
            "novarocks_exchange_flow_snapshot_available",
            "Whether original receiver ledgers and sender activity were sampled without waiting. Busy is unavailable, never zero usage.",
        )).map_err(|error| format!("construct exchange observation availability: {error}"))?;
        let operations = IntGaugeVec::new(Opts::new(
            "novarocks_exchange_flow_operations",
            "Live receivers, pending credit demands, custody preparation and active consumer decoders from their original owners.",
        ), &["state"]).map_err(|error| format!("construct exchange flow operations: {error}"))?;
        let limits = IntGaugeVec::new(Opts::new(
            "novarocks_exchange_flow_limits",
            "Frozen exchange flow configuration; independent of payload and process memory capacity.",
        ), &["limit"]).map_err(|error| format!("construct exchange configuration observations: {error}"))?;
        let receive_window = IntGaugeVec::new(Opts::new(
            "novarocks_exchange_receive_window_bytes",
            "Outstanding wire payload bytes across receive instances with the largest occupied window and configured per-instance limit.",
        ), &["state"]).map_err(|error| format!("construct exchange receive window observations: {error}"))?;
        let send_buffer = IntGaugeVec::new(Opts::new(
            "novarocks_exchange_send_buffer_bytes",
            "Retained payload bytes across outputs and the configured per-output send buffer threshold.",
        ), &["state"]).map_err(|error| format!("construct exchange send buffer observations: {error}"))?;
        let credit_events = IntCounterVec::new(
            Opts::new(
                "novarocks_exchange_credit_events_total",
                "Original receive window floor grants, reservations and Work refusals.",
            ),
            &["event"],
        )
        .map_err(|error| format!("construct exchange credit event observations: {error}"))?;
        let send_events = IntCounterVec::new(
            Opts::new(
                "novarocks_exchange_send_events_total",
                "Exchange data calls, Units and control operations counted at send start.",
            ),
            &["event"],
        )
        .map_err(|error| format!("construct exchange send event observations: {error}"))?;
        let sent_wire_bytes = IntCounterVec::new(
            Opts::new(
                "novarocks_exchange_send_wire_bytes_total",
                "Wire payload bytes counted at send start, including replay.",
            ),
            &["kind"],
        )
        .map_err(|error| format!("construct exchange send byte observations: {error}"))?;
        let receive_events = IntCounterVec::new(
            Opts::new(
                "novarocks_exchange_receive_events_total",
                "Data messages and Units observed at the original receive instance.",
            ),
            &["event"],
        )
        .map_err(|error| format!("construct exchange receive event observations: {error}"))?;
        let received_wire_bytes = IntCounter::new(
            "novarocks_exchange_received_wire_bytes_total",
            "Wire payload bytes observed at the original receive instance, including replay.",
        )
        .map_err(|error| format!("construct exchange received bytes observations: {error}"))?;
        let activity = IntGaugeVec::new(Opts::new(
            "novarocks_exchange_send_activity",
            "Original sender scheduler calls and bytes remain charged until actual call guard exit; waiting streams hold no shared permit.",
        ), &["resource"]).map_err(|error| format!("construct exchange sender observations: {error}"))?;
        let replays = IntCounter::with_opts(Opts::new(
            "novarocks_exchange_unit_replays_total",
            "Idempotent Unit/End admissions observed by the original receiver receipt owner, including replay during retained custody preparation and consumption.",
        )).map_err(|error| format!("construct exchange replay observation: {error}"))?;
        for collector in [
            Box::new(available.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(operations.clone()),
            Box::new(limits.clone()),
            Box::new(receive_window.clone()),
            Box::new(send_buffer.clone()),
            Box::new(credit_events.clone()),
            Box::new(send_events.clone()),
            Box::new(sent_wire_bytes.clone()),
            Box::new(receive_events.clone()),
            Box::new(received_wire_bytes.clone()),
            Box::new(activity.clone()),
            Box::new(replays.clone()),
        ] {
            registry
                .register(collector)
                .map_err(|error| format!("register exchange flow observation: {error}"))?;
        }
        Ok(Self {
            available,
            operations,
            limits,
            receive_window,
            send_buffer,
            credit_events,
            send_events,
            sent_wire_bytes,
            receive_events,
            received_wire_bytes,
            activity,
            replays,
        })
    }

    fn sample(
        &self,
        runtime: Option<&novarocks_execution::runtime::execution_runtime::ExecutionRuntime>,
    ) -> Result<(), String> {
        let Some(runtime) = runtime else {
            self.available.set(0);
            return Ok(());
        };
        let receivers = runtime.exchange_registry().try_flow_snapshot();
        let sender = runtime.exchange_unit_scheduler().try_snapshot();
        let (Some(receivers), Some(sender)) = (receivers, sender) else {
            self.available.set(0);
            return Ok(());
        };
        for (state, value) in [
            ("live_instances", receivers.live_instances),
            ("closed_instances", receivers.closed_instances),
            ("preparing", receivers.preparing),
            ("decoding", receivers.decoding),
            ("pending_demands", receivers.pending_demands),
        ] {
            self.operations
                .with_label_values(&[state])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        }
        self.limits
            .with_label_values(&["transport_timeout_ms"])
            .set(
                i64::try_from(
                    runtime
                        .exchange_flow_limits()
                        .transport_timeout()
                        .as_millis(),
                )
                .unwrap_or(i64::MAX),
            );
        for (state, value) in [
            ("granted_not_received", receivers.granted_not_received_bytes),
            ("received_not_claimed", receivers.received_not_claimed_bytes),
            (
                "max_instance_used",
                receivers.max_instance_window_used_bytes,
            ),
            ("limit_per_instance", receivers.window_bytes_per_receiver),
        ] {
            self.receive_window
                .with_label_values(&[state])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        }
        for (state, value) in [
            ("retained", runtime.exchange_send_buffer_retained_bytes()),
            (
                "threshold_per_output",
                runtime.config().exchange_send_buffer_bytes,
            ),
        ] {
            self.send_buffer
                .with_label_values(&[state])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        }
        for (event, value) in [
            ("floor", receivers.floor_grants),
            ("reserved_head", receivers.reserved_heads),
            ("credit_publications", receivers.credit_publications),
        ] {
            update_exchange_counter(
                &self.credit_events.with_label_values(&[event]),
                event,
                value,
            )?;
        }
        for (resource, value) in [
            ("calls", sender.calls),
            ("bytes", sender.bytes),
            ("waiting_streams", sender.waiting_streams),
        ] {
            self.activity
                .with_label_values(&[resource])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        }
        for (event, value) in [
            ("data_rpcs", sender.counters.data_rpcs),
            ("data_units", sender.counters.data_units),
            ("replay_units", sender.counters.replay_units),
            ("piggybacked_backlogs", sender.counters.piggybacked_backlogs),
            ("piggybacked_ends", sender.counters.piggybacked_ends),
            ("standalone_backlogs", sender.counters.standalone_backlogs),
            ("standalone_ends", sender.counters.standalone_ends),
        ] {
            update_exchange_counter(&self.send_events.with_label_values(&[event]), event, value)?;
        }
        for (kind, value) in [
            ("all", sender.counters.data_wire_bytes),
            ("replay", sender.counters.replay_wire_bytes),
        ] {
            update_exchange_counter(
                &self.sent_wire_bytes.with_label_values(&[kind]),
                kind,
                value,
            )?;
        }
        for (event, value) in [
            ("data_rpcs", receivers.data_calls),
            ("data_units", receivers.data_units),
        ] {
            update_exchange_counter(
                &self.receive_events.with_label_values(&[event]),
                event,
                value,
            )?;
        }
        update_exchange_counter(
            &self.received_wire_bytes,
            "received_wire_bytes",
            receivers.data_wire_bytes,
        )?;
        update_exchange_counter(&self.replays, "received_replay", receivers.replayed_items)?;
        self.available.set(1);
        Ok(())
    }
}

fn update_exchange_counter(counter: &IntCounter, event: &str, value: u64) -> Result<(), String> {
    let delta = value.checked_sub(counter.get()).ok_or_else(|| {
        format!("exchange observation {event} moved backwards within one runtime")
    })?;
    counter.inc_by(delta);
    Ok(())
}

/// Passive readings from one Worker file cache. Index weight and live service
/// allocations may be sampled at adjacent instants and must not be added.
#[derive(Clone, Copy, Debug)]
pub enum FileCacheSnapshot {
    Disabled,
    Enabled {
        budget_bytes: u64,
        indexed_bytes: u64,
        tagged_bytes: i128,
    },
}

fn counter<P: Atomic + 'static>(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<GenericCounterVec<P>, String> {
    let value = GenericCounterVec::<P>::new(Opts::new(name, help), labels)
        .map_err(|e| format!("construct {name}: {e}"))?;
    registry
        .register(Box::new(value.clone()))
        .map_err(|e| format!("register {name}: {e}"))?;
    Ok(value)
}

fn absolute<P: Atomic>(counter: &GenericCounterVec<P>, labels: &[&str], value: P::T) {
    // These collectors are private to this registry. Its scrape lock
    // covers reset, absolute publication and collection as one operation.
    let metric = counter.with_label_values(labels);
    metric.reset();
    metric.inc_by(value);
}

/// The original Worker cycle, retained independently of live pool and OS scrapes.
#[derive(Debug)]
pub struct WorkerPressureSnapshot {
    pub decision: PressureDecision,
    pub process: WorkerProcessId,
    pub protection: Option<novarocks_worker::ProcessMemoryProtection>,
    pub submissions: u64,
}

#[derive(Clone)]
pub struct WorkerPressureObservation {
    pub layout: WorkerMemoryLayout,
    pub cache: Option<novarocks_memory::LaneShards>,
    latest: Arc<Mutex<Option<Arc<WorkerPressureSnapshot>>>>,
}

impl WorkerPressureObservation {
    pub fn new(layout: WorkerMemoryLayout, cache: Option<novarocks_memory::LaneShards>) -> Self {
        Self {
            layout,
            cache,
            latest: Arc::default(),
        }
    }

    pub fn publish(
        &self,
        decision: PressureDecision,
        process: WorkerProcessId,
        protection: Option<novarocks_worker::ProcessMemoryProtection>,
    ) {
        let mut latest = self.latest.lock().expect("worker pressure observation");
        let previous = latest.as_ref().map_or(0, |cycle| cycle.submissions);
        // Delivery can lose a first-cause race after the actual submission.
        let submitted = protection
            .as_ref()
            .is_some_and(|result| result.submission.is_some());
        *latest = Some(Arc::new(WorkerPressureSnapshot {
            decision,
            process,
            protection,
            submissions: previous.saturating_add(u64::from(submitted)),
        }));
    }

    pub fn snapshot(&self) -> Option<Arc<WorkerPressureSnapshot>> {
        self.latest
            .lock()
            .expect("worker pressure observation")
            .clone()
    }
}

struct MemoryWaitMetrics {
    count: IntCounterVec,
    active: IntGaugeVec,
    elapsed: prometheus::CounterVec,
    ended: IntCounterVec,
}

impl MemoryWaitMetrics {
    fn new(registry: &Registry) -> Result<Self, String> {
        Ok(Self {
            count: counter(
                registry,
                "novarocks_memory_waits_total",
                "Driver waits for Worker pool memory.",
                &[],
            )?,
            active: gauge(
                registry,
                "novarocks_memory_waits_active",
                "Drivers currently waiting for Worker pool memory.",
                &[],
            )?,
            elapsed: counter(
                registry,
                "novarocks_memory_wait_seconds_total",
                "Elapsed time in completed Driver memory waits.",
                &[],
            )?,
            ended: counter(
                registry,
                "novarocks_memory_wait_ends_total",
                "Driver memory waits ended by reason.",
                &["reason"],
            )?,
        })
    }

    fn publish(&self, stats: novarocks_execution::runtime::node_memory::MemoryParkingStats) {
        absolute(&self.count, &[], stats.count);
        self.active
            .with_label_values(&[])
            .set(gauge_value(stats.active));
        absolute(
            &self.elapsed,
            &[],
            stats.elapsed_nanos as f64 / 1_000_000_000.0,
        );
        for (reason, value) in [
            ("capacity", stats.capacity),
            ("guarantee", stats.guarantee),
            ("control", stats.control),
            ("deadline", stats.deadline),
            ("other", stats.other),
            ("abandoned", stats.abandoned),
        ] {
            absolute(&self.ended, &[reason], value);
        }
    }
}

/// The stage labels refer to recorded inputs. A later scrape of live query
/// or file cache balances cannot reconstruct the pressure decision.
struct PressureMetrics {
    sample: IntGaugeVec,
    available: IntGaugeVec,
    sampled_at: IntGaugeVec,
    epoch: IntGaugeVec,
    decision: IntGaugeVec,
    purge: IntGaugeVec,
    submissions: IntCounterVec,
}

impl PressureMetrics {
    fn new(registry: &Registry, layout: WorkerMemoryLayout) -> Result<Self, String> {
        let bounds = gauge(
            registry,
            "novarocks_memory_layout_bytes",
            "Frozen Worker layout before pressure corrections.",
            &["component"],
        )?;
        for (label, bytes) in [
            ("process", layout.process_bound_bytes()),
            ("headroom", layout.headroom_bytes()),
            ("cache", layout.cache_budget_bytes()),
            ("pool", layout.pool_capacity_bytes()),
        ] {
            bounds.with_label_values(&[label]).set(gauge_value(bytes));
        }
        Ok(Self {
            sample: gauge(
                registry,
                "novarocks_memory_pressure_sample_bytes",
                "Last Worker pressure inputs by sampling stage. Signed values are retained.",
                &["stage", "source"],
            )?,
            available: gauge(
                registry,
                "novarocks_memory_pressure_sample_available",
                "Whether a particular input was available in this sampling stage.",
                &["stage", "source"],
            )?,
            sampled_at: gauge(
                registry,
                "novarocks_memory_pressure_sample_timestamp_milliseconds",
                "Original allocator sampling time in Unix milliseconds.",
                &["stage"],
            )?,
            epoch: gauge(
                registry,
                "novarocks_memory_pressure_allocator_epoch",
                "Allocator epoch obtained at the sampling stage.",
                &["stage"],
            )?,
            decision: gauge(
                registry,
                "novarocks_memory_pressure_decision_bytes",
                "Pool correction and targets from the last Worker pressure decision.",
                &["component"],
            )?,
            purge: gauge(
                registry,
                "novarocks_memory_pressure_purge",
                "Outcome of the last Worker pressure cycle's purge decision.",
                &["outcome"],
            )?,
            submissions: counter(
                registry,
                "novarocks_memory_process_protection_submissions_total",
                "Local process memory protection submissions, including those losing the first-cause race.",
                &[],
            )?,
        })
    }

    fn publish(&self, snapshot: Option<&WorkerPressureSnapshot>) {
        absolute(
            &self.submissions,
            &[],
            snapshot.map_or(0, |s| s.submissions),
        );
        let Some(snapshot) = snapshot else { return };
        // All of these series describe just this cycle. A previous after-purge
        // sample or a now unavailable statistic must disappear on this scrape.
        for metric in [
            &self.sample,
            &self.available,
            &self.sampled_at,
            &self.epoch,
            &self.decision,
            &self.purge,
        ] {
            metric.reset();
        }
        let decision = &snapshot.decision;
        self.publish_stage("initial", &decision.before);
        let purge = match &decision.purge {
            PurgeOutcome::NotRequested => "not_requested",
            PurgeOutcome::Failed(PurgeError::SystemAllocator) => "system_allocator",
            PurgeOutcome::Failed(PurgeError::Mallctl(_)) => "mallctl_failed",
            PurgeOutcome::Succeeded(after) => {
                self.publish_stage("after_purge", after);
                "succeeded"
            }
        };
        self.purge.with_label_values(&[purge]).set(1);
        for (label, bytes) in [
            ("cache_deduction", decision.cache_deduction_bytes),
            ("previous_target", Some(decision.previous_target_bytes)),
            ("target", decision.target_bytes),
            (
                "effective_capacity",
                Some(decision.effective_capacity_bytes),
            ),
        ] {
            if let Some(bytes) = bytes {
                self.decision
                    .with_label_values(&[label])
                    .set(gauge_value(bytes));
            }
        }
    }

    fn publish_stage(&self, stage: &str, sample: &PressureSample) {
        let allocator = &sample.allocator;
        if let Ok(elapsed) = allocator.sampled_at.duration_since(std::time::UNIX_EPOCH) {
            self.sampled_at
                .with_label_values(&[stage])
                .set(i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX));
        }
        self.available
            .with_label_values(&[stage, "epoch"])
            .set(i64::from(allocator.stats.is_ok()));
        if let Ok(stats) = &allocator.stats {
            self.epoch
                .with_label_values(&[stage])
                .set(gauge_value(stats.epoch));
        }
        for (source, value) in [
            ("allocated", allocator.allocated_bytes().map(i128::from)),
            ("active", allocator.active_bytes().map(i128::from)),
            ("resident", allocator.resident_bytes().map(i128::from)),
            ("accounted", sample.accounted_bytes.map(i128::from)),
            ("residual", sample.residual_bytes.map(i128::from)),
            (
                "outstanding_growth",
                sample.outstanding_growth_bytes.map(i128::from),
            ),
            ("cache_tagged", sample.cache_tagged_bytes),
        ] {
            self.available
                .with_label_values(&[stage, source])
                .set(i64::from(value.is_some()));
            if let Some(value) = value {
                self.sample
                    .with_label_values(&[stage, source])
                    .set(signed_gauge_value(value));
            }
        }
    }
}

/// What the Backend `/metrics` endpoint reports about this process's memory.
///
/// Supplied by the process that owns the allocator and the probes; this crate
/// registers and renders the readings without knowing whether they came from
/// a cgroup, the resident set or an allocator. Each source is its own family
/// because the sources overlap and must never be summed.
#[derive(Clone)]
pub struct ProcessMemoryObservation {
    /// Supervisor-published Worker decisions. Test fixtures without a supervisor may omit these.
    pub pressure: Option<WorkerPressureObservation>,
    pub memory_pool: Option<Arc<novarocks_memory::LocalMemoryManager>>,
    pub file_cache: Arc<dyn Fn() -> FileCacheSnapshot + Send + Sync>,
    /// The allocator that serves this process, as a stable label.
    pub allocator: &'static str,
    /// Allocator settings that took effect, by stable name; empty when the
    /// allocator publishes none.
    pub allocator_settings: Vec<(&'static str, i64)>,
    /// What bounds this process's memory — its bytes, and `"cgroup"` or
    /// `"physical"` for what binds — or `None` when neither is known.
    pub visible_memory: Option<(u64, &'static str)>,
    /// Sampled on every scrape.
    pub sample:
        std::sync::Arc<dyn Fn() -> (AttributionSnapshot, PhysicalMemoryReading) + Send + Sync>,
}

/// The gauges refreshed from [`ProcessMemoryObservation::sample`]. Owned by
/// one registry, so two registries in one process never share readings.
struct ProcessMemoryGauges {
    common: ProcessMemoryMetrics,
    pressure: Option<PressureMetrics>,
    counted_live: IntGaugeVec,
    attribution: AttributionGauges,
}

/// Absolute samples are published under the registry's scrape lock. No label
/// contains an account, query, record index, generation or owner identity.
struct AttributionGauges {
    operations: IntCounterVec,
    requested: IntCounterVec,
    attributed: IntGaugeVec,
    records: IntGaugeVec,
    faults: IntCounterVec,
    unattributed: IntGaugeVec,
    blind_spot: IntGaugeVec,
    reconciliation: IntGaugeVec,
    capacity: IntGaugeVec,
    region_capacity: IntGaugeVec,
    region_records: IntGaugeVec,
    region_residual: IntGaugeVec,
    high_water: IntGaugeVec,
    draining: IntGaugeVec,
    segment_requested: IntGaugeVec,
    pool_capacity: IntGaugeVec,
    pool_accounted: IntGaugeVec,
    pool_residual: IntGaugeVec,
    file_cache_enabled: IntGaugeVec,
    file_cache_budget: IntGaugeVec,
    file_cache_indexed: IntGaugeVec,
    file_cache_tagged: IntGaugeVec,
    file_cache_over_budget: IntGaugeVec,
    query_contexts: IntGaugeVec,
    query_accounted: IntGaugeVec,
    metadata: IntGaugeVec,
    bound_threads: IntGaugeVec,
    sampled_at: IntGaugeVec,
    sequence: IntGaugeVec,
}
impl AttributionGauges {
    fn new(registry: &Registry) -> Result<Self, String> {
        Ok(Self {
            operations: counter(
                registry,
                "novarocks_process_counted_operations_total",
                "Successful alloc, dealloc and realloc calls and failed requests by size band. Cross-band resize is one realloc and never a fabricated alloc/free pair.",
                &["band", "kind"],
            )?,
            requested: counter(
                registry,
                "novarocks_process_counted_requested_bytes_total",
                "Cumulative requested byte flows within each band, including whole-block cross-band migration; token bytes are included. Band flows are not the delta-only process total.",
                &["band", "flow"],
            )?,
            attributed: gauge(
                registry,
                "novarocks_memory_attributed_bytes",
                "Signed independent lane samples by fact band and responsibility class. Pinned batching can temporarily make samples negative; these are not physical measurements.",
                &["band", "class"],
            )?,
            records: gauge(
                registry,
                "novarocks_memory_lane_records",
                "Record counts from a bounded prefix sample by responsibility and production state; not an instantaneous coherent snapshot.",
                &["class", "production"],
            )?,
            faults: counter(
                registry,
                "novarocks_memory_attribution_faults_total",
                "Cumulative attribution diagnostics sampled from fixed shards; observation never rejects SQL.",
                &["kind"],
            )?,
            unattributed: gauge(
                registry,
                "novarocks_memory_unattributed_bytes",
                "Signed tagged bytes in immortal unattributed source records by registered thread role.",
                &["role"],
            )?,
            blind_spot: gauge(
                registry,
                "novarocks_memory_ledger_blind_spot_bytes",
                "Signed small-band live request bytes minus explicit R1 small facts; independent samples may transiently be negative.",
                &[],
            )?,
            reconciliation: gauge(
                registry,
                "novarocks_memory_attribution_reconcile_bytes",
                "Signed tagged-band live request bytes minus tagged lane facts including unattributed. Pending slot balances and in-flight events can explain a nonzero sample; this is not a settlement proof.",
                &[],
            )?,
            capacity: gauge(
                registry,
                "novarocks_memory_lane_record_capacity",
                "Maximum record-store positions, including immortal unattributed records.",
                &[],
            )?,
            region_capacity: gauge(
                registry,
                "novarocks_memory_lane_record_region_capacity",
                "Maximum dynamic record-store positions in each isolated region.",
                &["region"],
            )?,
            region_records: gauge(
                registry,
                "novarocks_memory_lane_record_region",
                "Independent record occupancy samples by region and retention state; not a coherent heap snapshot.",
                &["region", "state"],
            )?,
            region_residual: gauge(
                registry,
                "novarocks_memory_lane_record_region_residual_bytes",
                "Signed tagged and R1 small byte samples on retained residual records by isolated region; strong handles can retain records with zero bytes.",
                &["band", "region"],
            )?,
            high_water: gauge(
                registry,
                "novarocks_memory_lane_record_high_water",
                "Sampled total published positions across the immortal prefix and both dynamic regions.",
                &[],
            )?,
            draining: gauge(
                registry,
                "novarocks_memory_lane_records_draining",
                "Hook-external draining queue length sampled independently.",
                &[],
            )?,
            segment_requested: gauge(
                registry,
                "novarocks_memory_lane_record_segment_requested_bytes",
                "Requested backing of published record segments; excludes inline/control storage and is not resident memory.",
                &[],
            )?,
            pool_capacity: gauge(
                registry,
                "novarocks_memory_pool_capacity_bytes",
                "Current effective Worker query pool capacity after pressure corrections.",
                &[],
            )?,
            pool_accounted: gauge(
                registry,
                "novarocks_memory_pool_accounted_bytes",
                "Reported query and residual bytes in the Worker memory pool.",
                &[],
            )?,
            pool_residual: gauge(
                registry,
                "novarocks_memory_pool_residual_bytes",
                "Reported bytes still live after their memory scopes close.",
                &[],
            )?,
            file_cache_enabled: gauge(
                registry,
                "novarocks_file_cache_enabled",
                "Whether this Worker has a file range cache.",
                &[],
            )?,
            file_cache_budget: gauge(
                registry,
                "novarocks_file_cache_budget_bytes",
                "Frozen Worker file cache budget reserved outside the query memory pool.",
                &[],
            )?,
            file_cache_indexed: gauge(
                registry,
                "novarocks_file_cache_indexed_bytes",
                "Total weight of currently indexed file range keys and payloads.",
                &[],
            )?,
            file_cache_tagged: gauge(
                registry,
                "novarocks_file_cache_tagged_bytes",
                "Signed tagged bytes in the file cache service, including construction and retained aliases. Reporting order can make this temporarily negative.",
                &[],
            )?,
            file_cache_over_budget: gauge(
                registry,
                "novarocks_file_cache_over_budget_bytes",
                "Positive excess of sampled file cache tagged bytes over the reserved budget.",
                &[],
            )?,
            query_contexts: gauge(
                registry,
                "novarocks_memory_query_contexts",
                "Open QueryId memory contexts on this Worker.",
                &[],
            )?,
            query_accounted: gauge(
                registry,
                "novarocks_memory_query_accounted_bytes",
                "Pool bytes observed less residual bytes, from independently sampled balances.",
                &[],
            )?,
            metadata: gauge(
                registry,
                "novarocks_memory_observation_metadata_bytes",
                "Worker observation-control storage estimate, absent when unsupplied.",
                &[],
            )?,
            bound_threads: gauge(
                registry,
                "novarocks_memory_bound_threads",
                "Sampled pins of thread-local allocation attribution slots.",
                &[],
            )?,
            sampled_at: gauge(
                registry,
                "novarocks_memory_attribution_sample_unixtime_seconds",
                "Attribution sample time, absent when wall-clock time is unavailable; not a coherent snapshot timestamp.",
                &[],
            )?,
            sequence: gauge(
                registry,
                "novarocks_memory_attribution_sequence_sum",
                "Wrapping sum of independently sampled lane publication sequences; not a settlement or freshness proof.",
                &[],
            )?,
        })
    }
    fn publish(
        &self,
        sample: AttributionSnapshot,
        pool: Option<novarocks_memory::PoolMemorySnapshot>,
        file_cache: FileCacheSnapshot,
    ) {
        fn scalar(gauge: &IntGaugeVec, value: i128) {
            gauge.with_label_values(&[]).set(signed_gauge_value(value));
        }
        fn optional(gauge: &IntGaugeVec, value: Option<u64>) {
            if let Some(value) = value {
                gauge.with_label_values(&[]).set(gauge_value(value));
            } else {
                let _ = gauge.remove_label_values(&[]);
            }
        }
        for (band, count, frees) in [
            (
                "small",
                sample.process.small,
                sample.process.small_deallocations,
            ),
            (
                "tagged",
                sample.process.tagged,
                sample.process.tagged_deallocations,
            ),
        ] {
            for (kind, value) in [
                ("alloc", count.allocations),
                ("dealloc", frees),
                ("realloc", count.reallocations),
                ("failure", count.failures),
            ] {
                absolute(&self.operations, &[band, kind], value);
            }
            for (flow, value) in [
                ("allocated", count.allocated_total_bytes),
                ("deallocated", count.deallocated_total_bytes),
            ] {
                absolute(&self.requested, &[band, flow], value);
            }
        }
        for (index, facts) in sample.classified.iter().enumerate() {
            for (band, bytes) in [
                ("tagged", facts.tagged_bytes),
                ("r1_small", facts.r1_small_bytes),
            ] {
                self.attributed
                    .with_label_values(&[band, CLASS_LABELS[index]])
                    .set(signed_gauge_value(bytes));
            }
        }
        for (class, counts) in sample.records.iter().enumerate() {
            for (production, count) in counts.iter().enumerate() {
                self.records
                    .with_label_values(&[CLASS_LABELS[class], PRODUCTION_LABELS[production]])
                    .set(gauge_value(*count));
            }
        }
        let faults = sample.faults;
        for (kind, count) in [
            ("binding_failure", faults.binding_failures),
            ("record_exhaustion", faults.record_exhaustions),
            ("orphan", faults.orphan_events),
            ("residual_growth", faults.residual_growth_events),
            ("scope_refusal", faults.scope_refusals),
            ("reclaim_nonzero", faults.reclaim_nonzero_events),
            ("generation_exhaustion", faults.generation_exhaustions),
        ] {
            absolute(&self.faults, &[kind], count);
        }
        // This registry's scrape lock also covers collection. Rebuild the
        // bounded role labels so a later sample cannot retain expired roles.
        self.unattributed.reset();
        for (role, bytes) in sample.thread_roles.iter().zip(sample.unattributed_by_role) {
            if let Some(role) = role {
                self.unattributed
                    .with_label_values(&[role])
                    .set(signed_gauge_value(bytes));
            }
        }
        for (region, facts) in REGION_LABELS.iter().zip(sample.regions) {
            self.region_capacity
                .with_label_values(&[region])
                .set(i64::from(facts.capacity));
            for (state, count) in [
                ("active", facts.active),
                ("residual_retained", facts.residual_retained),
                ("pending_reclaim", facts.pending_reclaim),
            ] {
                self.region_records
                    .with_label_values(&[region, state])
                    .set(gauge_value(count));
            }
            for (band, bytes) in [
                ("tagged", facts.residual_tagged_bytes),
                ("r1_small", facts.residual_r1_small_bytes),
            ] {
                self.region_residual
                    .with_label_values(&[band, region])
                    .set(signed_gauge_value(bytes));
            }
        }
        scalar(&self.blind_spot, sample.ledger_blind_spot_bytes);
        scalar(&self.reconciliation, sample.tagged_reconciliation_bytes);
        scalar(&self.capacity, i128::from(sample.record_capacity));
        scalar(&self.high_water, i128::from(sample.record_high_water));
        scalar(&self.draining, sample.draining_records as i128);
        scalar(
            &self.segment_requested,
            i128::from(sample.record_segment_requested_bytes),
        );
        if let Some(pool) = pool {
            scalar(&self.pool_capacity, i128::from(pool.capacity_bytes));
            scalar(&self.pool_accounted, i128::from(pool.accounted_bytes));
            scalar(&self.pool_residual, i128::from(pool.residual_bytes));
            scalar(&self.query_contexts, pool.query_contexts as i128);
            scalar(&self.query_accounted, pool.query_accounted_bytes);
        }
        match file_cache {
            FileCacheSnapshot::Disabled => {
                scalar(&self.file_cache_enabled, 0);
                scalar(&self.file_cache_budget, 0);
                scalar(&self.file_cache_indexed, 0);
                let _ = self.file_cache_tagged.remove_label_values(&[]);
                let _ = self.file_cache_over_budget.remove_label_values(&[]);
            }
            FileCacheSnapshot::Enabled {
                budget_bytes,
                indexed_bytes,
                tagged_bytes,
            } => {
                let budget = i128::from(budget_bytes);
                let excess = if tagged_bytes > budget {
                    tagged_bytes - budget
                } else {
                    0
                };
                scalar(&self.file_cache_enabled, 1);
                scalar(&self.file_cache_budget, budget);
                scalar(&self.file_cache_indexed, i128::from(indexed_bytes));
                scalar(&self.file_cache_tagged, tagged_bytes);
                scalar(&self.file_cache_over_budget, excess);
            }
        }
        optional(&self.metadata, sample.observation_metadata_bytes);
        scalar(&self.bound_threads, i128::from(sample.faults.pinned_slots));
        optional(
            &self.sampled_at,
            sample.sampled_at_unix_millis.map(|millis| millis / 1000),
        );
        scalar(&self.sequence, i128::from(sample.sequence_sum));
    }
}
fn signed_gauge_value(bytes: i128) -> i64 {
    bytes.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

// query resource gauges are process-global. Serialize their owner
// snapshot, gauge update, and collection across concurrent management scrapes.
pub(crate) static RPC_QUERY_RESOURCE_SCRAPE_LOCK: Mutex<()> = Mutex::new(());

impl WorkerMetricsRegistry {
    pub fn new() -> Result<Self, String> {
        let registry = Registry::new();
        register_node_info(&registry, ClusterRole::Worker)?;
        RPC_TRANSPORT.register(&registry)?;
        let worker_node_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_worker_node_resources",
                "Actual charged units independently sampled from the original Worker Node ledger. Includes retained/exiting holders; not coherent cross-dimension totals, queue/running counts or exit receipts.",
            ),
            &["resource"],
        ).map_err(|error| format!("construct Worker Node resource metrics: {error}"))?;
        registry
            .register(Box::new(worker_node_gauges.clone()))
            .map_err(|error| format!("register Worker Node resource metrics: {error}"))?;
        let worker_node_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_worker_node_snapshot_available",
            "Whether this scrape has the actual Worker Node charged-resource observation owner. Unavailable resource observations are omitted, never reported as zero usage.",
        )).map_err(|error| format!("construct Worker Node snapshot availability: {error}"))?;
        registry
            .register(Box::new(worker_node_snapshot_available.clone()))
            .map_err(|error| format!("register Worker Node snapshot availability: {error}"))?;
        let root_ownership_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_root_ownership",
                "Original registered Root owners over one nonblocking bounded interval. Channel logic shares its own lock; physical counters and Contexts are independent samples, not coherent totals or exit receipts.",
            ),
            &["resource"],
        ).map_err(|error| format!("construct original Root ownership metrics: {error}"))?;
        registry
            .register(Box::new(root_ownership_gauges.clone()))
            .map_err(|error| format!("register original Root ownership metrics: {error}"))?;
        let root_ownership_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_root_ownership_snapshot_available",
            "Whether the original Node supplied a complete current Root sample. Busy, moved or unavailable owners omit the whole family; no stale or default zero sample is substituted.",
        )).map_err(|error| format!("construct original Root availability: {error}"))?;
        registry
            .register(Box::new(root_ownership_snapshot_available.clone()))
            .map_err(|error| format!("register original Root availability: {error}"))?;
        let control_plane_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_control_plane_pollers",
                "Independent raw samples of actual poller slots. Phase: 0 initializing, 1 timer, 2 Core, 3 host, 4 idle, 5 loop exited (not joined). Timestamps use the original Worker monotonic nanoseconds, not Unix time. Indexed due lateness excludes pending/deferred Tick delivery. No health threshold, coherent snapshot or physical-exit receipt is implied.",
            ),
            &["worker", "resource"],
        ).map_err(|error| format!("construct original control-plane metrics: {error}"))?;
        registry
            .register(Box::new(control_plane_gauges.clone()))
            .map_err(|error| format!("register original control-plane metrics: {error}"))?;
        let control_plane_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_control_plane_snapshot_available",
            "Whether this scrape has the original pool's representable raw sample. Missing timestamps/timer samples are omitted; zero Tick is a valid sampled time. Availability is not a health verdict.",
        )).map_err(|error| format!("construct original control-plane availability: {error}"))?;
        registry
            .register(Box::new(control_plane_snapshot_available.clone()))
            .map_err(|error| format!("register original control-plane availability: {error}"))?;
        let execution_quiescence_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_execution_quiescence",
                "Original execution custody and physical Root borrows over a bounded interval; participation_records/root_channels/root_metadata_bytes are cold diagnostic inventory, not an exit receipt or a release of their original fees.",
            ), &["resource"],
        ).map_err(|error| format!("construct execution quiescence metrics: {error}"))?;
        registry
            .register(Box::new(execution_quiescence_gauges.clone()))
            .map_err(|error| format!("register execution quiescence metrics: {error}"))?;
        let execution_quiescence_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_execution_quiescence_snapshot_available",
            "Whether this scrape sampled all original execution custodians. Unavailable omits the whole family, never a stale or default zero observation.",
        )).map_err(|error| format!("construct execution quiescence availability: {error}"))?;
        registry
            .register(Box::new(execution_quiescence_snapshot_available.clone()))
            .map_err(|error| format!("register execution quiescence availability: {error}"))?;
        let protocol_retention_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_protocol_retention",
                "Original retained-owner records and metadata_bytes_estimate over independent nonblocking samples. Estimates cover documented inline fields/container elements only; indirect Arc backing, tree/hash nodes and allocator overhead are unmeasured, never actual allocation/RSS or capacity. Compact participations and failed custodians may overlap after cold owner failure.",
            ), &["owner", "resource"],
        ).map_err(|error| format!("construct protocol retention metrics: {error}"))?;
        registry
            .register(Box::new(protocol_retention_gauges.clone()))
            .map_err(|error| format!("register protocol retention metrics: {error}"))?;
        let protocol_retention_available = IntGaugeVec::new(
            Opts::new("novarocks_protocol_retention_snapshot_available", "Whether this scrape obtained the original nonblocking owner inventory. Missing/busy/poisoned owners omit that owner's rows, never stale or default zero records."),
            &["owner"],
        ).map_err(|error| format!("construct protocol retention availability: {error}"))?;
        registry
            .register(Box::new(protocol_retention_available.clone()))
            .map_err(|error| format!("register protocol retention availability: {error}"))?;
        let admission_gauges = IntGaugeVec::new(
            Opts::new(
                "novarocks_worker_admission",
                "Original committed Issued/Redeemed grants not yet terminal (logical_live_grants). This metadata count grants no capacity and proves no physical exit.",
            ), &[
                "resource",
            ],
        ).map_err(|error| format!("construct original admission metrics: {error}"))?;
        registry
            .register(Box::new(admission_gauges.clone()))
            .map_err(|error| format!("register original admission metrics: {error}"))?;
        let admission_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_worker_admission_snapshot_available",
            "Whether all original admission fields were available without blocking. Busy, poisoned or unrepresentable observations omit the whole family; no stale or default zero grant count is substituted.",
        )).map_err(|error| format!("construct original admission availability: {error}"))?;
        registry
            .register(Box::new(admission_snapshot_available.clone()))
            .map_err(|error| format!("register original admission availability: {error}"))?;
        let preparation_gauges = IntGaugeVec::new(
            Opts::new("novarocks_task_preparation", "Actual preparation charges and independently sampled original physical fair-queue occupancy. Charges include retained/exiting holders; queue/worker counts do not prove whole exit."),
            &["resource", "dimension"],
        ).map_err(|error| format!("construct preparation owner metrics: {error}"))?;
        registry
            .register(Box::new(preparation_gauges.clone()))
            .map_err(|error| format!("register preparation owner metrics: {error}"))?;
        let preparation_snapshot_available = IntGauge::with_opts(Opts::new(
            "novarocks_task_preparation_snapshot_available", "Whether both original preparation owners supplied a current nonblocking sample. Busy snapshots omit usage and limits; no zero or cached observation is substituted.",
        )).map_err(|error| format!("construct preparation owner availability: {error}"))?;
        registry
            .register(Box::new(preparation_snapshot_available.clone()))
            .map_err(|error| format!("register preparation owner availability: {error}"))?;
        let collectors = [
            Box::new(Lazy::force(&BACKEND_QUERY_EXECUTION_RESOURCES).clone())
                as Box<dyn prometheus::core::Collector>,
            Box::new(Lazy::force(&BACKEND_TASK_EXECUTION_TASKS_CREATED).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_AUTHENTICATION_FAILURES).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_TLS_FAILURES).clone()),
            Box::new(Lazy::force(&BACKEND_CONNECTOR_WRITE_WRITER_OPENS).clone()),
            Box::new(Lazy::force(&BACKEND_CONNECTOR_WRITE_WRITER_TOTALS).clone()),
            Box::new(Lazy::force(&BACKEND_CONNECTOR_WRITE_WRITER_ABORTS).clone()),
            Box::new(Lazy::force(&BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK).clone()),
            Box::new(Lazy::force(&BACKEND_TASK_RESULT_TERMINALS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_SLOTS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_WAIT_OLDEST_SINCE).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_LAST_PROGRESS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_REJECTIONS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_WAIT_MICROSECONDS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_REQUEST_BYTES).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_INGRESS_FRAME_LIMIT_BYTES).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_RESPONSE_BACKINGS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_BLOCKING_QUEUE_WAIT).clone()),
            Box::new(Lazy::force(&BACKEND_EXCHANGE_GRANT_EVENTS).clone()),
            Box::new(Lazy::force(&BACKEND_RPC_ASYNC_FIRST_POLL_LAG).clone()),
            Box::new(Lazy::force(&BACKEND_SATURATION_SOURCE_AVAILABLE).clone()),
        ];
        for collector in collectors {
            registry
                .register(collector)
                .map_err(|error| format!("register backend metrics collector: {error}"))?;
        }
        #[cfg(novarocks_dev_controls)]
        registry
            .register(Box::new(
                Lazy::force(&BACKEND_CONNECTOR_WRITE_DEBUG_FAULTS).clone(),
            ))
            .map_err(|error| format!("register backend debug metrics collector: {error}"))?;
        novarocks_execution::runtime::task::io::exchange_metrics::register_exchange_metrics(
            &registry,
        )?;
        novarocks_execution::runtime::table_writer_metrics::register_table_writer_metrics(
            &registry,
        )?;
        novarocks_execution::runtime::dispatch_metrics::register_driver_dispatch_metrics(
            &registry,
        )?;
        novarocks_execution::runtime::dispatch_metrics::register_driver_turn_metrics(&registry)?;
        novarocks_execution::runtime::scan_stream_metrics::register_scan_stream_metrics(&registry)?;
        let exchange_flow = ExchangeFlowMetrics::new(&registry)?;
        Ok(Self {
            memory_wait: MemoryWaitMetrics::new(&registry)?,
            runtime_control: runtime_control::RuntimeControlMetrics::new(&registry)?,
            registry,
            rpc_query_resources: None,
            worker_node: None,
            worker_node_gauges,
            worker_node_snapshot_available,
            preparation_gauges,
            preparation_snapshot_available,
            root_ownership_gauges,
            root_ownership_snapshot_available,
            control_plane_gauges,
            control_plane_snapshot_available,
            execution_quiescence_gauges,
            execution_quiescence_snapshot_available,
            admission_gauges,
            admission_snapshot_available,
            protocol_retention_gauges,
            protocol_retention_available,
            inbound_retention: None,
            process_memory: None,
            transport_memory: None,
            exchange_flow,
            exchange_runtime: None,
            scrape_lock: std::sync::Mutex::new(()),
        })
    }

    pub(crate) fn with_termination(
        self,
        termination: &novarocks_execution::runtime::termination::Termination,
    ) -> Result<Self, String> {
        termination.register(&self.registry)?;
        Ok(self)
    }

    /// Registers this process's memory readings: the allocator and its
    /// settings and the visible memory once, the physical readings on every
    /// scrape. A reading the observation cannot provide is not exported.
    pub fn with_process_memory(
        mut self,
        observation: ProcessMemoryObservation,
    ) -> Result<Self, String> {
        let registry = &self.registry;
        let gauge_vec = |name: &str, help: &str, label: &str| -> Result<IntGaugeVec, String> {
            let gauge = IntGaugeVec::new(Opts::new(name, help), &[label])
                .map_err(|error| format!("construct {name}: {error}"))?;
            registry
                .register(Box::new(gauge.clone()))
                .map_err(|error| format!("register {name}: {error}"))?;
            Ok(gauge)
        };
        let visible = gauge_vec(
            "novarocks_process_visible_memory_bytes",
            "The memory bound this worker process plans against, labelled by what binds it: \
             the cgroup limit or physical memory.",
            "bound",
        )?;
        let common = ProcessMemoryMetrics::register(registry, observation.allocator)?;
        let allocator_setting = gauge_vec(
            "novarocks_process_allocator_setting",
            "Allocator settings that took effect in this worker process, one series per \
             setting; absent when the allocator publishes none.",
            "setting",
        )?;
        let counted_live = gauge_vec(
            "novarocks_process_counted_live_bytes",
            "Live inner requested bytes by user-layout size band; tagged includes source-token bytes. Independent counter samples are not physical measurements.",
            "band",
        )?;
        let attribution = AttributionGauges::new(registry)?;
        let pressure = observation
            .pressure
            .as_ref()
            .map(|owner| PressureMetrics::new(registry, owner.layout))
            .transpose()?;

        if let Some((bytes, bound)) = observation.visible_memory {
            visible.with_label_values(&[bound]).set(gauge_value(bytes));
        }
        for (setting, value) in &observation.allocator_settings {
            allocator_setting.with_label_values(&[setting]).set(*value);
        }
        self.process_memory = Some((
            observation,
            ProcessMemoryGauges {
                common,
                pressure,
                counted_live,
                attribution,
            },
        ));
        Ok(self)
    }

    pub(crate) fn with_transport_memory(
        mut self,
        owner: Option<&novarocks_memory::LaneShards>,
    ) -> Result<Self, String> {
        if let Some(owner) = owner {
            let bytes = IntGauge::new(
                "novarocks_rpc_transport_attributed_bytes",
                "Signed tagged allocation bytes observed for the shared RPC transport service.",
            )
            .map_err(|error| error.to_string())?;
            let covered = IntGauge::new(
                "novarocks_rpc_transport_attribution_covered",
                "Whether the shared RPC transport service obtained observation lanes.",
            )
            .map_err(|error| error.to_string())?;
            self.registry
                .register(Box::new(bytes.clone()))
                .map_err(|error| error.to_string())?;
            self.registry
                .register(Box::new(covered.clone()))
                .map_err(|error| error.to_string())?;
            self.transport_memory = Some((owner.clone(), bytes, covered));
        }
        Ok(self)
    }

    pub fn with_exchange_flow(
        mut self,
        runtime: std::sync::Arc<novarocks_execution::runtime::execution_runtime::ExecutionRuntime>,
    ) -> Self {
        self.exchange_runtime = Some(runtime);
        self
    }

    pub fn with_rpc_query_resources(
        mut self,
        observation: std::sync::Arc<dyn Fn() -> RpcQueryExecutionResourceSnapshot + Send + Sync>,
    ) -> Self {
        self.rpc_query_resources = Some(observation);
        self
    }

    pub fn with_worker_node(mut self, control: novarocks_worker::WorkerTaskControl) -> Self {
        self.worker_node = Some(control);
        self
    }

    /// Composition supplies the same original inbound owner used by listeners.
    pub fn with_inbound_retention(
        mut self,
        capabilities: Arc<novarocks_worker::TaskInboundCapabilities>,
    ) -> Self {
        self.inbound_retention = Some(capabilities);
        self
    }

    fn gather(&self) -> Result<Vec<prometheus::proto::MetricFamily>, String> {
        // Keep owner sampling, gauge projection and collection in one scrape order.
        let _scrape = self.scrape_lock.lock().expect("backend metric scrape lock");
        self.exchange_flow
            .sample(self.exchange_runtime.as_deref())?;
        if let Some(runtime) = &self.exchange_runtime {
            self.memory_wait
                .publish(runtime.node_memory().parking_stats());
        }
        self.runtime_control.sample(self.worker_node.as_ref());
        let node = self
            .worker_node
            .as_ref()
            .map(|owner| owner.metrics_snapshot());
        self.worker_node_snapshot_available
            .set(i64::from(node.is_some()));
        if let Some(snapshot) = node {
            for (resource, used) in [
                ("active_tasks", snapshot.active_tasks),
                ("preparing_tasks", snapshot.preparing_tasks),
                ("preparing_bytes", snapshot.preparing_bytes),
                ("requests", snapshot.requests),
                ("participations", snapshot.participations),
            ] {
                self.worker_node_gauges
                    .with_label_values(&[resource])
                    .set(gauge_value(used));
            }
        }
        let roots = self
            .worker_node
            .as_ref()
            .and_then(|owner| owner.try_root_ownership_snapshot())
            .filter(|snapshot| {
                root_ownership_values(*snapshot)
                    .iter()
                    .all(|(_, value)| i64::try_from(*value).is_ok())
            });
        self.root_ownership_snapshot_available
            .set(i64::from(roots.is_some()));
        if let Some(snapshot) = roots {
            for (resource, used) in root_ownership_values(snapshot) {
                // The complete sample's representability was checked before
                // publishing any field, so no partial/saturated census escapes.
                self.root_ownership_gauges
                    .with_label_values(&[resource])
                    .set(i64::try_from(used).expect("checked original Root metric"));
            }
        }
        let control_plane = self
            .worker_node
            .as_ref()
            .and_then(|owner| owner.try_control_plane_snapshot())
            .and_then(control_plane_values);
        self.control_plane_snapshot_available
            .set(i64::from(control_plane.is_some()));
        if let Some(rows) = &control_plane {
            // Optional raw fields may disappear on a later scan. Clear the
            // previous label set so a missing deadline never becomes stale data.
            self.control_plane_gauges.reset();
            for (worker, resource, value) in rows {
                self.control_plane_gauges
                    .with_label_values(&[worker, resource])
                    .set(*value);
            }
        }
        let execution = self
            .worker_node
            .as_ref()
            .and_then(|owner| owner.try_execution_quiescence_snapshot())
            .filter(|sample| {
                execution_quiescence_values(*sample)
                    .iter()
                    .all(|(_, used)| i64::try_from(*used).is_ok())
            });
        self.execution_quiescence_snapshot_available
            .set(i64::from(execution.is_some()));
        if let Some(sample) = execution {
            for (resource, used) in execution_quiescence_values(sample) {
                self.execution_quiescence_gauges
                    .with_label_values(&[resource])
                    .set(i64::try_from(used).expect("checked execution quiescence metric"));
            }
        }
        let admission = self
            .worker_node
            .as_ref()
            .and_then(|owner| owner.try_admission_snapshot())
            .and_then(|sample| {
                Some([(
                    "logical_live_grants",
                    i64::try_from(sample.logical_live_grants).ok()?,
                )])
            });
        self.admission_snapshot_available
            .set(i64::from(admission.is_some()));
        if let Some(rows) = admission {
            for (resource, value) in rows {
                self.admission_gauges
                    .with_label_values(&[resource])
                    .set(value);
            }
        }
        // Reset before sampling so partial/unknown owners cannot leave stale
        // labels behind. These observations never invoke Core or advance time.
        self.protocol_retention_gauges.reset();
        let protocol = self
            .worker_node
            .as_ref()
            .and_then(|owner| owner.try_protocol_retention_snapshot())
            .and_then(protocol_retention_values);
        for owner in ["participation", "ticket", "control"] {
            self.protocol_retention_available
                .with_label_values(&[owner])
                .set(i64::from(protocol.is_some()));
        }
        if let Some(rows) = protocol {
            for (owner, resource, value) in rows {
                self.protocol_retention_gauges
                    .with_label_values(&[owner, resource])
                    .set(value);
            }
        }
        let inbound = self
            .inbound_retention
            .as_ref()
            .and_then(|owner| owner.try_inbound_retention_snapshot())
            .and_then(inbound_retention_values);
        self.protocol_retention_available
            .with_label_values(&["inbound"])
            .set(i64::from(inbound.is_some()));
        if let Some(rows) = inbound {
            for (resource, value) in rows {
                self.protocol_retention_gauges
                    .with_label_values(&["inbound", resource])
                    .set(value);
            }
        }
        let preparation = match &self.worker_node {
            Some(owner) => owner
                .try_preparation_snapshot()
                .map_err(|error| format!("observe original preparation ownership: {error:?}"))?,
            None => None,
        };
        self.preparation_snapshot_available
            .set(i64::from(preparation.is_some()));
        if let Some(snapshot) = preparation {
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
                    self.preparation_gauges
                        .with_label_values(&[resource, dimension])
                        .set(gauge_value(value));
                }
            }
        }
        let _query_resource_scrape_guard = self.rpc_query_resources.as_ref().map(|_| {
            RPC_QUERY_RESOURCE_SCRAPE_LOCK
                .lock()
                .expect("query resource scrape lock")
        });
        if let Some((observation, gauges)) = &self.process_memory {
            let (counted, physical) = (observation.sample)();
            let pool = observation
                .memory_pool
                .as_deref()
                .and_then(novarocks_memory::LocalMemoryManager::pool_snapshot);
            publish_process_memory(gauges, counted, pool, (observation.file_cache)());
            if let Some(owner) = &observation.pressure {
                let snapshot = owner.snapshot();
                gauges
                    .pressure
                    .as_ref()
                    .expect("registered pressure metrics")
                    .publish(snapshot.as_deref());
                gauges.common.publish_worker(
                    physical,
                    snapshot
                        .as_ref()
                        .map(|s| &s.decision.latest_sample().allocator),
                );
            } else {
                gauges.common.publish(physical);
            }
        }
        if let Some((owner, bytes, covered)) = &self.transport_memory {
            let sample = owner.snapshot();
            covered.set(i64::from(sample.coverage.is_ok()));
            bytes.set(signed_gauge_value(sample.tagged_bytes));
        }
        // Contexts leave only through the original instance resource teardown. The owner is
        // the only source for these gauges, and the lock keeps concurrent
        // scrapes from publishing snapshots out of order.
        if let Some(observation) = &self.rpc_query_resources {
            let snapshot = observation();
            publish_backend_query_execution_resource(
                "native_query_contexts_active",
                snapshot.active_contexts,
            );
            publish_backend_query_execution_resource(
                "native_query_active_tasks",
                snapshot.active_fragments,
            );
        }
        let mut families = self.registry.gather();
        if node.is_none() {
            families.retain(|family| family.get_name() != "novarocks_worker_node_resources");
        }
        if roots.is_none() {
            families.retain(|family| family.get_name() != "novarocks_root_ownership");
        }
        if control_plane.is_none() {
            families.retain(|family| family.get_name() != "novarocks_control_plane_pollers");
        }
        if execution.is_none() {
            families.retain(|family| family.get_name() != "novarocks_execution_quiescence");
        }
        if preparation.is_none() {
            families.retain(|family| family.get_name() != "novarocks_task_preparation");
        }
        if admission.is_none() {
            families.retain(|family| family.get_name() != "novarocks_worker_admission");
        }
        Ok(families)
    }
}

fn protocol_retention_values(
    snapshot: novarocks_worker::WorkerProtocolRetentionSnapshot,
) -> Option<Vec<(&'static str, &'static str, i64)>> {
    let mut rows = Vec::with_capacity(16);
    for (owner, resource, value) in [
        (
            "participation",
            "compact_participations",
            snapshot.participations.compact_participations,
        ),
        (
            "participation",
            "failed_custodians",
            snapshot.participations.failed_custodians,
        ),
        (
            "ticket",
            "ticket_records",
            snapshot.admission.ticket_records,
        ),
        (
            "ticket",
            "acquisition_decisions",
            snapshot.admission.acquisition_decisions,
        ),
        (
            "ticket",
            "replay_decisions",
            snapshot.admission.replay_decisions,
        ),
        (
            "ticket",
            "expiry_entries",
            snapshot.admission.expiry_entries,
        ),
        (
            "control",
            "directory_records",
            snapshot.control.directory_records,
        ),
        (
            "control",
            "coordinator_fences",
            snapshot.control.coordinator_fences,
        ),
    ] {
        rows.push((owner, resource, i64::try_from(value).ok()?));
    }
    for (owner, resource, value) in [
        (
            "participation",
            "decided_task_records",
            snapshot.participations.decided_task_records,
        ),
        (
            "participation",
            "metadata_bytes_estimate",
            snapshot.participations.metadata_bytes_estimate,
        ),
        (
            "ticket",
            "metadata_bytes_estimate",
            snapshot.admission.metadata_bytes_estimate,
        ),
        (
            "control",
            "metadata_bytes_estimate",
            snapshot.control.metadata_bytes_estimate,
        ),
    ] {
        rows.push((
            owner,
            match resource {
                "decided_task_records" => "decided_task_records_available",
                _ => "metadata_bytes_estimate_available",
            },
            i64::from(value.is_some()),
        ));
        if let Some(value) = value {
            rows.push((owner, resource, i64::try_from(value).ok()?));
        }
    }
    // Explicitly unknown: these structural estimates are not complete heaps.
    for owner in ["participation", "ticket", "control"] {
        rows.push((owner, "indirect_backing_bytes_available", 0));
    }
    Some(rows)
}
fn inbound_retention_values(
    snapshot: novarocks_worker::InboundRetentionSnapshot,
) -> Option<Vec<(&'static str, i64)>> {
    let mut rows = vec![
        ("records", i64::try_from(snapshot.records).ok()?),
        (
            "metadata_bytes_estimate_available",
            i64::from(snapshot.metadata_bytes_estimate.is_some()),
        ),
        ("indirect_backing_bytes_available", 0),
    ];
    if let Some(bytes) = snapshot.metadata_bytes_estimate {
        rows.push(("metadata_bytes_estimate", i64::try_from(bytes).ok()?));
    }
    Some(rows)
}

/// Encode only the original bounded atomic records; no owner locks or
/// inferred stall/health decision participates in this projection.
fn control_plane_values(
    snapshot: novarocks_worker::WorkerControlPlaneSnapshot,
) -> Option<Vec<(String, &'static str, i64)>> {
    let mut rows = Vec::new();
    rows.try_reserve_exact(snapshot.workers.len().checked_mul(11)?)
        .ok()?;
    for worker in snapshot.workers {
        let timer = worker.timer;
        let values = [
            ("phase", Some(worker.phase as u64)),
            ("entered_at_ns", worker.entered_at.map(|at| at.0)),
            ("completed_at_ns", worker.completed_at.map(|at| at.0)),
            ("completed_iterations", Some(worker.completed_iterations)),
            ("core_turns", Some(worker.core_turns)),
            ("host_turns", Some(worker.host_turns)),
            ("timer_sampled_at_ns", timer.map(|scan| scan.observed_at.0)),
            (
                "earliest_indexed_deadline_ns",
                timer
                    .and_then(|scan| scan.earliest_indexed_deadline)
                    .map(|at| at.0),
            ),
            (
                "indexed_due_lateness_ns",
                timer.and_then(|scan| scan.indexed_due_lateness_ns),
            ),
            ("pending_ticks", timer.map(|scan| scan.pending_ticks)),
            (
                "registered_deadlines",
                timer.map(|scan| scan.registered_deadlines),
            ),
        ];
        let label = worker.worker.to_string();
        for (resource, value) in values {
            if let Some(value) = value {
                rows.push((label.clone(), resource, i64::try_from(value).ok()?));
            }
        }
    }
    Some(rows)
}

/// Pure scalar projection; the original owner supplied every field.
fn execution_quiescence_values(
    sample: novarocks_worker::WorkerExecutionQuiescenceSnapshot,
) -> [(&'static str, u64); 15] {
    [
        ("active_tasks", sample.active_tasks),
        ("preparing_tasks", sample.preparing_tasks),
        ("preparing_bytes", sample.preparing_bytes),
        ("requests", sample.requests),
        (
            "participations_with_execution_custody",
            sample.participations_with_execution_custody,
        ),
        ("root_producers_running", sample.root_producers_running),
        ("root_data_positions", sample.root_data_positions),
        ("root_payload_bytes", sample.root_payload_bytes),
        ("root_segments", sample.root_segments),
        ("root_deliveries", sample.root_deliveries),
        (
            "root_retained_reservations",
            sample.root_retained_reservations,
        ),
        ("root_metadata_holders", sample.root_metadata_holders),
        ("participation_records", sample.participation_records),
        ("root_channels", sample.root_channels),
        ("root_metadata_bytes", sample.root_metadata_bytes),
    ]
}

/// Fixed scalar projection only; no Root/Task source, alias or callback escapes.
fn root_ownership_values(
    snapshot: novarocks_worker::root_result_channel::RootOwnershipSnapshot,
) -> [(&'static str, usize); 14] {
    [
        ("channels", snapshot.channels),
        ("terminal_task_records", snapshot.terminal_task_records),
        ("producers_running", snapshot.producers_running),
        ("producers_exited", snapshot.producers_exited),
        ("ends_published", snapshot.ends_published),
        ("ends_acknowledged", snapshot.ends_acknowledged),
        ("sealed", snapshot.sealed),
        ("data_positions", snapshot.data_positions),
        ("payload_bytes", snapshot.payload_bytes),
        ("segments", snapshot.segments),
        ("deliveries", snapshot.deliveries),
        ("retained_reservations", snapshot.retained_reservations),
        ("metadata_holders", snapshot.metadata_holders),
        ("metadata_bytes", snapshot.metadata_bytes),
    ]
}

static BACKEND_QUERY_EXECUTION_RESOURCES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_query_execution_resources",
            "Worker query execution resources as reported by their owning component.",
        ),
        &["resource"],
    )
    .expect("construct novarocks_query_execution_resources")
});

static BACKEND_RPC_INGRESS_SLOTS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_rpc_ingress_slots",
            "Current and configured RPC ingress slots by method class and phase.",
        ),
        &["class", "phase", "dimension"],
    )
    .expect("construct RPC ingress slot gauge")
});

static BACKEND_RPC_INGRESS_WAIT_OLDEST_SINCE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_rpc_ingress_oldest_wait_since_unixtime_seconds",
            "Start time of the oldest currently waiting Request, or zero when none.",
        ),
        &["class"],
    )
    .expect("construct RPC oldest wait gauge")
});

static BACKEND_RPC_INGRESS_LAST_PROGRESS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_rpc_ingress_last_progress_unixtime_seconds",
            "Last RPC gate transition, as Unix time seconds.",
        ),
        &["class"],
    )
    .expect("construct RPC ingress progress gauge")
});

static BACKEND_RPC_INGRESS_REJECTIONS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_rpc_ingress_rejections_total",
            "Cumulative RPC gate and frame rejections.",
        ),
        &["class", "reason"],
    )
    .expect("construct RPC ingress rejection counter")
});

static BACKEND_RPC_INGRESS_WAIT_MICROSECONDS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_rpc_ingress_wait_microseconds_total",
            "Cumulative wait for an RPC running slot, in microseconds.",
        ),
        &["class"],
    )
    .expect("construct RPC ingress wait counter")
});

static BACKEND_RPC_INGRESS_REQUEST_BYTES: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("novarocks_rpc_ingress_request_body_bytes", "Observed RPC unary request body bytes before Prost construction; incomplete bodies are recorded separately.")
            .buckets(vec![4096.0, 65536.0, 1048576.0, 4194304.0, 16777216.0, 50331648.0, 67108869.0]),
        &["class", "outcome"],
    ).expect("construct RPC request body histogram")
});

static BACKEND_RPC_INGRESS_FRAME_LIMIT_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("novarocks_rpc_ingress_frame_limit_bytes", "Configured per-message decoded request limit; this is a rule, not concurrent utilization."),
        &["class"],
    ).expect("construct RPC frame limit gauge")
});

static BACKEND_RPC_RESPONSE_BACKINGS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_rpc_response_backings",
            "Response bodies and handed-off DATA backings still retaining their ingress permit.",
        ),
        &["class", "kind"],
    )
    .expect("construct Response backing gauge")
});

static RPC_TRANSPORT: Lazy<std::sync::Arc<RpcTransportMetrics>> = Lazy::new(|| {
    std::sync::Arc::new(RpcTransportMetrics::new().expect("construct worker RPC transport metrics"))
});

/// The observer a worker installs on its process transport admission.
pub fn backend_rpc_transport_observer() -> std::sync::Arc<dyn crate::rpc_lane::RpcTransportObserver>
{
    RPC_TRANSPORT.clone()
}

static BACKEND_RPC_BLOCKING_QUEUE_WAIT: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "novarocks_rpc_blocking_queue_wait_seconds",
            "Time from ordinary RPC spawn_blocking submission to closure start.",
        )
        .buckets(vec![0.0001, 0.001, 0.01, 0.1, 1.0, 10.0, 300.0]),
        &["method"],
    )
    .expect("construct RPC blocking queue wait histogram")
});

static BACKEND_EXCHANGE_GRANT_EVENTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(Opts::new(
        "novarocks_exchange_grant_events_total",
        "Exchange observation feed events by fixed protocol event; no query or stream identity labels.",
    ), &["event"]).expect("exchange grant metric")
});

pub(crate) fn exchange_grant_event(event: &'static str) {
    BACKEND_EXCHANGE_GRANT_EVENTS
        .with_label_values(&[event])
        .inc();
}

static BACKEND_RPC_ASYNC_FIRST_POLL_LAG: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "novarocks_rpc_async_first_poll_lag_seconds",
            "Delay between the RPC Tower call and first poll of its admission future.",
        )
        .buckets(vec![0.0001, 0.001, 0.01, 0.1, 1.0, 10.0]),
        &["class"],
    )
    .expect("construct RPC async first-poll lag histogram")
});

static BACKEND_SATURATION_SOURCE_AVAILABLE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("novarocks_saturation_source_available", "Whether a named local saturation source currently has an implemented readout; absent future owners are zero, not free capacity."),
        &["source"],
    ).expect("construct saturation source availability gauge")
});

/// Tasks first accepted by the EES task registry in this backend process.
///
/// A task is the EES-owned replacement for one admitted fragment. Idempotent
/// CreateTask replays do not advance this counter.
static BACKEND_TASK_EXECUTION_TASKS_CREATED: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(Opts::new(
        "novarocks_task_execution_tasks_created_total",
        "Cumulative EES tasks first accepted by this worker.",
    ))
    .expect("construct novarocks_task_execution_tasks_created_total")
});

/// Writer opens attempted by this backend's connector write data plane, by
/// outcome. One driver opens exactly one writer, so this counts drivers.
static BACKEND_CONNECTOR_WRITE_WRITER_OPENS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_connector_write_writer_opens_total",
            "Cumulative connector write writer opens on this worker, by outcome.",
        ),
        &["outcome"],
    )
    .expect("construct novarocks_connector_write_writer_opens_total")
});

/// Rows accepted by finished connector writers on this worker, and the
/// commit fragments those writers produced.
static BACKEND_CONNECTOR_WRITE_WRITER_TOTALS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_connector_write_writer_totals",
            "Cumulative connector write writer rows and commit fragments on this worker.",
        ),
        &["unit"],
    )
    .expect("construct novarocks_connector_write_writer_totals")
});

/// Provider writer abort calls completed by this backend, by outcome.
///
/// The counter is advanced only after the provider future returns, so
/// `succeeded` is direct evidence that cancellation crossed the adapter and
/// settled at the provider boundary rather than merely suppressing commit.
static BACKEND_CONNECTOR_WRITE_WRITER_ABORTS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_connector_write_writer_aborts_total",
            "Cumulative completed connector writer abort calls on this worker, by outcome.",
        ),
        &["outcome"],
    )
    .expect("construct novarocks_connector_write_writer_aborts_total")
});

/// Debug-only write faults that reached their exact execution boundary.
#[cfg(novarocks_dev_controls)]
static BACKEND_CONNECTOR_WRITE_DEBUG_FAULTS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_connector_write_debug_faults_total",
            "Cumulative debug-only connector write faults that reached their bound attempt.",
        ),
        &["kind"],
    )
    .expect("construct novarocks_connector_write_debug_faults_total")
});

/// Task result sessions that reached one accepted terminal.
/// `finished` is the owner-side publication of successful Root EOF.
static BACKEND_TASK_RESULT_TERMINALS: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_task_result_terminals_total",
            "Cumulative accepted task result terminals, by terminal.",
        ),
        &["terminal"],
    )
    .expect("construct novarocks_task_result_terminals_total")
});

/// High-water mark of the prepared write set observed by a root aggregation on
/// this backend. Bytes and entries are the two frozen budgets the root bounds.
static BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_connector_write_root_prepared_set_peak",
            "Peak prepared write set observed by a root aggregation on this worker.",
        ),
        &["dimension"],
    )
    .expect("construct novarocks_connector_write_root_prepared_set_peak")
});

static BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK_BYTES: AtomicU64 = AtomicU64::new(0);
static BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK_ENTRIES: AtomicU64 = AtomicU64::new(0);

static BACKEND_RPC_AUTHENTICATION_FAILURES: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_rpc_authentication_failures_total",
            "Cumulative rejected Caller authentication attempts.",
        ),
        &["reason"],
    )
    .expect("construct novarocks_rpc_authentication_failures_total")
});

static BACKEND_RPC_TLS_FAILURES: Lazy<prometheus::IntCounterVec> = Lazy::new(|| {
    prometheus::IntCounterVec::new(
        Opts::new(
            "novarocks_rpc_tls_failures_total",
            "Cumulative RPC TLS handshake failures.",
        ),
        &["phase", "reason"],
    )
    .expect("construct novarocks_rpc_tls_failures_total")
});

static BACKEND_RPC_AUTH_FAILURE_LOG_SAMPLE: AtomicU64 = AtomicU64::new(0);
static BACKEND_RPC_TLS_FAILURE_LOG_SAMPLE: AtomicU64 = AtomicU64::new(0);

/// One driver attempted to open its own connector writer. `outcome` is a
/// closed vocabulary: `opened` or `failed`.
pub fn record_connector_write_writer_open(outcome: &'static str) {
    BACKEND_CONNECTOR_WRITE_WRITER_OPENS
        .with_label_values(&[outcome])
        .inc();
}

pub fn record_task_execution_task_created() {
    BACKEND_TASK_EXECUTION_TASKS_CREATED.inc();
}

/// One connector writer finished: it accepted `rows` rows and produced
/// `fragments` commit fragments.
pub fn record_connector_write_writer_finished(rows: u64, fragments: u64) {
    BACKEND_CONNECTOR_WRITE_WRITER_TOTALS
        .with_label_values(&["rows"])
        .inc_by(rows);
    BACKEND_CONNECTOR_WRITE_WRITER_TOTALS
        .with_label_values(&["commit_fragments"])
        .inc_by(fragments);
}

pub fn record_connector_write_writer_abort(outcome: &'static str) {
    BACKEND_CONNECTOR_WRITE_WRITER_ABORTS
        .with_label_values(&[outcome])
        .inc();
}

#[cfg(novarocks_dev_controls)]
pub fn record_connector_write_debug_fault(kind: &'static str) {
    BACKEND_CONNECTOR_WRITE_DEBUG_FAULTS
        .with_label_values(&[kind])
        .inc();
}

pub fn record_task_result_terminal(terminal: &'static str) {
    BACKEND_TASK_RESULT_TERMINALS
        .with_label_values(&[terminal])
        .inc();
}

/// Publish the prepared write set a root aggregation has accepted so far. The
/// gauge keeps the process-wide high-water mark, so a later, smaller write
/// never erases the peak an operator needs in order to size the budgets.
pub fn publish_connector_write_root_prepared_set_peak(bytes: u64, entries: u64) {
    for (dimension, value, peak) in [
        ("bytes", bytes, &BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK_BYTES),
        (
            "entries",
            entries,
            &BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK_ENTRIES,
        ),
    ] {
        let gauge = BACKEND_CONNECTOR_WRITE_ROOT_SET_PEAK.with_label_values(&[dimension]);
        publish_monotonic_peak(peak, &gauge, value);
    }
}

fn publish_monotonic_peak(peak: &AtomicU64, gauge: &prometheus::IntGauge, value: u64) {
    let value = value.min(i64::MAX as u64);
    let previous = peak.fetch_max(value, Ordering::AcqRel);
    if value > previous {
        // Every successful maximum advance contributes only its delta. Gauge
        // addition is atomic, so concurrent advances telescope to the largest
        // observed value regardless of the order in which the winners publish.
        gauge.add((value - previous) as i64);
    }
}

pub fn record_backend_rpc_authentication_failure() {
    BACKEND_RPC_AUTHENTICATION_FAILURES
        .with_label_values(&["authentication"])
        .inc();
    if BACKEND_RPC_AUTH_FAILURE_LOG_SAMPLE
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(64)
    {
        tracing::warn!(
            role = "worker",
            reason = "authentication",
            "rejected caller authentication"
        );
    }
}

pub fn record_backend_rpc_tls_handshake_failure() {
    BACKEND_RPC_TLS_FAILURES
        .with_label_values(&["handshake", "transport_configuration"])
        .inc();
    if BACKEND_RPC_TLS_FAILURE_LOG_SAMPLE
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(64)
    {
        tracing::warn!(
            role = "worker",
            phase = "handshake",
            reason = "transport_configuration",
            "rejected RPC TLS handshake"
        );
    }
}

/// Publish a scalar snapshot after its owner has released its own lock. The
/// metrics layer deliberately holds no execution resource references.
pub fn publish_backend_query_execution_resource(resource: &'static str, value: usize) {
    BACKEND_QUERY_EXECUTION_RESOURCES
        .with_label_values(&[resource])
        .set(value as i64);
}

fn unix_time_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs().min(i64::MAX as u64) as i64)
}

/// The RPC listener owns these slots. Each transition is published at its
/// owner, so management collection never acquires the gate or Worker locks.
pub(crate) fn initialize_rpc_ingress_class(
    class: &'static str,
    running_limit: usize,
    waiting_limit: usize,
    request_limit: usize,
) {
    for (phase, limit) in [("running", running_limit), ("waiting", waiting_limit)] {
        BACKEND_RPC_INGRESS_SLOTS
            .with_label_values(&[class, phase, "limit"])
            .set(limit as i64);
        let _ = BACKEND_RPC_INGRESS_SLOTS.get_metric_with_label_values(&[class, phase, "used"]);
    }
    let _ = BACKEND_RPC_INGRESS_WAIT_OLDEST_SINCE.get_metric_with_label_values(&[class]);
    initialize_rpc_activity(class, request_limit);
}

/// Count the actual running permits and response owners for methods without
/// a queue. They have no configured slot limit or waiting phase.
pub(crate) fn initialize_rpc_activity(class: &'static str, request_limit: usize) {
    let _ = BACKEND_RPC_INGRESS_SLOTS.get_metric_with_label_values(&[class, "running", "used"]);
    BACKEND_RPC_INGRESS_FRAME_LIMIT_BYTES
        .with_label_values(&[class])
        .set(request_limit as i64);
    let _ = BACKEND_RPC_INGRESS_LAST_PROGRESS.get_metric_with_label_values(&[class]);
    for kind in ["body", "data_backing"] {
        let _ = BACKEND_RPC_RESPONSE_BACKINGS.get_metric_with_label_values(&[class, kind]);
    }
    BACKEND_SATURATION_SOURCE_AVAILABLE
        .with_label_values(&["native_ingress"])
        .set(1);
}

pub(crate) fn rpc_ingress_slot_change(class: &'static str, phase: &'static str, delta: i64) {
    BACKEND_RPC_INGRESS_SLOTS
        .with_label_values(&[class, phase, "used"])
        .add(delta);
    BACKEND_RPC_INGRESS_LAST_PROGRESS
        .with_label_values(&[class])
        .set(unix_time_seconds());
}

pub(crate) fn rpc_ingress_oldest_wait_since(class: &'static str, since: i64) {
    BACKEND_RPC_INGRESS_WAIT_OLDEST_SINCE
        .with_label_values(&[class])
        .set(since);
}

pub(crate) fn rpc_ingress_waited(class: &'static str, duration: std::time::Duration) {
    BACKEND_RPC_INGRESS_WAIT_MICROSECONDS
        .with_label_values(&[class])
        .inc_by(duration.as_micros().min(u64::MAX as u128) as u64);
}

pub(crate) fn rpc_ingress_rejected(class: &'static str, reason: &'static str) {
    BACKEND_RPC_INGRESS_REJECTIONS
        .with_label_values(&[class, reason])
        .inc();
}

pub(crate) fn rpc_ingress_request_body_bytes(
    class: &'static str,
    outcome: &'static str,
    bytes: usize,
) {
    BACKEND_RPC_INGRESS_REQUEST_BYTES
        .with_label_values(&[class, outcome])
        .observe(bytes as f64);
}

pub(crate) fn rpc_response_backing_change(class: &'static str, kind: &'static str, delta: i64) {
    BACKEND_RPC_RESPONSE_BACKINGS
        .with_label_values(&[class, kind])
        .add(delta);
}

pub(crate) fn rpc_blocking_queue_wait(method: &'static str, duration: std::time::Duration) {
    BACKEND_RPC_BLOCKING_QUEUE_WAIT
        .with_label_values(&[method])
        .observe(duration.as_secs_f64());
}

pub(crate) fn rpc_async_first_poll_lag(class: &'static str, duration: std::time::Duration) {
    BACKEND_RPC_ASYNC_FIRST_POLL_LAG
        .with_label_values(&[class])
        .observe(duration.as_secs_f64());
}

fn publish_process_memory(
    gauges: &ProcessMemoryGauges,
    counted: AttributionSnapshot,
    pool: Option<novarocks_memory::PoolMemorySnapshot>,
    file_cache: FileCacheSnapshot,
) {
    gauges
        .counted_live
        .with_label_values(&["small"])
        .set(gauge_value(counted.process.small.live_bytes));
    gauges
        .counted_live
        .with_label_values(&["tagged"])
        .set(gauge_value(counted.process.tagged.live_bytes));
    gauges.attribution.publish(counted, pool, file_cache);
}

/// Byte counts fit an `i64` gauge on any real machine; saturate rather than
/// wrap if one ever does not.
fn gauge_value(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) fn render_metrics(metrics: &WorkerMetricsRegistry) -> Result<String, String> {
    let families = metrics.gather_metrics()?;
    crate::metrics_encoding::MetricsFormat::Prometheus
        .encode_text(&families)
        .map_err(|error| error.to_string())
        .and_then(|body| String::from_utf8(body).map_err(|error| error.to_string()))
}

#[cfg(test)]
pub(crate) fn render_metrics_json(metrics: &WorkerMetricsRegistry) -> Result<String, String> {
    crate::management_http::encode_metrics_json(&metrics.gather_metrics()?)
}

impl RoleMetricsRenderer for WorkerMetricsRegistry {
    fn gather_metrics(&self) -> Result<Vec<prometheus::proto::MetricFamily>, String> {
        refresh_backend_gauges();
        self.gather()
    }
}

fn refresh_backend_gauges() {
    Lazy::force(&BACKEND_QUERY_EXECUTION_RESOURCES);
    ensure_backend_metric_label_families();
}

/// Make the documented BE metric families observable before their first event
/// without resetting values already published by their application owner.
fn ensure_backend_metric_label_families() {
    for source in ["native_ingress", "exchange_slot", "memory_charge"] {
        let _ = BACKEND_SATURATION_SOURCE_AVAILABLE.get_metric_with_label_values(&[source]);
    }
    for resource in ["catalog_query_pins", "catalog_handle_pins"] {
        let _ = BACKEND_QUERY_EXECUTION_RESOURCES.get_metric_with_label_values(&[resource]);
    }
    for outcome in ["succeeded", "failed"] {
        let _ = BACKEND_CONNECTOR_WRITE_WRITER_ABORTS.get_metric_with_label_values(&[outcome]);
    }
    #[cfg(debug_assertions)]
    #[cfg(novarocks_dev_controls)]
    let _ = BACKEND_CONNECTOR_WRITE_DEBUG_FAULTS.get_metric_with_label_values(&["append_hold"]);
    for terminal in ["finished", "aborted"] {
        let _ = BACKEND_TASK_RESULT_TERMINALS.get_metric_with_label_values(&[terminal]);
    }
}

#[cfg(test)]
mod tests;
