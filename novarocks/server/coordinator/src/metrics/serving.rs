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

use prometheus::{
    IntCounterVec, IntGauge, IntGaugeVec, Opts, core::Collector, proto::MetricFamily,
};

use novarocks_query::serving_admission::CoordinatorServingState;
use novarocks_query::workload_lifecycle::{
    CoordinatorCatalogSourceMode, CoordinatorServingSnapshot,
};

/// Projects all serving metrics from the observations owned by this scrape.
pub(super) fn serving_families(snapshot: CoordinatorServingSnapshot) -> Vec<MetricFamily> {
    let serving_state = IntGaugeVec::new(
        Opts::new(
            "novarocks_coordinator_serving_state",
            "Coordinator serving lifecycle state as a one-hot gauge.",
        ),
        &["state"],
    )
    .expect("register novarocks_coordinator_serving_state");
    let base_ready = IntGauge::with_opts(Opts::new(
        "novarocks_coordinator_base_ready",
        "Whether the coordinator currently admits base workloads.",
    ))
    .expect("register novarocks_coordinator_base_ready");
    let catalog_source_mode = IntGaugeVec::new(
        Opts::new(
            "novarocks_coordinator_catalog_source_mode",
            "Selected catalog desired-state source mode as a one-hot gauge.",
        ),
        &["mode"],
    )
    .expect("register novarocks_coordinator_catalog_source_mode");
    let catalogs = IntGaugeVec::new(
        Opts::new(
            "novarocks_coordinator_catalogs",
            "Catalog bootstrap aggregate counts by sanitized state.",
        ),
        &["state"],
    )
    .expect("register novarocks_coordinator_catalogs");
    let workload_active = IntGaugeVec::new(
        Opts::new(
            "novarocks_coordinator_workload_active",
            "Active workloads admitted by the coordinator, by kind.",
        ),
        &["kind"],
    )
    .expect("register novarocks_coordinator_workload_active");
    let workload_admission_rejected = IntCounterVec::new(
        Opts::new(
            "novarocks_coordinator_workload_admission_rejected_total",
            "Total rejected coordinator workload admissions by kind.",
        ),
        &["kind"],
    )
    .expect("register novarocks_coordinator_workload_admission_rejected_total");
    let workload_completed_during_drain = IntCounterVec::new(
        Opts::new(
            "novarocks_coordinator_workload_completed_during_drain_total",
            "Total workloads admitted by the coordinator that completed while draining.",
        ),
        &["kind"],
    )
    .expect("register novarocks_coordinator_workload_completed_during_drain_total");
    let workload_drain_deadline_cancelled = IntCounterVec::new(
        Opts::new(
            "novarocks_coordinator_workload_drain_deadline_cancelled_total",
            "Total workloads admitted by the coordinator cancelled at the drain deadline.",
        ),
        &["kind"],
    )
    .expect("register novarocks_coordinator_workload_drain_deadline_cancelled_total");
    let drain_started_time_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_coordinator_drain_started_time_seconds",
        "Unix timestamp at which coordinator drain began, or zero before drain.",
    ))
    .expect("register novarocks_coordinator_drain_started_time_seconds");
    let drain_deadline_time_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_coordinator_drain_deadline_time_seconds",
        "Unix timestamp at which coordinator drain reaches its deadline, or zero before drain.",
    ))
    .expect("register novarocks_coordinator_drain_deadline_time_seconds");
    let drain_elapsed_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_coordinator_drain_elapsed_seconds",
        "Elapsed time spent draining the coordinator, or zero before drain.",
    ))
    .expect("register novarocks_coordinator_drain_elapsed_seconds");
    for state in [
        CoordinatorServingState::Starting,
        CoordinatorServingState::Ready,
        CoordinatorServingState::Draining,
        CoordinatorServingState::Stopping,
    ] {
        serving_state
            .with_label_values(&[state.as_metric_label()])
            .set((snapshot.serving_state == state) as i64);
    }
    base_ready.set(snapshot.base_ready() as i64);
    for mode in [
        CoordinatorCatalogSourceMode::StaticFile,
        CoordinatorCatalogSourceMode::DevMemory,
    ] {
        catalog_source_mode
            .with_label_values(&[mode.as_metric_label()])
            .set((snapshot.catalog.source_mode == Some(mode)) as i64);
    }
    for (state, value) in [
        ("desired", snapshot.catalog.counts.desired),
        ("ready", snapshot.catalog.counts.ready),
        ("unavailable", snapshot.catalog.counts.unavailable),
    ] {
        catalogs.with_label_values(&[state]).set(value as i64);
    }
    for (kind, active, completed, cancelled) in [
        (
            "statement",
            snapshot.workload.active.statement,
            snapshot.workload.completed_during_drain.statement,
            snapshot.workload.deadline_cancelled.statement,
        ),
        (
            "background",
            snapshot.workload.active.background,
            snapshot.workload.completed_during_drain.background,
            snapshot.workload.deadline_cancelled.background,
        ),
    ] {
        workload_active
            .with_label_values(&[kind])
            .set(active as i64);
        let completed_metric = workload_completed_during_drain.with_label_values(&[kind]);

        completed_metric.inc_by(completed);
        let cancelled_metric = workload_drain_deadline_cancelled.with_label_values(&[kind]);

        cancelled_metric.inc_by(cancelled);
    }
    for (kind, rejected) in [
        ("session", snapshot.workload.rejected_admissions.session),
        ("statement", snapshot.workload.rejected_admissions.statement),
        (
            "background",
            snapshot.workload.rejected_admissions.background,
        ),
    ] {
        let rejected_metric = workload_admission_rejected.with_label_values(&[kind]);

        rejected_metric.inc_by(rejected);
    }
    drain_started_time_seconds.set(
        snapshot
            .drain
            .started_at_unix_ms
            .map_or(0, |millis| (millis / 1_000) as i64),
    );
    drain_deadline_time_seconds.set(
        snapshot
            .drain
            .deadline_unix_ms
            .map_or(0, |millis| (millis / 1_000) as i64),
    );
    drain_elapsed_seconds.set((snapshot.drain.elapsed_ms / 1_000) as i64);
    let result_bytes = IntGaugeVec::new(
        Opts::new(
            "novarocks_coordinator_result_bytes",
            "Result storage and wire references by kind. Replay and response lengths can overlap.",
        ),
        &["kind", "stat"],
    )
    .expect("register coordinator result observations");
    for (index, kind) in ["buffer", "snapshot", "internal", "replay", "response"]
        .into_iter()
        .enumerate()
    {
        let governance = &snapshot.workload.governance;
        for (stat, bytes) in [
            ("current", governance.result_bytes[index]),
            ("peak", governance.peak_result_bytes[index]),
        ] {
            result_bytes
                .with_label_values(&[kind, stat])
                .set(i64::try_from(bytes).unwrap_or(i64::MAX));
        }
    }
    let mut families = Vec::with_capacity(12);
    families.extend(result_bytes.collect());
    families.extend(serving_state.collect());
    families.extend(base_ready.collect());
    families.extend(catalog_source_mode.collect());
    families.extend(catalogs.collect());
    families.extend(workload_active.collect());
    families.extend(workload_admission_rejected.collect());
    families.extend(workload_completed_during_drain.collect());
    families.extend(workload_drain_deadline_cancelled.collect());
    families.extend(drain_started_time_seconds.collect());
    families.extend(drain_deadline_time_seconds.collect());
    families.extend(drain_elapsed_seconds.collect());
    families
}
