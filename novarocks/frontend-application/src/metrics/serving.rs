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

use crate::workload_lifecycle::{FrontendCatalogSourceMode, FrontendServingSnapshot};
use novarocks_query_application::serving_admission::FrontendServingState;

/// Projects all serving metrics from the observations owned by this scrape.
pub(super) fn serving_families(
    snapshot: FrontendServingSnapshot,
    island_ready: bool,
    compatible_eligible_backends: usize,
) -> Vec<MetricFamily> {
    let serving_state = IntGaugeVec::new(
        Opts::new(
            "novarocks_frontend_serving_state",
            "Frontend serving lifecycle state as a one-hot gauge.",
        ),
        &["state"],
    )
    .expect("register novarocks_frontend_serving_state");
    let base_ready = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_base_ready",
        "Whether this Frontend currently admits base workloads.",
    ))
    .expect("register novarocks_frontend_base_ready");
    let island_ready_gauge = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_island_ready",
        "Whether this Frontend is base-ready and has at least one compatible eligible Backend.",
    ))
    .expect("register novarocks_frontend_island_ready");
    let compatible_eligible_backends_gauge = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_compatible_eligible_backends",
        "Number of compatible eligible Backends in this Frontend compatibility island.",
    ))
    .expect("register novarocks_frontend_compatible_eligible_backends");
    let catalog_source_mode = IntGaugeVec::new(
        Opts::new(
            "novarocks_frontend_catalog_source_mode",
            "Selected catalog desired-state source mode as a one-hot gauge.",
        ),
        &["mode"],
    )
    .expect("register novarocks_frontend_catalog_source_mode");
    let catalogs = IntGaugeVec::new(
        Opts::new(
            "novarocks_frontend_catalogs",
            "Catalog bootstrap aggregate counts by sanitized state.",
        ),
        &["state"],
    )
    .expect("register novarocks_frontend_catalogs");
    let workload_active = IntGaugeVec::new(
        Opts::new(
            "novarocks_frontend_workload_active",
            "Active admitted Frontend workloads by kind.",
        ),
        &["kind"],
    )
    .expect("register novarocks_frontend_workload_active");
    let workload_admission_rejected = IntCounterVec::new(
        Opts::new(
            "novarocks_frontend_workload_admission_rejected_total",
            "Total rejected Frontend workload admissions by kind.",
        ),
        &["kind"],
    )
    .expect("register novarocks_frontend_workload_admission_rejected_total");
    let workload_completed_during_drain = IntCounterVec::new(
        Opts::new(
            "novarocks_frontend_workload_completed_during_drain_total",
            "Total admitted Frontend workloads that completed while draining.",
        ),
        &["kind"],
    )
    .expect("register novarocks_frontend_workload_completed_during_drain_total");
    let workload_drain_deadline_cancelled = IntCounterVec::new(
        Opts::new(
            "novarocks_frontend_workload_drain_deadline_cancelled_total",
            "Total admitted Frontend workloads cancelled at the drain deadline.",
        ),
        &["kind"],
    )
    .expect("register novarocks_frontend_workload_drain_deadline_cancelled_total");
    let drain_started_time_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_drain_started_time_seconds",
        "Unix timestamp at which Frontend drain began, or zero before drain.",
    ))
    .expect("register novarocks_frontend_drain_started_time_seconds");
    let drain_deadline_time_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_drain_deadline_time_seconds",
        "Unix timestamp at which Frontend drain reaches its deadline, or zero before drain.",
    ))
    .expect("register novarocks_frontend_drain_deadline_time_seconds");
    let drain_elapsed_seconds = IntGauge::with_opts(Opts::new(
        "novarocks_frontend_drain_elapsed_seconds",
        "Elapsed time spent draining this Frontend, or zero before drain.",
    ))
    .expect("register novarocks_frontend_drain_elapsed_seconds");
    for state in [
        FrontendServingState::Starting,
        FrontendServingState::Ready,
        FrontendServingState::Draining,
        FrontendServingState::Stopping,
    ] {
        serving_state
            .with_label_values(&[state.as_metric_label()])
            .set((snapshot.serving_state == state) as i64);
    }
    base_ready.set(snapshot.base_ready() as i64);
    for mode in [
        FrontendCatalogSourceMode::StaticFile,
        FrontendCatalogSourceMode::DevMemory,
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
    island_ready_gauge.set(island_ready as i64);
    compatible_eligible_backends_gauge.set(compatible_eligible_backends as i64);
    let mut families = Vec::with_capacity(13);
    families.extend(serving_state.collect());
    families.extend(base_ready.collect());
    families.extend(island_ready_gauge.collect());
    families.extend(compatible_eligible_backends_gauge.collect());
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
