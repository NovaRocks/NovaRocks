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

//! Worker traffic metrics. The role registers these collectors once.
use novarocks_rpc_transport::metrics::RpcTransportMetrics;
use once_cell::sync::Lazy;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry};
use std::sync::atomic::{AtomicU64, Ordering};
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
pub fn backend_rpc_transport_observer()
-> std::sync::Arc<dyn novarocks_rpc_transport::rpc_lane::RpcTransportObserver> {
    RPC_TRANSPORT.clone()
}

static DATA_JOBS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "novarocks_rpc_data_jobs",
            "Submitted data jobs which still own a blocking position.",
        ),
        &["method"],
    )
    .expect("data job gauge")
});
static DATA_JOB_EVENTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "novarocks_rpc_data_job_events_total",
            "Data job exits and refusals by method.",
        ),
        &["method", "event"],
    )
    .expect("data job events")
});

pub(crate) fn data_job_event(method: &'static str, event: &'static str) {
    DATA_JOB_EVENTS.with_label_values(&[method, event]).inc();
}

pub(crate) fn data_job_change(method: &'static str, delta: i64) {
    DATA_JOBS.with_label_values(&[method]).add(delta);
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

pub fn rpc_blocking_queue_wait(method: &'static str, duration: std::time::Duration) {
    BACKEND_RPC_BLOCKING_QUEUE_WAIT
        .with_label_values(&[method])
        .observe(duration.as_secs_f64());
}

pub fn rpc_async_first_poll_lag(class: &'static str, duration: std::time::Duration) {
    BACKEND_RPC_ASYNC_FIRST_POLL_LAG
        .with_label_values(&[class])
        .observe(duration.as_secs_f64());
}

pub fn register(registry: &Registry) -> Result<(), String> {
    RPC_TRANSPORT.register(registry)?;
    for source in ["native_ingress", "exchange_slot", "memory_charge"] {
        let _ = BACKEND_SATURATION_SOURCE_AVAILABLE.get_metric_with_label_values(&[source]);
    }
    let collectors: [Box<dyn prometheus::core::Collector>; 16] = [
        Box::new(Lazy::force(&BACKEND_RPC_AUTHENTICATION_FAILURES).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_TLS_FAILURES).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_SLOTS).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_WAIT_OLDEST_SINCE).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_LAST_PROGRESS).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_REJECTIONS).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_WAIT_MICROSECONDS).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_REQUEST_BYTES).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_INGRESS_FRAME_LIMIT_BYTES).clone()),
        Box::new(Lazy::force(&BACKEND_RPC_RESPONSE_BACKINGS).clone()),
        Box::new(Lazy::force(&DATA_JOBS).clone()),
        Box::new(Lazy::force(&DATA_JOB_EVENTS).clone()),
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
    Ok(())
}

#[cfg(test)]
pub(crate) fn render_metrics(registry: &Registry) -> Result<String, String> {
    use prometheus::Encoder;
    let mut data = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&registry.gather(), &mut data)
        .map_err(|e| e.to_string())?;
    String::from_utf8(data).map_err(|e| e.to_string())
}
