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

//! How long a driver's wake-up takes to become work.
//!
//! Three transitions are measured separately: an accepted notification
//! until the driver is on the ready queue, a due deadline until the driver
//! is on the ready queue, and the ready queue until a worker starts the
//! driver. Coalesced wake-ups keep the earliest time; notifications and
//! deadlines that no longer match a parked driver are counted apart.
//! Once on a worker, the driver observes its turn and its actual bounded calls.

use std::time::Duration;

use once_cell::sync::Lazy;
use prometheus::{
    Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts, Registry,
};

pub const DRIVER_DISPATCH_LATENCY_SECONDS: &str = "novarocks_driver_dispatch_latency_seconds";
pub const DRIVER_DISPATCH_STALE_EVENTS: &str = "novarocks_driver_dispatch_stale_events_total";
pub const DRIVER_TURN_DURATION_SECONDS: &str = "novarocks_driver_turn_duration_seconds";
pub const DRIVER_TURN_STEPS: &str = "novarocks_driver_turn_steps";
pub const DRIVER_STEP_DURATION_SECONDS: &str = "novarocks_driver_step_duration_seconds";
pub const DRIVER_READY_ENQUEUES_TOTAL: &str = "novarocks_driver_ready_enqueues_total";

static TURN_METRICS: Lazy<TurnMetrics> = Lazy::new(TurnMetrics::new);

struct TurnMetrics {
    duration: HistogramVec,
    steps: Histogram,
    step_duration: HistogramVec,
}

impl TurnMetrics {
    fn new() -> Self {
        let duration = HistogramVec::new(
            HistogramOpts::new(
                DRIVER_TURN_DURATION_SECONDS,
                "Time spent on the worker from turn entry through its final Work scope segment.",
            )
            .buckets(prometheus::exponential_buckets(1e-6, 4.0, 12).expect("turn buckets")),
            &["end"],
        )
        .expect("construct driver turn duration metrics");
        for end in DriverTurnEnd::ALL {
            duration.with_label_values(&[end.label()]);
        }
        let steps = Histogram::with_opts(
            HistogramOpts::new(
                DRIVER_TURN_STEPS,
                "Actual operator calls and settlement pages in one driver turn.",
            )
            .buckets(vec![
                0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 1024.0, 4096.0,
            ]),
        )
        .expect("construct driver turn steps metrics");
        let step_duration = HistogramVec::new(
            HistogramOpts::new(
                DRIVER_STEP_DURATION_SECONDS,
                "Duration of an operator call, bounded control page, or out-of-scope settlement page.",
            )
            .buckets(prometheus::exponential_buckets(1e-6, 4.0, 12).expect("step buckets")),
            &["kind"],
        )
        .expect("construct driver step duration metrics");
        for kind in DriverStepKind::ALL {
            step_duration.with_label_values(&[kind.label()]);
        }
        Self {
            duration,
            steps,
            step_duration,
        }
    }

    fn record_turn(&self, end: DriverTurnEnd, elapsed: Duration, steps: usize) {
        self.duration
            .with_label_values(&[end.label()])
            .observe(elapsed.as_secs_f64());
        self.steps.observe(steps as f64);
    }

    fn record_step(&self, kind: DriverStepKind, elapsed: Duration) {
        self.step_duration
            .with_label_values(&[kind.label()])
            .observe(elapsed.as_secs_f64());
    }

    fn register(&self, registry: &Registry) -> Result<(), String> {
        registry
            .register(Box::new(self.duration.clone()))
            .map_err(|error| format!("register driver turn duration metrics: {error}"))?;
        registry
            .register(Box::new(self.steps.clone()))
            .map_err(|error| format!("register driver turn steps metrics: {error}"))?;
        registry
            .register(Box::new(self.step_duration.clone()))
            .map_err(|error| format!("register driver step duration metrics: {error}"))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DriverStepKind {
    Operator,
    InlineSettlement,
    SettlementPage,
}

impl DriverStepKind {
    const ALL: [Self; 3] = [Self::Operator, Self::InlineSettlement, Self::SettlementPage];

    const fn label(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::InlineSettlement => "inline_settlement",
            Self::SettlementPage => "settlement_page",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DriverTurnEnd {
    Slice,
    Wait,
    PendingFinish,
    Finished,
    FailureOrCancel,
}

impl DriverTurnEnd {
    const ALL: [Self; 5] = [
        Self::Slice,
        Self::Wait,
        Self::PendingFinish,
        Self::Finished,
        Self::FailureOrCancel,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::Slice => "slice",
            Self::Wait => "wait",
            Self::PendingFinish => "pending_finish",
            Self::Finished => "finished",
            Self::FailureOrCancel => "failure_or_cancel",
        }
    }
}

pub(crate) fn observe_driver_turn(end: DriverTurnEnd, elapsed: Duration, steps: usize) {
    TURN_METRICS.record_turn(end, elapsed, steps);
}

pub(crate) fn observe_driver_step(kind: DriverStepKind, elapsed: Duration) {
    TURN_METRICS.record_step(kind, elapsed);
}

pub fn register_driver_turn_metrics(registry: &Registry) -> Result<(), String> {
    TURN_METRICS.register(registry)
}

static LATENCY: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            DRIVER_DISPATCH_LATENCY_SECONDS,
            "Latency from a driver's wake-up to its ready-queue entry, and from that entry to a worker start.",
        )
        // 1 microsecond to about 4 seconds.
        .buckets(prometheus::exponential_buckets(1e-6, 4.0, 12).expect("dispatch buckets")),
        &["transition"],
    )
    .expect("construct driver dispatch latency metrics")
});

static STALE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            DRIVER_DISPATCH_STALE_EVENTS,
            "Notifications and deadlines that reached no parked driver.",
        ),
        &["kind"],
    )
    .expect("construct driver dispatch stale event metrics")
});

static READY_ENQUEUES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            DRIVER_READY_ENQUEUES_TOTAL,
            "Driver runners inserted into the executor ready queue.",
        ),
        &["cause"],
    )
    .expect("construct driver ready enqueue metrics")
});

static READY_CAUSES: Lazy<[IntCounter; 4]> = Lazy::new(|| {
    ReadyEnqueueCause::ALL.map(|cause| READY_ENQUEUES.with_label_values(&[cause.label()]))
});

/// Why a runner entered the executor's ready queue.
#[derive(Clone, Copy)]
pub(crate) enum ReadyEnqueueCause {
    FirstDispatch,
    Notify,
    DeadlineRecheck,
    Yield,
}

impl ReadyEnqueueCause {
    const ALL: [Self; 4] = [
        Self::FirstDispatch,
        Self::Notify,
        Self::DeadlineRecheck,
        Self::Yield,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::FirstDispatch => "first_dispatch",
            Self::Notify => "notify",
            Self::DeadlineRecheck => "deadline_recheck",
            Self::Yield => "yield",
        }
    }
}

pub(crate) fn observe_ready_enqueue(cause: ReadyEnqueueCause) {
    READY_CAUSES[cause as usize].inc();
}

/// A measured step between a driver's wake-up and its next turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DispatchTransition {
    /// An accepted notification until the driver entered the ready queue.
    WakeToEnqueue,
    /// A due deadline until the driver entered the ready queue.
    DeadlineToEnqueue,
    /// The ready queue until a worker started the driver.
    EnqueueToWorker,
}

impl DispatchTransition {
    const fn label(self) -> &'static str {
        match self {
            Self::WakeToEnqueue => "wake_to_enqueue",
            Self::DeadlineToEnqueue => "deadline_to_enqueue",
            Self::EnqueueToWorker => "enqueue_to_worker",
        }
    }
}

/// A wake-up that reached no parked driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StaleDispatchEvent {
    Notification,
    Deadline,
}

impl StaleDispatchEvent {
    const fn label(self) -> &'static str {
        match self {
            Self::Notification => "notification",
            Self::Deadline => "deadline",
        }
    }
}

pub(crate) fn observe_dispatch(transition: DispatchTransition, elapsed: Duration) {
    LATENCY
        .with_label_values(&[transition.label()])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn observe_stale_dispatch(event: StaleDispatchEvent) {
    STALE.with_label_values(&[event.label()]).inc();
}

pub fn register_driver_dispatch_metrics(registry: &Registry) -> Result<(), String> {
    registry
        .register(Box::new(Lazy::force(&LATENCY).clone()))
        .map_err(|error| format!("register driver dispatch latency metrics: {error}"))?;
    registry
        .register(Box::new(Lazy::force(&STALE).clone()))
        .map_err(|error| format!("register driver dispatch stale event metrics: {error}"))?;
    Lazy::force(&READY_CAUSES);
    registry
        .register(Box::new(Lazy::force(&READY_ENQUEUES).clone()))
        .map_err(|error| format!("register driver ready enqueue metrics: {error}"))
}

#[cfg(test)]
mod tests;
