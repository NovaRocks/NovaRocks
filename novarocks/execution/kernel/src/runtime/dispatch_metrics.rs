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
use prometheus::{Histogram, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry};

pub const DRIVER_DISPATCH_LATENCY_SECONDS: &str = "novarocks_driver_dispatch_latency_seconds";
pub const DRIVER_DISPATCH_STALE_EVENTS: &str = "novarocks_driver_dispatch_stale_events_total";
pub const DRIVER_TURN_DURATION_SECONDS: &str = "novarocks_driver_turn_duration_seconds";
pub const DRIVER_TURN_STEPS: &str = "novarocks_driver_turn_steps";
pub const DRIVER_STEP_DURATION_SECONDS: &str = "novarocks_driver_step_duration_seconds";

static TURN_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    let histogram = HistogramVec::new(
        HistogramOpts::new(
            DRIVER_TURN_DURATION_SECONDS,
            "Time spent on the worker in a driver turn.",
        )
        .buckets(prometheus::exponential_buckets(1e-6, 4.0, 12).expect("turn buckets")),
        &["end"],
    )
    .expect("construct driver turn duration metrics");
    for end in DriverTurnEnd::ALL {
        histogram.with_label_values(&[end.label()]);
    }
    histogram
});

static TURN_STEPS: Lazy<Histogram> = Lazy::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            DRIVER_TURN_STEPS,
            "Actual bounded calls in one driver turn.",
        )
        .buckets(vec![
            0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 1024.0, 4096.0,
        ]),
    )
    .expect("construct driver turn steps metrics")
});

static STEP_DURATION: Lazy<Histogram> = Lazy::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            DRIVER_STEP_DURATION_SECONDS,
            "Duration of an actual driver data call or bounded control page.",
        )
        .buckets(prometheus::exponential_buckets(1e-6, 4.0, 12).expect("step buckets")),
    )
    .expect("construct driver step duration metrics")
});

#[derive(Clone, Copy)]
pub(crate) enum DriverTurnEnd {
    Slice,
    Funding,
    Wait,
    PendingFinish,
    Finished,
    FailureOrCancel,
}

impl DriverTurnEnd {
    const ALL: [Self; 6] = [
        Self::Slice,
        Self::Funding,
        Self::Wait,
        Self::PendingFinish,
        Self::Finished,
        Self::FailureOrCancel,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::Slice => "slice",
            Self::Funding => "funding",
            Self::Wait => "wait",
            Self::PendingFinish => "pending_finish",
            Self::Finished => "finished",
            Self::FailureOrCancel => "failure_or_cancel",
        }
    }
}

pub(crate) fn observe_driver_turn(end: DriverTurnEnd, elapsed: Duration, steps: usize) {
    TURN_DURATION
        .with_label_values(&[end.label()])
        .observe(elapsed.as_secs_f64());
    TURN_STEPS.observe(steps as f64);
}

pub(crate) fn observe_driver_step(elapsed: Duration) {
    STEP_DURATION.observe(elapsed.as_secs_f64());
}

pub fn register_driver_turn_metrics(registry: &Registry) -> Result<(), String> {
    registry
        .register(Box::new(Lazy::force(&TURN_DURATION).clone()))
        .map_err(|error| format!("register driver turn duration metrics: {error}"))?;
    registry
        .register(Box::new(Lazy::force(&TURN_STEPS).clone()))
        .map_err(|error| format!("register driver turn steps metrics: {error}"))?;
    registry
        .register(Box::new(Lazy::force(&STEP_DURATION).clone()))
        .map_err(|error| format!("register driver step duration metrics: {error}"))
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
        .map_err(|error| format!("register driver dispatch stale event metrics: {error}"))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn sample_count(registry: &Registry, transition: &str) -> u64 {
        registry
            .gather()
            .iter()
            .find(|family| family.get_name() == DRIVER_DISPATCH_LATENCY_SECONDS)
            .and_then(|family| {
                family.get_metric().iter().find(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_value() == transition)
                })
            })
            .map_or(0, |metric| metric.get_histogram().get_sample_count())
    }

    #[test]
    fn each_transition_is_observed_under_its_own_label() {
        let registry = Registry::new();
        register_driver_dispatch_metrics(&registry).expect("register");
        let before = sample_count(&registry, "deadline_to_enqueue");
        observe_dispatch(
            DispatchTransition::DeadlineToEnqueue,
            Duration::from_micros(30),
        );
        assert_eq!(sample_count(&registry, "deadline_to_enqueue"), before + 1);
    }
    #[test]
    fn turn_exits_steps_and_call_duration_are_exposed_separately() {
        let registry = Registry::new();
        register_driver_turn_metrics(&registry).expect("register");
        let count = |family, label: Option<&str>| {
            registry
                .gather()
                .iter()
                .find(|metric| metric.get_name() == family)
                .unwrap()
                .get_metric()
                .iter()
                .find(|metric| match label {
                    Some(end) => metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_value() == end),
                    None => metric.get_label().is_empty(),
                })
                .unwrap()
                .get_histogram()
                .get_sample_count()
        };
        let waiting = count(DRIVER_TURN_DURATION_SECONDS, Some("wait"));
        let turns = count(DRIVER_TURN_STEPS, None);
        let calls = count(DRIVER_STEP_DURATION_SECONDS, None);
        observe_driver_turn(DriverTurnEnd::Wait, Duration::from_micros(50), 0);
        observe_driver_step(Duration::from_micros(19));
        assert!(count(DRIVER_TURN_DURATION_SECONDS, Some("wait")) > waiting);
        assert!(count(DRIVER_TURN_STEPS, None) > turns);
        assert!(count(DRIVER_STEP_DURATION_SECONDS, None) > calls);
        for end in DriverTurnEnd::ALL {
            let _ = count(DRIVER_TURN_DURATION_SECONDS, Some(end.label()));
        }
    }
}
