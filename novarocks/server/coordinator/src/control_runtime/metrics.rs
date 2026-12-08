// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Non-authorizing observations from original owners. A scrape never rebuilds
//! capacity/protocol state from bounded history, drives work, or substitutes an
//! older/zero sample for Busy. Wait counters are the original runtime counters;
//! pending inventory comes directly from original batches and HostMachine.

use super::host::HostRegistry;
use crate::rpc::transport_capacity::RpcTransportCapacity;
use novarocks_control_runtime::{actor_turn::Clock, observation::RuntimeObservation};
use novarocks_control_runtime_core::identity::Tick;
use novarocks_native_adapter::node_metrics::ControlRuntimeMetrics;
use prometheus::{IntGaugeVec, Opts, Registry};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

pub(crate) struct PendingEffectObservation {
    pub(crate) pending: u64,
    pub(crate) claimed_not_handed_off: u64,
    pub(crate) unindexed_inputs: u64,
}
/// Interval aggregate of the original live LogicalActor diagnostic headers.
/// Retirement may reduce these gauges. They prove neither a committed runtime
/// batch nor physical exit and are never consumed by control decisions.
#[derive(Default)]
pub(crate) struct LogicalProcessObservation {
    pub(crate) actors: u64,
    pub(crate) completed_steps: u64,
    pub(crate) last_step_effects: u64,
    pub(crate) total_effects: u64,
    pub(crate) max_step_effects: u64,
    pub(crate) outstanding_actions: u64,
    pub(crate) next_deadline_ns: Option<u64>,
}
#[derive(Clone, Copy)]
pub(crate) struct HostObservation {
    pub(crate) turns: u64,
    pub(crate) units: u64,
    pub(crate) handoffs: u64,
    pub(crate) elapsed_ns: u64,
    pub(crate) maximum_elapsed_ns: u64,
}
/// Only cumulative metadata-turn observations live here. They are never read
/// by admission, dispatch, shutdown readiness, or physical-exit adjudication.
pub(crate) struct CoordinatorHostObservations {
    clock: Arc<dyn Clock>,
    valid: AtomicBool,
    turns: AtomicU64,
    units: AtomicU64,
    handoffs: AtomicU64,
    elapsed: AtomicU64,
    maximum_elapsed: AtomicU64,
}
impl CoordinatorHostObservations {
    pub(crate) fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            valid: AtomicBool::new(true),
            turns: AtomicU64::new(0),
            units: AtomicU64::new(0),
            handoffs: AtomicU64::new(0),
            elapsed: AtomicU64::new(0),
            maximum_elapsed: AtomicU64::new(0),
        }
    }
    pub(crate) fn now(&self) -> Tick {
        self.clock.now()
    }
    fn add(&self, counter: &AtomicU64, amount: u64) {
        if counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |previous| {
                previous.checked_add(amount)
            })
            .is_err()
        {
            self.valid.store(false, Ordering::Release);
        }
    }
    pub(crate) fn host_turn(&self, began: Tick, units: usize, handoffs: usize) {
        let Some(elapsed) = self.clock.now().0.checked_sub(began.0) else {
            self.valid.store(false, Ordering::Release);
            return;
        };
        let (Ok(units), Ok(handoffs)) = (u64::try_from(units), u64::try_from(handoffs)) else {
            self.valid.store(false, Ordering::Release);
            return;
        };
        self.add(&self.turns, 1);
        self.add(&self.units, units);
        self.add(&self.handoffs, handoffs);
        self.add(&self.elapsed, elapsed);
        self.maximum_elapsed.fetch_max(elapsed, Ordering::Relaxed);
    }
    fn sample(&self) -> Option<HostObservation> {
        self.valid.load(Ordering::Acquire).then(|| HostObservation {
            turns: self.turns.load(Ordering::Relaxed),
            units: self.units.load(Ordering::Relaxed),
            handoffs: self.handoffs.load(Ordering::Relaxed),
            elapsed_ns: self.elapsed.load(Ordering::Relaxed),
            maximum_elapsed_ns: self.maximum_elapsed.load(Ordering::Relaxed),
        })
    }
}
pub(crate) struct CoordinatorRuntimeMetrics {
    original: RuntimeObservation,
    host: Arc<CoordinatorHostObservations>,
    owner: std::sync::Weak<HostRegistry>,
    layout: RpcTransportCapacity,
    common: ControlRuntimeMetrics,
    process: IntGaugeVec,
    keyed: IntGaugeVec,
    waits: IntGaugeVec,
    pending: IntGaugeVec,
    host_turns: IntGaugeVec,
    logical: IntGaugeVec,
}
fn gauge(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec, String> {
    let gauge = IntGaugeVec::new(Opts::new(name, help), labels)
        .map_err(|error| format!("construct coordinator control-runtime metric: {error}"))?;
    registry
        .register(Box::new(gauge.clone()))
        .map_err(|error| format!("register coordinator control-runtime metric: {error}"))?;
    Ok(gauge)
}
fn metric_values<const N: usize>(values: [u64; N]) -> Option<[i64; N]> {
    let mut result = [0; N];
    for (index, value) in values.into_iter().enumerate() {
        result[index] = i64::try_from(value).ok()?;
    }
    Some(result)
}
impl CoordinatorRuntimeMetrics {
    pub(crate) fn new(
        registry: &Registry,
        original: RuntimeObservation,
        host: Arc<CoordinatorHostObservations>,
        owner: &Arc<HostRegistry>,
        layout: RpcTransportCapacity,
    ) -> Result<Self, String> {
        Ok(Self {
            original,
            host,
            owner: Arc::downgrade(owner),
            layout,
            common: ControlRuntimeMetrics::register(registry)?,
            process: gauge(
                registry,
                "novarocks_control_runtime_transport_process",
                "Nonblocking original process dimension usage/limits; unavailable samples are omitted.",
                &["dimension", "resource"],
            )?,
            keyed: gauge(
                registry,
                "novarocks_control_runtime_transport_keyed",
                "Original live backend-key dimension usage/limits. Retired keys disappear. Samples are diagnostic intervals and never admission grants.",
                &["backend", "dimension", "resource"],
            )?,
            waits: gauge(
                registry,
                "novarocks_control_runtime_capacity_waits",
                "Original logical wait inventory, registered dimension domains and consumed release hints. A hint never proves capacity is available.",
                &["resource"],
            )?,
            pending: gauge(
                registry,
                "novarocks_control_runtime_pending_effects",
                "Original pending/claimed handoff inventory and unindexed input gap, obtained from canonical runtime routing observations.",
                &["state"],
            )?,
            host_turns: gauge(
                registry,
                "novarocks_control_runtime_host_turns",
                "Cumulative finite metadata host-turn units/handoffs and elapsed observations. Handoff completion is not physical exit.",
                &["resource"],
            )?,
            logical: gauge(
                registry,
                "novarocks_control_runtime_logical",
                "Normal Core-return diagnostics of live original logical actors. Not runtime commit, capacity, or actual-exit proofs. Retirement may reduce sums; an absent deadline is explicit and unavailable samples are omitted.",
                &["resource"],
            )?,
        })
    }
    pub(crate) fn sample(&self) {
        self.process.reset();
        self.keyed.reset();
        self.waits.reset();
        self.pending.reset();
        self.host_turns.reset();
        self.logical.reset();
        self.common.publish_counters(self.original.snapshot());
        let Some(owner) = self.owner.upgrade() else {
            for source in [
                "transport_process",
                "transport_keys",
                "waits",
                "effects",
                "logical",
            ] {
                self.common.publish_availability(source, false);
            }
            return;
        };
        let logical = owner
            .try_logical_observation()
            .ok()
            .flatten()
            .and_then(|sample| {
                let values = metric_values([
                    sample.actors,
                    sample.completed_steps,
                    sample.last_step_effects,
                    sample.total_effects,
                    sample.max_step_effects,
                    sample.outstanding_actions,
                ])?;
                let deadline = sample
                    .next_deadline_ns
                    .map(i64::try_from)
                    .transpose()
                    .ok()?;
                Some((values, deadline))
            });
        self.common
            .publish_availability("logical", logical.is_some());
        if let Some((values, deadline)) = logical {
            for (resource, value) in [
                "actors",
                "core_steps",
                "last_step_effects",
                "emitted_effects",
                "max_step_effects",
                "outstanding_actions",
            ]
            .into_iter()
            .zip(values)
            {
                self.logical.with_label_values(&[resource]).set(value);
            }
            self.logical
                .with_label_values(&["deadline_present"])
                .set(i64::from(deadline.is_some()));
            if let Some(deadline) = deadline {
                self.logical
                    .with_label_values(&["next_deadline_ns"])
                    .set(deadline);
            }
        }
        let (ledger, _runtime) = owner.observation_owners();
        let transport = self.layout.snapshot(ledger).ok().flatten();
        let process = transport
            .as_ref()
            .and_then(|sample| Some((metric_values(sample.used)?, metric_values(sample.limits)?)));
        self.common
            .publish_availability("transport_process", process.is_some());
        if let Some((used, limits)) = process {
            for (index, (used, limit)) in used.into_iter().zip(limits).enumerate() {
                let dimension = (index + 1).to_string();
                self.process
                    .with_label_values(&[&dimension, "used"])
                    .set(used);
                self.process
                    .with_label_values(&[&dimension, "limit"])
                    .set(limit);
            }
        }
        let targets = transport.and_then(|sample| {
            sample
                .targets
                .into_iter()
                .map(|target| {
                    Some((
                        target.backend,
                        metric_values(target.used)?,
                        metric_values(target.limits)?,
                    ))
                })
                .collect::<Option<Vec<_>>>()
        });
        self.common
            .publish_availability("transport_keys", targets.is_some());
        if let Some(targets) = targets {
            for (backend, used, limits) in targets {
                let backend = backend.to_string();
                for (index, (used, limit)) in used.into_iter().zip(limits).enumerate() {
                    let dimension = (index + 7).to_string();
                    self.keyed
                        .with_label_values(&[&backend, &dimension, "used"])
                        .set(used);
                    self.keyed
                        .with_label_values(&[&backend, &dimension, "limit"])
                        .set(limit);
                }
            }
        }
        let waits = ledger
            .try_capacity_waiter_snapshot()
            .ok()
            .flatten()
            .and_then(|sample| {
                metric_values([
                    u64::try_from(sample.logical_waiters).ok()?,
                    u64::try_from(sample.domain_registrations).ok()?,
                    u64::try_from(sample.distinct_domains).ok()?,
                ])
            });
        self.common.publish_availability("waits", waits.is_some());
        if let Some(values) = waits {
            for (resource, value) in ["logical_waits", "domain_registrations", "distinct_domains"]
                .into_iter()
                .zip(values)
            {
                self.waits.with_label_values(&[resource]).set(value);
            }
        }
        if let Some(sample) = self.original.snapshot()
            && let Some(values) = metric_values([
                sample.capacity_wait_registrations,
                sample.capacity_wait_domains_registered,
                sample.capacity_wait_deliveries,
            ])
        {
            for (resource, value) in [
                "logical_registrations_total",
                "domains_registered_total",
                "deliveries_total",
            ]
            .into_iter()
            .zip(values)
            {
                self.waits.with_label_values(&[resource]).set(value);
            }
            self.common.publish_availability("wait_counters", true);
        } else {
            self.common.publish_availability("wait_counters", false);
        }
        let effects = owner
            .try_effect_observation()
            .ok()
            .flatten()
            .and_then(|sample| {
                metric_values([
                    sample.pending,
                    sample.claimed_not_handed_off,
                    sample.unindexed_inputs,
                ])
            });
        self.common
            .publish_availability("effects", effects.is_some());
        if let Some(values) = effects {
            for (state, value) in ["pending", "claimed_not_handed_off", "unindexed_inputs"]
                .into_iter()
                .zip(values)
            {
                self.pending.with_label_values(&[state]).set(value);
            }
        }
        let host = self.host.sample().and_then(|sample| {
            metric_values([
                sample.turns,
                sample.units,
                sample.handoffs,
                sample.elapsed_ns,
                sample.maximum_elapsed_ns,
            ])
        });
        self.common.publish_availability("host", host.is_some());
        if let Some(values) = host {
            for (resource, value) in [
                "turns",
                "units",
                "handoffs",
                "elapsed_ns",
                "maximum_elapsed_ns",
            ]
            .into_iter()
            .zip(values)
            {
                self.host_turns.with_label_values(&[resource]).set(value);
            }
        }
    }
}
