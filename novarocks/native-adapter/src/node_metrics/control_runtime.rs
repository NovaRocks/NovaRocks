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

//! Control-runtime metrics projected from the original owner snapshot.

use novarocks_control_runtime::observation::{CapacityRefusalKind, RuntimeObservationSnapshot};
use novarocks_worker::WorkerRuntimeInputClass as InputClass;
use prometheus::{IntGaugeVec, Registry};

use super::register_gauge;

pub struct ControlRuntimeMetrics {
    inputs: IntGaugeVec,
    ledger: IntGaugeVec,
    refusals: IntGaugeVec,
    available: IntGaugeVec,
}

impl ControlRuntimeMetrics {
    pub fn register(registry: &Registry) -> Result<Self, String> {
        Ok(Self {
            inputs: register_gauge(
                registry,
                "novarocks_control_runtime_inputs",
                "Original input and step diagnostics by class. Timing is in nanoseconds, and handoff timing includes pre-lock waiting. An unavailable timing sample is omitted.",
                &["class", "resource"],
            )?,
            ledger: register_gauge(
                registry,
                "novarocks_control_runtime_ledger",
                "Original control-runtime ledger observations including lock attempts, capacity transactions and scope failures.",
                &["resource"],
            )?,
            refusals: register_gauge(
                registry,
                "novarocks_control_runtime_capacity_refusals",
                "Cumulative original control-runtime capacity refusals by typed category, including ordinary capacity exhaustion.",
                &["reason"],
            )?,
            available: register_gauge(
                registry,
                "novarocks_control_runtime_observation_available",
                "Whether this scrape obtained a representable control-runtime observation from the named source.",
                &["source"],
            )?,
        })
    }

    pub fn publish_counters(&self, snapshot: Option<RuntimeObservationSnapshot>) {
        self.available.reset();
        self.inputs.reset();
        self.ledger.reset();
        self.refusals.reset();
        let counters = snapshot.and_then(counter_values);
        self.publish_availability("counters", counters.is_some());
        if let Some((inputs, ledger, refusals)) = counters {
            for (class, resource, value) in inputs {
                self.inputs.with_label_values(&[class, resource]).set(value);
            }
            for (resource, value) in ledger {
                self.publish_ledger(resource, value);
            }
            for (reason, value) in refusals {
                self.refusals.with_label_values(&[reason]).set(value);
            }
        }
    }

    pub fn publish_availability(&self, source: &str, available: bool) {
        self.available
            .with_label_values(&[source])
            .set(i64::from(available));
    }

    pub(crate) fn publish_ledger(&self, resource: &str, value: i64) {
        self.ledger.with_label_values(&[resource]).set(value);
    }
}

type ScalarValues = Vec<(&'static str, i64)>;
type InputValues = Vec<(&'static str, &'static str, i64)>;
fn counter_values(
    sample: RuntimeObservationSnapshot,
) -> Option<(InputValues, ScalarValues, ScalarValues)> {
    let mut inputs = Vec::new();
    for input in sample.inputs {
        let class = match input.class {
            InputClass::Lifecycle => "lifecycle",
            InputClass::Control => "control",
            InputClass::Ordinary => "ordinary",
            InputClass::Timer => "timer",
        };
        for (resource, value) in [
            ("steps", input.steps),
            ("input_credits_held", input.input_credits_held),
            ("charged_work", input.charged_work),
            ("maximum_step_work", input.maximum_step_work),
            ("panicked_steps", input.panicked_steps),
        ] {
            inputs.push((class, resource, i64::try_from(value).ok()?));
        }
        if let Some(duration) = input.handoff_to_step {
            for (resource, value) in [
                ("handoff_to_step_samples", duration.samples),
                ("handoff_to_step_total_ns", duration.total_ns),
                ("handoff_to_step_maximum_ns", duration.maximum_ns),
            ] {
                inputs.push((class, resource, i64::try_from(value).ok()?));
            }
        }
        if let Some(duration) = input.step_elapsed {
            for (resource, value) in [
                ("step_elapsed_samples", duration.samples),
                ("step_elapsed_total_ns", duration.total_ns),
                ("step_elapsed_maximum_ns", duration.maximum_ns),
            ] {
                inputs.push((class, resource, i64::try_from(value).ok()?));
            }
        }
    }
    let ledger = [
        ("blocking_lock_attempts", sample.ledger.lock_attempts),
        ("contended_locks", sample.ledger.contended_locks),
        ("poisoned_locks", sample.ledger.poisoned_locks),
        ("unavailable_try_locks", sample.ledger.unavailable_try_locks),
        ("capacity_operations", sample.capacity_operations),
        ("scope_failures", sample.scope_failures),
        (
            "invalid_clock_observations",
            sample.invalid_clock_observations,
        ),
    ]
    .into_iter()
    .map(|(key, value)| Some((key, i64::try_from(value).ok()?)))
    .collect::<Option<Vec<_>>>()?;
    // The fixed categories follow the actual Common refusal vocabulary.
    use CapacityRefusalKind as Kind;
    let mut refusals = Vec::new();
    for kind in Kind::ALL {
        let reason = match kind {
            Kind::Exhausted => "exhausted",
            Kind::ScopeClosed => "scope_closed",
            Kind::ScopeStopped => "scope_stopped",
            Kind::ScopeFailed => "scope_failed",
            Kind::GenerationMismatch => "generation_mismatch",
            Kind::IdentityOrArithmetic => "identity_or_arithmetic",
            Kind::WrongOwnerOrState => "wrong_owner_or_state",
            Kind::OwnedStorage => "owned_storage",
        };
        refusals.push((
            reason,
            i64::try_from(sample.capacity_refusals[kind as usize]).ok()?,
        ));
    }
    Some((inputs, ledger, refusals))
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_control_runtime::observation::{
        DurationObservation, InputClassObservation, LedgerContentionObservation,
    };
    use prometheus::proto::MetricType;

    #[test]
    fn common_snapshot_preserves_real_zero_and_omits_missing_duration() {
        let registry = Registry::new();
        let metrics = ControlRuntimeMetrics::register(&registry).unwrap();
        let snapshot = RuntimeObservationSnapshot {
            inputs: InputClass::ALL.map(|class| InputClassObservation {
                class,
                steps: 0,
                input_credits_held: 0,
                handoff_to_step: None,
                step_elapsed: (class == InputClass::Ordinary).then_some(DurationObservation {
                    samples: 1,
                    total_ns: 0,
                    maximum_ns: 0,
                }),
                charged_work: 0,
                maximum_step_work: 0,
                panicked_steps: 0,
            }),
            ledger: LedgerContentionObservation::default(),
            capacity_operations: 0,
            capacity_wait_registrations: 0,
            capacity_wait_domains_registered: 0,
            capacity_wait_deliveries: 0,
            capacity_refusals: [0; CapacityRefusalKind::ALL.len()],
            scope_failures: 0,
            invalid_clock_observations: 0,
        };
        metrics.publish_counters(Some(snapshot));
        let families = registry.gather();
        assert_eq!(families.len(), 4);
        assert!(
            families
                .iter()
                .all(|family| family.get_field_type() == MetricType::GAUGE)
        );
        let inputs = families
            .iter()
            .find(|family| family.get_name() == "novarocks_control_runtime_inputs")
            .unwrap();
        let samples: Vec<_> = inputs
            .get_metric()
            .iter()
            .map(|sample| {
                let labels: std::collections::BTreeMap<_, _> = sample
                    .get_label()
                    .iter()
                    .map(|label| (label.get_name(), label.get_value()))
                    .collect();
                (
                    labels["class"],
                    labels["resource"],
                    sample.get_gauge().get_value(),
                )
            })
            .collect();
        assert!(samples.contains(&("ordinary", "step_elapsed_maximum_ns", 0.0)));
        assert!(samples.contains(&("lifecycle", "input_credits_held", 0.0)));
        assert!(
            !samples
                .iter()
                .any(|(_, resource, _)| resource.starts_with("handoff_to_step"))
        );
        assert!(!samples.iter().any(|(class, resource, _)| {
            *class == "lifecycle" && resource.starts_with("step_elapsed")
        }));

        metrics.publish_counters(None);
        let [available] = registry.gather().try_into().unwrap();
        assert_eq!(
            available.get_name(),
            "novarocks_control_runtime_observation_available"
        );
        assert_eq!(available.get_metric()[0].get_gauge().get_value(), 0.0);
    }
}
