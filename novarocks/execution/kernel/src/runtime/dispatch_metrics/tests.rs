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
    let metrics = TurnMetrics::new();
    metrics.register(&registry).expect("register");
    let elapsed = Duration::from_micros(50);

    metrics.record_turn(DriverTurnEnd::Wait, elapsed, 0);
    let families = registry.gather();
    let hist = |name, label: Option<(&str, &str)>| {
        families
            .iter()
            .find(|family| family.get_name() == name)
            .unwrap()
            .get_metric()
            .iter()
            .find(|metric| match label {
                Some((name, value)) => metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == name && label.get_value() == value),
                None => metric.get_label().is_empty(),
            })
            .unwrap()
            .get_histogram()
    };
    let turns = hist(DRIVER_TURN_STEPS, None);
    assert_eq!(turns.get_sample_count(), 1);
    assert_eq!(turns.get_bucket()[0].get_cumulative_count(), 1);
    assert_eq!(
        hist(
            DRIVER_STEP_DURATION_SECONDS,
            Some(("kind", "settlement_page"))
        )
        .get_sample_count(),
        0,
    );
    assert_eq!(
        hist(DRIVER_TURN_DURATION_SECONDS, Some(("end", "wait"))).get_sample_count(),
        1,
    );
    assert_eq!(
        families
            .iter()
            .find(|family| family.get_name() == DRIVER_TURN_DURATION_SECONDS)
            .unwrap()
            .get_metric()
            .len(),
        DriverTurnEnd::ALL.len(),
    );
    for end in DriverTurnEnd::ALL {
        let _ = hist(DRIVER_TURN_DURATION_SECONDS, Some(("end", end.label())));
    }

    metrics.record_step(DriverStepKind::Operator, elapsed);
    metrics.record_step(DriverStepKind::SettlementPage, elapsed);
    metrics.record_step(DriverStepKind::InlineSettlement, elapsed);
    metrics.record_step(DriverStepKind::SettlementPage, elapsed);
    metrics.record_turn(DriverTurnEnd::Slice, elapsed, 4);
    assert_eq!(metrics.steps.get_sample_count(), 2);
    assert_eq!(metrics.steps.get_sample_sum(), 4.0);
    for (kind, count) in [
        ("operator", 1),
        ("inline_settlement", 1),
        ("settlement_page", 2),
    ] {
        assert_eq!(
            metrics
                .step_duration
                .with_label_values(&[kind])
                .get_sample_count(),
            count,
        );
    }
}
