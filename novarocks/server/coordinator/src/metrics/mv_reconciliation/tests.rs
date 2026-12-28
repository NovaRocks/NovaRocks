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

//! Read the FE registry to check live scrape sampling and event accumulation.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::metrics::CoordinatorMetricsRegistry;
use novarocks_mv::reconciliation::{Metrics, Outcome, Trigger};

fn read(registry: &CoordinatorMetricsRegistry, suffix: &str, labels: &[(&str, &str)]) -> f64 {
    let name = format!("novarocks_mv_reconciliation_{suffix}");
    let families = registry.gather();
    let family = families
        .iter()
        .find(|family| family.get_name() == name)
        .unwrap();
    let metric = family
        .get_metric()
        .iter()
        .find(|metric| {
            metric.get_label().len() == labels.len()
                && metric
                    .get_label()
                    .iter()
                    .all(|label| labels.contains(&(label.get_name(), label.get_value())))
        })
        .unwrap();
    if suffix.ends_with("_total") {
        metric.get_counter().get_value()
    } else {
        metric.get_gauge().get_value()
    }
}

#[test]
fn scrapes_sample_live_candidates_and_never_count_events_or_finish_abandoned_rounds() {
    let registry = CoordinatorMetricsRegistry::new().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let live = count.clone();
    let metrics = registry
        .install_mv_reconciliation(move || live.load(Ordering::Relaxed))
        .unwrap();
    let current = |name| read(&registry, name, &[]);
    let rounds = |trigger, outcome| {
        read(
            &registry,
            "rounds_total",
            &[("trigger", trigger), ("outcome", outcome)],
        )
    };
    assert_eq!(current("last_completed_timestamp_seconds"), 0.0);
    metrics.start();
    metrics.catalog_processed();
    metrics.skipped_view();
    assert_eq!(current("running"), 1.0);
    metrics.finish(
        Trigger::Regular,
        Outcome::Abandoned,
        Duration::from_millis(750),
    );
    assert_eq!(current("last_duration_seconds"), 0.75);
    assert_eq!(current("last_completed_timestamp_seconds"), 0.0);
    assert_eq!(rounds("regular", "abandoned"), 1.0);
    assert_eq!(rounds("regular", "complete"), 0.0);
    assert_eq!(rounds("regular", "partial"), 0.0);
    metrics.start();
    assert_eq!(current("catalogs_processed"), 0.0);
    metrics.catalog_processed();
    metrics.catalog_processed();
    metrics.finish(Trigger::Regular, Outcome::Partial, Duration::from_secs(2));
    assert!(current("last_completed_timestamp_seconds") > 0.0);
    for n in [1, 2, 0] {
        count.store(n, Ordering::Relaxed);
        assert_eq!(current("index_entries"), n as f64);
        assert_eq!(current("running"), 0.0);
        assert_eq!(current("catalogs_processed"), 2.0);
        assert_eq!(current("skipped_views_total"), 1.0);
        assert_eq!(rounds("regular", "partial"), 1.0);
    }
    metrics.start();
    metrics.catalog_retry();
    metrics.finish(Trigger::CatchUp, Outcome::Complete, Duration::from_secs(1));
    assert_eq!(rounds("catch_up", "complete"), 1.0);
    let last = current("last_completed_timestamp_seconds");
    metrics.start();
    metrics.finish(Trigger::CatchUp, Outcome::Abandoned, Duration::from_secs(3));
    assert_eq!(current("last_completed_timestamp_seconds"), last);
    assert_eq!(current("last_duration_seconds"), 3.0);
    assert_eq!(current("catalog_retries_total"), 1.0);
    assert_eq!(rounds("catch_up", "complete"), 1.0);
    assert_eq!(rounds("catch_up", "abandoned"), 1.0);
    let other = CoordinatorMetricsRegistry::new().unwrap();
    other.install_mv_reconciliation(|| 7).unwrap();
    assert_eq!(read(&other, "index_entries", &[]), 7.0);
    assert_eq!(read(&other, "catalog_retries_total", &[]), 0.0);
}
