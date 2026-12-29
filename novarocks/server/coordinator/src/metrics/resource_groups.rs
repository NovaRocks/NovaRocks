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

//! One scrape of configured instances. No dynamic labels survive the scrape.
use novarocks_query::{
    worker_snapshot::CoordinatorNodeIdentity, workload_lifecycle::resource_group_id,
};
use novarocks_query_admission::{ExportedGroup, SchedulingPolicy};
use prometheus::{GaugeVec, IntCounterVec, Opts, core::Collector, proto::MetricFamily};

pub(super) fn families(
    coordinator: &CoordinatorNodeIdentity,
    groups: Vec<ExportedGroup>,
) -> Vec<MetricFamily> {
    if groups.is_empty() {
        return Vec::new();
    }
    let opts = |suffix: &str, help: &str| {
        Opts::new(
            format!("novarocks_coordinator_resource_group_{suffix}"),
            help,
        )
    };
    let starts = IntCounterVec::new(
        opts(
            "started_queries_total",
            "Statements granted in this group and its descendants.",
        ),
        &["group_id"],
    )
    .unwrap();
    let policies = GaugeVec::new(
        opts("scheduling_policy_info", "Effective scheduling policy."),
        &["group_id", "policy"],
    )
    .unwrap();
    let mut gauges = std::collections::BTreeMap::new();
    for group in groups {
        let g = group.stats;
        let q = g.quota;
        let key = resource_group_id(coordinator.process_id(), g.index);
        starts.with_label_values(&[key.as_str()]).inc_by(g.started);
        let policy = match g.policy {
            SchedulingPolicy::Fair => "fair",
            SchedulingPolicy::Weighted => "weighted",
            SchedulingPolicy::WeightedFair => "weighted_fair",
            SchedulingPolicy::QueryPriority => "query_priority",
        };
        policies.with_label_values(&[key.as_str(), policy]).set(1.);
        let mut set = |name: &'static str, help: &str, value: f64| {
            gauges
                .entry(name)
                .or_insert_with(|| GaugeVec::new(opts(name, help), &["group_id"]).unwrap())
                .with_label_values(&[key.as_str()])
                .set(value);
        };
        set(
            "scheduling_weight",
            "Effective scheduling weight.",
            g.weight as f64,
        );
        set(
            "running_queries",
            "Occupied running positions.",
            q.running as f64,
        );
        set(
            "queued_queries",
            "Occupied waiting positions.",
            q.queued as f64,
        );
        set(
            "waiting_queued_queries",
            "Waiting queries under runnable children, or the leaf queue.",
            group.waiting as f64,
        );
        set(
            "soft_concurrency_limit",
            "Soft concurrency limit.",
            g.soft_concurrency as f64,
        );
        set(
            "hard_concurrency_limit",
            "Hard concurrency limit.",
            q.hard_concurrency as f64,
        );
        set(
            "max_queued_queries",
            "Maximum queued statements.",
            g.max_queued as f64,
        );
        if let Some(bytes) = g.limit {
            set(
                "memory_usage_bytes",
                "Applied current query memory in bytes.",
                g.bytes as f64,
            );
            set(
                "soft_memory_limit_bytes",
                "Current soft memory limit in bytes.",
                bytes as f64,
            );
        }
        set(
            "cpu_usage_milliseconds",
            "Outstanding CPU usage in milliseconds.",
            q.spent_cpu_ms as f64,
        );
        set(
            "physical_input_data_usage_bytes",
            "Outstanding physical input in bytes.",
            q.spent_bytes as f64,
        );
        if let (Some(soft), Some(hard), Some(rate)) = (q.soft_cpu_ms, q.hard_cpu_ms, q.cpu_rate) {
            set(
                "soft_cpu_limit_milliseconds",
                "Soft CPU limit in milliseconds.",
                soft as f64,
            );
            set(
                "hard_cpu_limit_milliseconds",
                "Hard CPU limit in milliseconds.",
                hard as f64,
            );
            set(
                "cpu_quota_generation_milliseconds_per_second",
                "CPU recovery in milliseconds per second.",
                rate as f64,
            );
        }
        if let (Some(hard), Some(rate)) = (q.hard_bytes, q.scan_rate) {
            set(
                "hard_physical_data_scan_limit_bytes",
                "Physical scan limit in bytes.",
                hard as f64,
            );
            set(
                "physical_data_scan_quota_generation_bytes_per_second",
                "Scan recovery in bytes per second.",
                rate as f64,
            );
        }
    }
    let mut families = starts.collect();
    families.extend(policies.collect());
    for metric in gauges.values() {
        families.extend(metric.collect());
    }
    families
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query_admission::{GroupStats, QuotaGroup};

    #[test]
    fn counters_and_policy_are_per_scrape_and_per_incarnation() {
        let render = |process: &str| {
            let coordinator = CoordinatorNodeIdentity::new("fe".into(), process.parse().unwrap());
            let stats = GroupStats {
                index: 0,
                quota: QuotaGroup {
                    running: 0,
                    queued: 0,
                    hard_concurrency: 10,
                    effective_concurrency: 10,
                    cpu_blocked: false,
                    scan_blocked: false,
                    concurrency_full: false,
                    spent_cpu_ms: 0,
                    spent_bytes: 0,
                    soft_cpu_ms: None,
                    hard_cpu_ms: None,
                    hard_bytes: None,
                    cpu_rate: None,
                    scan_rate: None,
                },
                started: 2,
                soft_concurrency: 10,
                max_queued: 3,
                policy: SchedulingPolicy::QueryPriority,
                weight: 1,
                bytes: 0,
                limit: Some(24),
                relief: None,
            };
            let families = families(&coordinator, vec![ExportedGroup { stats, waiting: 0 }]);
            let text = prometheus::TextEncoder::new()
                .encode_to_string(&families)
                .unwrap();
            let id = resource_group_id(coordinator.process_id(), 0);
            assert!(text.contains(&format!("started_queries_total{{group_id=\"{id}\"}} 2")));
            assert!(text.contains("policy=\"query_priority\""));
            assert!(!text.contains(process));
            assert!(!text.contains("hard_cpu_limit"));
            id
        };
        let first = "018f33c0-9200-7000-8000-000000000001";
        assert_eq!(render(first), render(first));
        assert_ne!(
            render(first),
            render("018f33c0-9200-7000-8000-000000000002")
        );
    }
}
