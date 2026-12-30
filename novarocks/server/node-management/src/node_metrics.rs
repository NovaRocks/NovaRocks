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

//! Metric schemas and value projections shared by the coordinator and worker.

use novarocks_cluster_types::ClusterRole;
use novarocks_memory::observe::{AllocatorSample, PhysicalMemoryReading};
use prometheus::{IntGaugeVec, Opts, Registry};

pub fn register_node_info(registry: &Registry, role: ClusterRole) -> Result<(), String> {
    let gauge = register_gauge(
        registry,
        "novarocks_node_info",
        "The deployment role served by this scrape target; the value is always 1.",
        &["role"],
    )?;
    let label = match role {
        ClusterRole::Coordinator => "coordinator",
        ClusterRole::Worker => "worker",
    };
    gauge.with_label_values(&[label]).set(1);
    Ok(())
}

pub fn register_gauge(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec, String> {
    let gauge = IntGaugeVec::new(Opts::new(name, help), labels)
        .map_err(|error| format!("construct {name}: {error}"))?;
    registry
        .register(Box::new(gauge.clone()))
        .map_err(|error| format!("register {name}: {error}"))?;
    Ok(gauge)
}

/// The composition root supplies samples, without exposing filesystem
/// credentials or connector-specific types to the management listener.
pub type CacheObservation = std::sync::Arc<dyn Fn(&FileSystemCacheMetrics) + Send + Sync>;

pub struct FileSystemCacheMetrics {
    shared: IntGaugeVec,
    operations: IntGaugeVec,
    bytes: IntGaugeVec,
}

impl FileSystemCacheMetrics {
    fn register(registry: &Registry) -> Result<Self, String> {
        Ok(Self {
            shared: register_gauge(
                registry,
                "novarocks_file_system_cache_manager",
                "Shared manager samples. Capacity, retained and expanding are bytes. Evictions count entries.",
                &["manager", "statistic"],
            )?,
            operations: register_gauge(
                registry,
                "novarocks_file_system_cache_operations",
                "Cumulative file system cache operations by outcome.",
                &["manager", "catalog", "outcome"],
            )?,
            bytes: register_gauge(
                registry,
                "novarocks_file_system_cache_bytes",
                "Cumulative file system cache bytes by source or destination.",
                &["manager", "catalog", "kind"],
            )?,
        })
    }

    pub fn manager(&self, name: &str, values: &[(&str, u64)]) {
        for &(statistic, value) in values {
            self.shared
                .with_label_values(&[name, statistic])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        }
    }

    pub fn catalog(
        &self,
        name: &str,
        catalog: &str,
        operations: &[(&str, u64)],
        bytes: &[(&str, u64)],
    ) {
        for (gauge, values) in [(&self.operations, operations), (&self.bytes, bytes)] {
            for &(kind, value) in values {
                gauge
                    .with_label_values(&[name, catalog, kind])
                    .set(i64::try_from(value).unwrap_or(i64::MAX));
            }
        }
    }
}

/// Process-wide memory samples from the installed allocator and OS probes.
pub struct ProcessMemoryMetrics {
    cache: Option<(FileSystemCacheMetrics, CacheObservation)>,
    physical: IntGaugeVec,
    allocator: IntGaugeVec,
}

impl ProcessMemoryMetrics {
    pub fn register(registry: &Registry, allocator: &str) -> Result<Self, String> {
        register_gauge(
            registry,
            "novarocks_process_allocator_info",
            "The allocator serving this process; the value is always 1.",
            &["allocator"],
        )?
        .with_label_values(&[allocator])
        .set(1);
        Ok(Self {
            cache: None,
            physical: register_gauge(
                registry,
                "novarocks_process_physical_memory_bytes",
                "Physical memory in bytes as reported by the operating system. Sources may overlap. An unavailable source is omitted.",
                &["source"],
            )?,
            allocator: register_gauge(
                registry,
                "novarocks_process_allocator_memory_bytes",
                "Memory statistics in bytes reported by the process allocator. Statistics may overlap. An unavailable statistic is omitted.",
                &["statistic"],
            )?,
        })
    }

    pub fn with_cache(
        mut self,
        registry: &Registry,
        observation: Option<CacheObservation>,
    ) -> Result<Self, String> {
        if let Some(observation) = observation {
            self.cache = Some((FileSystemCacheMetrics::register(registry)?, observation));
        }
        Ok(self)
    }

    pub fn publish(&self, reading: PhysicalMemoryReading) {
        let stats = reading.allocator_internals;
        self.publish_sources(
            reading,
            [
                stats.map(|value| value.allocated_bytes),
                stats.map(|value| value.active_bytes),
                stats.map(|value| value.resident_bytes),
            ],
        );
    }

    /// Worker scrapes sample the OS independently. Never substitute allocator
    /// readings from the scrape for a missing supervisor sample or statistic.
    pub fn publish_worker(&self, reading: PhysicalMemoryReading, sample: Option<&AllocatorSample>) {
        self.publish_sources(
            reading,
            [
                sample.and_then(AllocatorSample::allocated_bytes),
                sample.and_then(AllocatorSample::active_bytes),
                sample.and_then(AllocatorSample::resident_bytes),
            ],
        );
    }

    fn publish_sources(
        &self,
        reading: PhysicalMemoryReading,
        [allocated, active, resident]: [Option<u64>; 3],
    ) {
        if let Some((metrics, sample)) = &self.cache {
            sample(metrics);
        }
        let set_or_remove = |gauge: &IntGaugeVec, label: &str, value: Option<u64>| match value {
            Some(bytes) => gauge
                .with_label_values(&[label])
                .set(i64::try_from(bytes).unwrap_or(i64::MAX)),
            None => {
                let _ = gauge.remove_label_values(&[label]);
            }
        };
        for (source, value) in [
            ("cgroup_anonymous", reading.cgroup_anonymous_bytes),
            ("process_resident", reading.process_resident_bytes),
        ] {
            set_or_remove(&self.physical, source, value);
        }
        for (statistic, value) in [
            ("allocated", allocated),
            ("active", active),
            ("resident", resident),
        ] {
            set_or_remove(&self.allocator, statistic, value);
        }
    }
}

#[cfg(test)]
#[test]
fn worker_allocator_removes_only_the_unavailable_statistics() {
    use novarocks_memory::observe::{AllocatorUnavailable, JemallocStats};
    use prometheus::core::Collector;

    let metrics = ProcessMemoryMetrics::register(&Registry::new(), "jemalloc").unwrap();
    let mut sample = AllocatorSample {
        sampled_at: std::time::SystemTime::UNIX_EPOCH,
        stats: Ok(JemallocStats {
            epoch: 7,
            allocated_bytes: Ok(12),
            active_bytes: Ok(20),
            resident_bytes: Ok(30),
        }),
    };
    metrics.publish_worker(PhysicalMemoryReading::default(), Some(&sample));
    assert_eq!(metrics.allocator.collect()[0].get_metric().len(), 3);
    sample.stats.as_mut().unwrap().active_bytes = Err("active".into());
    metrics.publish_worker(PhysicalMemoryReading::default(), Some(&sample));
    assert_eq!(metrics.allocator.collect()[0].get_metric().len(), 2);
    assert_eq!(
        metrics.allocator.with_label_values(&["allocated"]).get(),
        12
    );
    assert_eq!(metrics.allocator.with_label_values(&["resident"]).get(), 30);
    sample.stats = Err(AllocatorUnavailable::JemallocRefreshFailed("epoch".into()));
    metrics.publish_worker(PhysicalMemoryReading::default(), Some(&sample));
    assert!(
        metrics
            .allocator
            .collect()
            .iter()
            .all(|family| family.get_metric().is_empty())
    );
}
