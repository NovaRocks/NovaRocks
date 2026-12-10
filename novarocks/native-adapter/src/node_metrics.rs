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

mod control_runtime;
mod rpc_transport;

pub use control_runtime::ControlRuntimeMetrics;
pub use rpc_transport::RpcTransportMetrics;

use novarocks_cluster_types::ClusterRole;
use novarocks_memory::observe::PhysicalMemoryReading;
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

fn register_gauge(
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

/// Process-wide memory samples from the installed allocator and OS probes.
pub struct ProcessMemoryMetrics {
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

    pub fn publish(&self, reading: PhysicalMemoryReading) {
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
            (
                "allocated",
                reading
                    .allocator_internals
                    .map(|memory| memory.allocated_bytes),
            ),
            (
                "active",
                reading
                    .allocator_internals
                    .map(|memory| memory.active_bytes),
            ),
            (
                "resident",
                reading
                    .allocator_internals
                    .map(|memory| memory.resident_bytes),
            ),
        ] {
            set_or_remove(&self.allocator, statistic, value);
        }
    }
}
