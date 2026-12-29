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

//! Publishes the coordinator's process memory observation on each scrape.

use std::sync::Arc;

use novarocks_memory::observe::PhysicalMemoryReading;
use novarocks_node_management::node_metrics::ProcessMemoryMetrics;
use prometheus::Registry;

/// The process memory sampler installed on the coordinator.
#[derive(Clone)]
pub struct CoordinatorProcessMemoryObservation {
    pub allocator: &'static str,
    pub file_system_cache: Option<novarocks_node_management::node_metrics::CacheObservation>,
    pub sample: Arc<dyn Fn() -> PhysicalMemoryReading + Send + Sync>,
}

pub(super) struct ProcessMemoryGauges {
    observation: CoordinatorProcessMemoryObservation,
    common: ProcessMemoryMetrics,
}

impl ProcessMemoryGauges {
    pub(super) fn register(
        registry: &Registry,
        observation: CoordinatorProcessMemoryObservation,
    ) -> Result<Self, String> {
        let common = ProcessMemoryMetrics::register(registry, observation.allocator)?
            .with_cache(registry, observation.file_system_cache.clone())?;
        Ok(Self {
            observation,
            common,
        })
    }

    pub(super) fn sample(&self) -> (&'static str, PhysicalMemoryReading) {
        (self.observation.allocator, (self.observation.sample)())
    }

    pub(super) fn publish(&self) {
        self.common.publish((self.observation.sample)());
    }
}
