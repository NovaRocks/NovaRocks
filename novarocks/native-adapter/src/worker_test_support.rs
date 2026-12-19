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

use std::sync::Arc;
/// The process memory observation a test backend reports: it has no probed
/// cgroup or allocator of its own, so every physical source stays unknown and
/// nothing is exported as zero.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_process_memory() -> crate::worker_metrics::ProcessMemoryObservation {
    crate::worker_metrics::ProcessMemoryObservation {
        pressure: None,
        memory_pool: None,
        file_cache: Arc::new(|| crate::worker_metrics::FileCacheSnapshot::Disabled),
        allocator: "test",
        allocator_settings: Vec::new(),
        visible_memory: None,
        sample: Arc::new(|| {
            (
                novarocks_memory::attribution::readout::AttributionSnapshot::default(),
                novarocks_memory::observe::PhysicalMemoryReading::default(),
            )
        }),
    }
}
