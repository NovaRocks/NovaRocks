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

use std::num::NonZeroU64;
use std::sync::Arc;

use novarocks_fs::{FileCache, FileCacheScope};
use novarocks_memory::{CoverageGap, LaneShards, protection::WorkerMemoryLayout};
use novarocks_native_adapter::worker_metrics::FileCacheSnapshot;

struct CacheScope(LaneShards);

impl FileCacheScope for CacheScope {
    fn run(&self, step: &mut dyn FnMut()) {
        self.0.run_service(step);
    }
}

/// The worker owns one observation for the entire cache lifetime. Physical
/// memory sampling reads these lanes directly without taking the index lock.
pub(super) struct WorkerFileCache {
    pub(super) cache: Arc<FileCache>,
    budget: NonZeroU64,
    lanes: LaneShards,
}

impl WorkerFileCache {
    pub(super) fn pressure_lanes(&self) -> LaneShards {
        self.lanes.clone()
    }

    pub(super) fn snapshot(&self) -> FileCacheSnapshot {
        FileCacheSnapshot::Enabled {
            budget_bytes: self.budget.get(),
            indexed_bytes: self.cache.indexed_bytes(),
            tagged_bytes: self.lanes.snapshot().tagged_bytes,
        }
    }
}

pub(super) fn compose(
    layout: WorkerMemoryLayout,
    private_budget: bool,
    observe: impl FnOnce() -> Result<LaneShards, CoverageGap>,
) -> anyhow::Result<Option<WorkerFileCache>> {
    let Some(budget) = NonZeroU64::new(layout.cache_budget_bytes()) else {
        return Ok(None);
    };
    let lanes = observe().map_err(|gap| {
        let capacity = if private_budget {
            "redacted".to_owned()
        } else {
            format!("{budget} bytes")
        };
        anyhow::anyhow!(
            "Worker file cache ({capacity}) requires service observation coverage: {gap:?}"
        )
    })?;
    let cache = FileCache::new(budget, Arc::new(CacheScope(lanes.clone())));
    Ok(Some(WorkerFileCache {
        cache,
        budget,
        lanes,
    }))
}

#[cfg(test)]
mod tests;
