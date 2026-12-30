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

//! Observe the private Worker composition, including the service lanes behind
//! the resolver and their lifetime relative to the original Task pool.

mod reader;

use novarocks_connector_types::StorageAccessDomainId;
use novarocks_fs::{BoundFile, FileCancellation, FileIdentity, FsAccessResources};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer, MemoryTrackingContext};
use tokio::runtime::{Builder, Handle};

use super::*;
use crate::composition::{WorkerResources, compose_worker_resources};

#[test]
fn disabled_cache_does_not_acquire_observation_records() {
    let layout = WorkerMemoryLayout::new(1024, None, None).unwrap();
    let cache = compose(layout, false, || panic!("unexpected service observation")).unwrap();
    assert!(cache.is_none());
}

#[test]
fn positive_budget_requires_service_coverage_before_publication() {
    let layout = WorkerMemoryLayout::with_cache_budget(1024, None, None, 128).unwrap();
    let failure = compose(layout, false, || Err(CoverageGap::ObservationExhausted))
        .err()
        .expect("reject incomplete cache coverage");
    let message = failure.to_string();
    for fact in ["file cache", "128 bytes", "ObservationExhausted"] {
        assert!(message.contains(fact), "{message}");
    }
    let redacted = compose(layout, true, || Err(CoverageGap::ObservationExhausted))
        .err()
        .expect("coverage still required")
        .to_string();
    assert!(redacted.contains("ObservationExhausted"));
    assert!(!redacted.contains("128"));
}

const BUDGET: u64 = 1 << 20;

fn worker(runtime: &Handle) -> WorkerResources {
    let layout = WorkerMemoryLayout::with_cache_budget(64 << 20, None, None, BUDGET).unwrap();
    compose_worker_resources(layout, false, runtime.clone()).unwrap()
}

fn open_task(worker: &WorkerResources, id: u64) -> MemoryTrackingContext {
    worker
        .memory
        .open_query(ExternalRef::new(1, id), None)
        .unwrap()
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

fn bind(fs: &FsAccessResources, path: &str, size: usize) -> BoundFile {
    fs.access_resolver()
        .resolve_location(StorageAccessDomainId::from_bytes([1; 32]), path, None)
        .unwrap()
        .bind(
            0,
            FileIdentity::new(path, size as u64, None)
                .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
        )
        .unwrap()
}

fn sample(worker: &WorkerResources) -> (u64, i128) {
    let FileCacheSnapshot::Enabled {
        budget_bytes,
        indexed_bytes,
        tagged_bytes,
    } = worker.file_cache.as_ref().unwrap().snapshot()
    else {
        panic!("expected the configured worker cache")
    };
    assert_eq!(budget_bytes, BUDGET);
    assert!(indexed_bytes <= budget_bytes);
    (indexed_bytes, tagged_bytes)
}

fn tagged(size: usize) -> i128 {
    assert!(size >= ATTRIBUTION_THRESHOLD_BYTES);
    (size + ATTRIBUTION_TOKEN_BYTES) as i128
}

#[test]
fn long_keys_and_ranges_stay_with_the_service_until_the_last_alias_exits() {
    const A: usize = 768 << 10;
    const B: usize = 512 << 10;
    const SMALL: usize = 4096;
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let worker = worker(runtime.handle());
    let cache = &worker.file_cache.as_ref().unwrap().cache;
    let directory = tempfile::tempdir().unwrap();
    let mut root = directory.path().to_path_buf();
    for _ in 0..6 {
        root.push("k".repeat(100));
    }
    std::fs::create_dir_all(&root).unwrap();
    let file = |name, size| bind(&worker.filesystem, root.join(name).to_str().unwrap(), size);
    let a = file("a", A);
    let b = file("b", B);
    let other = file("c", SMALL);
    let path_bytes = a.identity().path().len();
    let cancellation = FileCancellation::new();
    let pool = worker.memory.pool_snapshot();
    let (empty_weight, empty_live) = sample(&worker);

    let producer = open_task(&worker, 1);
    producer
        .run_with_boundaries(|turn| {
            let input = vec![0xa1; A];
            assert_eq!(turn.take_step_growth(), tagged(A));
            cache.populate(&a, 0, &input, &cancellation).unwrap();
            let copy = cache.lookup(&a, 0, A).unwrap();
            assert_ne!(copy.as_ptr(), input.as_ptr());
            assert_eq!(copy.as_ref(), input.as_slice());
            assert_eq!(turn.take_step_growth(), 0);
            // The first ordinary allocation after a cache step belongs to this Task again.
            let next = vec![0xc3; SMALL];
            assert_eq!(turn.take_step_growth(), tagged(SMALL));
            cache.populate(&other, 0, &next, &cancellation).unwrap();
        })
        .unwrap();
    drop(producer);
    assert_eq!(worker.memory.pool_snapshot(), pool);
    let (weight, live) = sample(&worker);
    assert!(weight >= empty_weight + (A + SMALL + 2 * path_bytes) as u64);
    assert!(live >= empty_live + tagged(A) + tagged(SMALL) + 2 * tagged(path_bytes));

    let consumer = open_task(&worker, 2);
    let alias = consumer
        .run_with_boundaries(|turn| {
            let alias = cache.lookup(&a, 0, A).unwrap();
            let second = cache.lookup(&other, 0, SMALL).unwrap();
            assert!(second.iter().all(|&byte| byte == 0xc3));
            assert_eq!(cache.lookup(&a, 0, A).unwrap().as_ptr(), alias.as_ptr());
            // Put A back at the eviction end of the LRU.
            assert_eq!(
                cache.lookup(&other, 0, SMALL).unwrap().as_ptr(),
                second.as_ptr()
            );
            assert_eq!(turn.take_step_growth(), 0);
            alias
        })
        .unwrap();
    drop(consumer);
    assert_eq!(worker.memory.pool_snapshot(), pool);
    assert_eq!(sample(&worker), (weight, live));

    let replacement = open_task(&worker, 3);
    replacement
        .run(|| {
            cache
                .populate(&b, 0, &vec![0xb2; B], &cancellation)
                .unwrap()
        })
        .unwrap();
    drop(replacement);
    assert_eq!(worker.memory.pool_snapshot(), pool);
    assert!(cache.lookup(&a, 0, A).is_none());
    assert!(alias.iter().all(|&byte| byte == 0xa1));
    assert!(cache.lookup(&other, 0, SMALL).is_some());
    let (indexed, retained) = sample(&worker);
    // Equal-length paths replace one another. Only the evicted payload lives on.
    assert_eq!(indexed, weight - (A - B) as u64);
    let excess = (retained - i128::from(BUDGET)).max(0);
    assert!(excess >= (A + B) as i128 - i128::from(BUDGET));

    std::thread::scope(|scope| {
        scope.spawn(move || drop(alias)).join().unwrap();
    });
    let (after_weight, released) = sample(&worker);
    assert_eq!(after_weight, indexed);
    assert_eq!(retained - released, tagged(A));
    assert!(released <= i128::from(BUDGET));
    assert!(
        cache
            .lookup(&b, 0, B)
            .unwrap()
            .iter()
            .all(|&byte| byte == 0xb2)
    );
    assert_eq!(worker.memory.pool_snapshot(), pool);
}

/// A scrape between active and resident must still see the previous
/// completed epoch and never advance the allocator's statistics.
#[cfg(feature = "jemalloc")]
#[test]
fn worker_memory_scrapes_share_allocator_epoch_and_cache_service() {
    use novarocks_memory::pressure::{PressureSample, PurgeOutcome, decide};
    use novarocks_node_management::management_http::RoleMetricsRenderer;
    use novarocks_worker_server::worker_metrics::WorkerMetricsRegistry;
    use std::time::Instant;
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    for budget in [0, BUDGET] {
        let layout = WorkerMemoryLayout::with_cache_budget(1 << 30, None, None, budget).unwrap();
        let worker = compose_worker_resources(layout, false, runtime.handle().clone()).unwrap();
        let lanes = worker
            .file_cache
            .as_ref()
            .map(WorkerFileCache::pressure_lanes);
        let data = lanes
            .as_ref()
            .map(|owner| owner.run_service(|| vec![1_u8; 65536]));
        let observation = crate::composition::worker_process_memory_observation(
            worker.memory,
            worker.file_cache,
            layout,
            &worker.filesystem,
        );
        let owner = observation.pressure.as_ref().unwrap().clone();
        assert_eq!(owner.cache.is_some(), budget > 0);
        let tagged_bytes = owner
            .cache
            .as_ref()
            .map_or(0, |cache| cache.snapshot().tagged_bytes);
        if budget > 0 {
            assert!(tagged_bytes >= 65536);
            assert!(
                matches!((observation.file_cache)(),FileCacheSnapshot::Enabled{tagged_bytes:k,..} if k==tagged_bytes)
            );
        }
        let registry = WorkerMetricsRegistry::new()
            .unwrap()
            .with_process_memory(observation)
            .unwrap();
        let process =
            novarocks_cluster_types::WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7()).unwrap();
        let publish = |allocator| {
            let sample = PressureSample {
                allocator,
                accounted_bytes: Some(0),
                residual_bytes: Some(0),
                outstanding_growth_bytes: Some(0),
                cache_tagged_bytes: Some(tagged_bytes),
            };
            let capacity = layout.pool_capacity_bytes();
            owner.publish(
                decide(
                    layout,
                    capacity,
                    capacity,
                    None,
                    Instant::now(),
                    sample,
                    PurgeOutcome::NotRequested,
                ),
                process,
                None,
            );
        };
        let scrape = || {
            registry
                .gather_metrics()
                .unwrap()
                .iter()
                .find(|family| family.get_name() == "novarocks_memory_pressure_allocator_epoch")
                .map(|family| family.get_metric()[0].get_gauge().get_value() as u64)
        };
        assert_eq!(scrape(), None);
        let initial = crate::memory_observation::sample_allocator();
        let epoch = initial.stats.as_ref().unwrap().epoch;
        publish(initial);
        let observed = crate::memory_observation::sample_with_interleaving(|| {
            let previous = tikv_jemalloc_ctl::epoch::read().unwrap();
            std::thread::scope(|s| {
                let scrape_one = s.spawn(scrape);
                assert_eq!(scrape(), Some(epoch));
                assert_eq!(scrape_one.join().unwrap(), Some(epoch));
            });
            assert_eq!(tikv_jemalloc_ctl::epoch::read().unwrap(), previous);
        });
        let next = observed.stats.as_ref().unwrap().epoch;
        assert!(next > epoch);
        publish(observed);
        assert_eq!(scrape(), Some(next));
        drop(data);
    }
}
