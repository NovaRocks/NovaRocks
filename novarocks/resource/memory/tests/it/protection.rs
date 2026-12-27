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

use novarocks_memory::protection::{
    EnforcedProtection, ExecutionHost, MeteredMemory, ProtectionEnforcement, ProtectionScope,
    WorkerMemoryLayout, WorkerMemoryLayoutError, enforced_protections, unavailable_protections,
};

#[test]
fn worker_projects_headroom_and_the_administrator_query_limit() {
    let layout = WorkerMemoryLayout::new(1_024, Some(256), Some(192)).unwrap();
    let cached = WorkerMemoryLayout::with_cache_budget(1_024, Some(256), Some(192), 512).unwrap();
    assert_eq!(enforced_protections(cached), enforced_protections(layout));

    assert_eq!(
        enforced_protections(layout),
        [
            EnforcedProtection {
                scope: ProtectionScope::Process,
                metered: MeteredMemory::UntrackedHeadroom,
                enforcement: ProtectionEnforcement::ReserveOutsideGovernedCapacity,
                bytes: 256,
            },
            EnforcedProtection {
                scope: ProtectionScope::QueryOnProcess,
                metered: MeteredMemory::QueryUserMemory,
                enforcement: ProtectionEnforcement::QueryGrowthCap,
                bytes: 192,
            },
        ],
    );
    let worker = unavailable_protections(ExecutionHost::QueryExecution);
    assert_eq!(worker.len(), 2);
    assert!(
        worker
            .iter()
            .all(|gap| gap.scope == ProtectionScope::QueryAcrossProcesses)
    );
    assert_eq!(worker[0].metered, MeteredMemory::QueryUserMemory);
    assert_eq!(worker[1].metered, MeteredMemory::QueryTotalMemory);
    let coordinator = unavailable_protections(ExecutionHost::Coordination);
    assert_eq!(coordinator[0].scope, ProtectionScope::QueryOnProcess);
    assert_eq!(coordinator.len(), 1);
    let protections = novarocks_memory::protection::cluster_protections(100, 200);
    for (offer, gap) in protections.iter().zip(worker) {
        assert_eq!(offer.scope, gap.scope);
        assert_eq!(offer.metered, gap.metered);
        assert_eq!(offer.enforcement, ProtectionEnforcement::QueryGrowthCap);
    }
    assert_eq!(protections.map(|offer| offer.bytes), [100, 200]);
}

#[test]
fn defaults_round_down_against_the_process_bound() {
    for (bound, expected) in [
        (536_870_912, 161_061_273),
        (101, 30),
        (4, 1),
        (u64::MAX, 5_534_023_222_112_865_484),
    ] {
        let layout = WorkerMemoryLayout::new(bound, None, None).unwrap();
        assert_eq!(layout.process_bound_bytes(), bound);
        assert_eq!(layout.headroom_bytes(), expected);
        assert_eq!(layout.query_memory_limit_per_node_bytes().get(), expected);
        assert_eq!(layout.cache_budget_bytes(), 0);
        assert_eq!(layout.pool_capacity_bytes(), bound - expected);
    }
    assert_eq!(
        WorkerMemoryLayout::new(3, None, None),
        Err(WorkerMemoryLayoutError::ZeroQueryLimit)
    );
}

#[test]
fn headroom_and_positive_query_limit_must_fit_the_process() {
    let layout = WorkerMemoryLayout::new(10, Some(8), Some(2)).unwrap();
    assert_eq!(layout.pool_capacity_bytes(), 2);
    let layout = WorkerMemoryLayout::new(u64::MAX, Some(0), Some(u64::MAX)).unwrap();
    assert_eq!(layout.pool_capacity_bytes(), u64::MAX);
    for (headroom, limit) in [(0, 11), (8, 3), (10, 1), (11, 1), (9, u64::MAX)] {
        assert_eq!(
            WorkerMemoryLayout::new(10, Some(headroom), Some(limit)),
            Err(WorkerMemoryLayoutError::ExceedsProcessBound {
                process_bound_bytes: 10,
                headroom_bytes: headroom,
                cache_budget_bytes: 0,
                query_memory_limit_per_node_bytes: limit,
            })
        );
    }
    assert_eq!(
        WorkerMemoryLayout::new(10, Some(0), Some(0)),
        Err(WorkerMemoryLayoutError::ZeroQueryLimit)
    );
}

#[test]
fn cache_reservation_preserves_process_based_defaults() {
    let disabled = WorkerMemoryLayout::new(1_080_000_000, None, None).unwrap();
    assert_eq!(disabled.pool_capacity_bytes(), 756_000_000);
    assert_eq!(
        WorkerMemoryLayout::with_cache_budget(1_080_000_000, None, None, 0).unwrap(),
        disabled
    );
    let cached =
        WorkerMemoryLayout::with_cache_budget(1_080_000_000, None, None, 67_108_864).unwrap();
    assert_eq!(cached.headroom_bytes(), 324_000_000);
    assert_eq!(
        cached.query_memory_limit_per_node_bytes().get(),
        324_000_000
    );
    assert_eq!(cached.cache_budget_bytes(), 67_108_864);
    assert_eq!(cached.pool_capacity_bytes(), 688_891_136);
}

#[test]
fn cache_reservation_must_leave_room_for_the_entire_query_limit() {
    let exact = WorkerMemoryLayout::with_cache_budget(100, Some(25), Some(50), 25).unwrap();
    assert_eq!(exact.pool_capacity_bytes(), 50);
    for (headroom, query, cache) in [
        (25, 50, 26),
        (25, 75, 1),
        (101, 1, 1),
        (25, 1, 76),
        (1, 1, u64::MAX),
    ] {
        assert_eq!(
            WorkerMemoryLayout::with_cache_budget(100, Some(headroom), Some(query), cache),
            Err(WorkerMemoryLayoutError::ExceedsProcessBound {
                process_bound_bytes: 100,
                headroom_bytes: headroom,
                query_memory_limit_per_node_bytes: query,
                cache_budget_bytes: cache,
            })
        );
    }
    assert_eq!(
        WorkerMemoryLayout::with_cache_budget(100, Some(25), Some(0), 1),
        Err(WorkerMemoryLayoutError::ZeroQueryLimit)
    );
}
