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

use std::alloc::{GlobalAlloc, Layout, System};

use super::*;
use crate::cluster_memory::{
    ClusterMemoryFailure as Reason, MemoryEnd,
    policy::{Wait, previous},
};
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    attribution::AttributingAllocator, lane::SLOT_QUANTUM_BYTES as MIB,
};

#[test]
fn cluster_memory_report_couples_effective_capacity_with_its_original_balance() {
    use novarocks_memory::protection::WorkerMemoryLayout;
    use novarocks_rpc_codec::memory_info::MemoryInfoRequest;
    use std::num::NonZeroUsize;

    const G: u64 = 1024 * MIB;
    let layout =
        WorkerMemoryLayout::with_cache_budget(16 * G, Some(4 * G), Some(10 * G), 2 * G).unwrap();
    let manager = LocalMemoryManager::from_worker_layout(layout).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut growth = context.growth();
    let posted = 19 * G / 2;
    growth.set_bytes(posted).unwrap();
    let id = worker_process_id();
    let request = MemoryInfoRequest::new(id, NonZeroUsize::new(2048).unwrap());
    let reports = [10 * G, 17 * G / 2, 0].map(|capacity| {
        manager.pool().unwrap().publish_capacity_bytes(capacity);
        let snapshot = manager.worker_snapshot().unwrap();
        let wire = request
            .respond(
                snapshot.capacity_bytes,
                snapshot.accounted_bytes,
                snapshot.residual_bytes,
                snapshot
                    .balances
                    .into_iter()
                    .map(|(key, bytes)| (QueryId::new(key.high() as i64, key.low() as i64), bytes)),
            )
            .unwrap();
        let report = request.decode(wire).unwrap();
        MemoryInfo {
            process_id: report.process_id,
            capacity_bytes: report.capacity_bytes,
            accounted_bytes: report.accounted_bytes,
            residual_bytes: report.residual_bytes,
            balances: report.balances,
        }
    });
    let mut view = ClusterMemoryView::default();
    let member = MemoryMember {
        process_id: id,
        membership: (1, 1),
        endpoint: novarocks_execution_types::RuntimeEndpoint::from_socket_addr(
            ([127, 0, 0, 1], 9143).into(),
        ),
        state: crate::topology::WorkerNodeState::Active,
    };
    view.reconcile(&BTreeMap::from([(id, member)]));
    let query = QueryId::new(1, 2);
    for i in [0, 1, 0, 2, 1, 0] {
        view.nodes
            .get_mut(&id)
            .unwrap()
            .record(Instant::now(), Ok(reports[i].clone()));
        let scores = view.scores(&BTreeSet::from([id]));
        assert_eq!(scores.queries[&query].total, u128::from(posted));
        assert_eq!(scores.queries[&query].fresh_pressure, i != 0);
        assert_eq!(scores.full, usize::from(i != 0));
        assert_eq!(layout.pool_capacity_bytes(), 10 * G);
    }
}

#[test]
fn cluster_memory_d1_task_and_direct_reservations_clear_d2_on_real_residual_transfer() {
    let manager = LocalMemoryManager::for_worker(4096 * MIB, MIB, 2048 * MIB).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let direct = query
        .open_memory_context(&attempt, MemoryConsumer::Named("RuntimeFilter"))
        .unwrap();
    const KIB: u64 = 1024;
    let allocator = AttributingAllocator::new(System);
    let blocks = [(&task, 950), (&direct, 100)].map(|(context, kib)| {
        let bytes = kib * KIB;
        let mut growth = context.growth();
        growth.set_bytes(bytes).unwrap();
        // Account for the eight-byte tag. Only the allocation outlives the context.
        let layout = Layout::from_size_align(bytes as usize - 8, 8).unwrap();
        let ptr = growth.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!ptr.is_null());
        assert_eq!(growth.remaining_bytes(), 0);
        (ptr, layout)
    });
    let id = worker_process_id();
    let member = MemoryMember {
        process_id: id,
        membership: (1, 1),
        endpoint: novarocks_execution_types::RuntimeEndpoint::from_socket_addr(
            ([127, 0, 0, 1], 9143).into(),
        ),
        state: crate::topology::WorkerNodeState::Active,
    };
    let mut view = ClusterMemoryView::default();
    view.reconcile(&BTreeMap::from([(id, member)]));
    let at = Instant::now();
    let read = || {
        let snapshot = manager.worker_snapshot().unwrap();
        MemoryInfo {
            process_id: id,
            capacity_bytes: snapshot.capacity_bytes,
            accounted_bytes: snapshot.accounted_bytes,
            residual_bytes: snapshot.residual_bytes,
            balances: snapshot
                .balances
                .into_iter()
                .map(|(key, bytes)| (QueryId::new(key.high() as i64, key.low() as i64), bytes))
                .collect(),
        }
    };
    view.nodes.get_mut(&id).unwrap().record(at, Ok(read()));
    let q = QueryId::new(1, 2);
    let bytes = view.scores(&BTreeSet::from([id])).queries[&q].total;
    assert_eq!(bytes, u128::from(1050 * KIB));
    assert!(bytes > u128::from(1024 * KIB));
    let end = Some(MemoryEnd::Business {
        at,
        failure: Some(Reason::Pressure),
    });
    drop((task, direct, query));
    view.nodes
        .get_mut(&id)
        .unwrap()
        .record(at, Err(MemoryInfoError::Timeout));
    assert_eq!(
        previous(end, view.positive_last_balance(q), at),
        Wait::Positive
    );
    assert!(view.scores(&BTreeSet::from([id])).queries.is_empty());
    view.nodes.get_mut(&id).unwrap().record(at, Ok(read()));
    assert_eq!(
        previous(end, view.positive_last_balance(q), at),
        Wait::Cleared
    );
    assert_eq!(read().residual_bytes, (1050 * KIB) as i64);
    for (ptr, layout) in blocks {
        // SAFETY: each live allocation is freed once with its original layout.
        unsafe { allocator.dealloc(ptr, layout) };
    }
    assert_eq!(read().accounted_bytes, 0);
}

#[test]
fn cluster_memory_trigger_cannot_borrow_failed_or_replaced_preparation_readings() {
    use crate::topology::WorkerNodeState;
    use novarocks_execution_types::RuntimeEndpoint;

    let [a, b, c] = std::array::from_fn(|_| worker_process_id());
    let mut members: BTreeMap<_, _> = [a, b, c]
        .into_iter()
        .enumerate()
        .map(|(i, id)| {
            (
                id,
                MemoryMember {
                    process_id: id,
                    membership: (i as u64 + 1, 1),
                    endpoint: RuntimeEndpoint::from_socket_addr(
                        ([127, 0, 0, 1], 9110 + i as u16).into(),
                    ),
                    state: WorkerNodeState::Active,
                },
            )
        })
        .collect();
    let mut view = ClusterMemoryView::default();
    view.reconcile(&members);
    let now = Instant::now();
    let x = QueryId::new(1, 1);
    let y = QueryId::new(1, 2);
    for process_id in [b, c] {
        view.nodes.get_mut(&process_id).unwrap().record(
            now,
            Ok(MemoryInfo {
                process_id,
                capacity_bytes: 12,
                accounted_bytes: 6,
                residual_bytes: 0,
                balances: BTreeMap::from([(y, 6)]),
            }),
        );
    }
    let fresh = BTreeSet::from([a]);
    view.nodes.get_mut(&a).unwrap().record(
        now,
        Ok(MemoryInfo {
            process_id: a,
            capacity_bytes: 12,
            accounted_bytes: 13,
            residual_bytes: 0,
            balances: BTreeMap::from([(x, 8), (y, 5)]),
        }),
    );
    let trigger = view.scores(&fresh);
    assert_eq!(
        (trigger.queries[&x].blocked, trigger.queries[&y].total),
        (8, 17)
    );
    view.nodes
        .get_mut(&b)
        .unwrap()
        .record(now, Err(MemoryInfoError::Timeout));
    assert!(view.nodes[&b].last_success.is_some());
    assert_eq!(view.scores(&fresh).queries[&y].total, 11);
    members.get_mut(&c).unwrap().membership.1 += 1;
    assert!(view.reconcile(&members));
    assert!(view.nodes[&c].last_success.is_none());
    let reduced = view.scores(&fresh);
    assert_eq!((reduced.usable, reduced.queries[&y].total), (1, 5));
    assert!(reduced.queries[&x].fresh_pressure);
}
