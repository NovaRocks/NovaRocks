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
