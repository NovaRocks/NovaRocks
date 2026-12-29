// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Inspect the private per-round index and the identities used to suppress duplicate reads.

use super::*;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_coordination::{
    cluster_memory::{MemoryInfo, MemoryInfoError, Node, Sample},
    topology::{MemoryMember, WorkerNodeState},
};
use novarocks_execution_types::RuntimeEndpoint;
use std::{collections::BTreeMap, time::Duration};

const QUERY: QueryId = QueryId::new(-4, 23);
const GIB: i64 = 1 << 30;

fn report(slot: u16, at: Instant, bytes: i64) -> Node {
    let process_id = worker_process_id();
    Node {
        member: MemoryMember {
            membership: (u64::from(slot), 1),
            process_id,
            endpoint: RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9100 + slot).into()),
            state: WorkerNodeState::Active,
        },
        last_result: Some(Ok(at)),
        last_success: Some(Sample {
            at,
            reading: Arc::new(MemoryInfo {
                process_id,
                capacity_bytes: 10 << 30,
                accounted_bytes: bytes,
                residual_bytes: 0,
                balances: BTreeMap::from([(QUERY, bytes)]),
            }),
        }),
    }
}

fn view(nodes: impl IntoIterator<Item = Node>) -> ClusterMemoryView {
    ClusterMemoryView {
        version: 12,
        nodes: nodes
            .into_iter()
            .map(|n| (n.member.process_id, n))
            .collect(),
    }
}

#[test]
fn empty_view_then_missing_sample_then_measured_zero() {
    let mut previous = None;
    let empty = ClusterMemoryView::default();
    let first = MemoryInput::take(&mut previous, &empty).unwrap().summary();
    assert_eq!((first.version, first.capacity, first.members), (0, 0, 0));
    assert!(MemoryInput::take(&mut previous, &empty).is_none());

    let at = Instant::now();
    let node = report(1, at, 0);
    let mut absent = node.clone();
    absent.last_success = None;
    absent.last_result = Some(Err((at, MemoryInfoError::Timeout)));
    let missing = MemoryInput::take(&mut previous, &view([absent])).unwrap();
    let counts = missing.summary();
    assert_eq!((counts.members, counts.sampled, counts.retained), (1, 0, 0));
    assert_eq!(counts.capacity, 0);
    assert_eq!(missing.coverage()[0].last_success, None);

    let mut next = view([node]);
    next.version += 1;
    let measured = MemoryInput::take(&mut previous, &next).unwrap();
    assert_eq!(measured.summary().capacity, 10 << 30);
    assert_eq!(measured.summary().sampled, 1);
    assert_eq!(measured.coverage()[0].last_success, Some(at));
    assert_eq!(measured.bytes(-4, 23), 0);
}

#[test]
fn coalesced_success_then_failure_preserves_the_whole_latest_success() {
    let at = Instant::now();
    let mut cluster = view([
        report(1, at, 9 * GIB),
        report(2, at, 8 * GIB),
        report(3, at, 8 * GIB),
    ]);
    let mut previous = None;
    let initial = MemoryInput::take(&mut previous, &cluster).unwrap();
    assert_eq!(initial.summary().capacity, 30 << 30);
    assert_eq!(initial.bytes(-4, 23), 25 << 30);

    let later = at + Duration::from_secs(1);
    for node in cluster.nodes.values_mut() {
        let err = match node.member.membership.0 {
            1 => MemoryInfoError::Timeout,
            _ => MemoryInfoError::Rejected("whole report rejected".into()),
        };
        node.last_result = Some(Err((later, err)));
        assert!(node.usable().is_none());
    }
    cluster.version += 1;
    let stale = MemoryInput::take(&mut previous, &cluster).unwrap();
    assert_eq!(stale.summary().retained, 3);
    assert_eq!(stale.summary().sampled, 3);
    assert_eq!(stale.summary().capacity, 30 << 30);
    assert_eq!(stale.bytes(-4, 23), 25 << 30);
    assert!(stale.coverage().iter().all(|m| m.last_success == Some(at)));

    // A complete empty report arrived between two reads by admission.
    let node = cluster
        .nodes
        .values_mut()
        .find(|n| n.member.membership.0 == 1)
        .unwrap();
    let sample = node.last_success.as_mut().unwrap();
    sample.at = later;
    let reading = Arc::make_mut(&mut sample.reading);
    reading.balances.clear();
    reading.accounted_bytes = 0;
    reading.capacity_bytes = 7 << 30;
    node.last_result = Some(Err((
        later + Duration::from_secs(1),
        MemoryInfoError::Timeout,
    )));
    cluster.version += 2;
    let merged = MemoryInput::take(&mut previous, &cluster).unwrap();
    assert_eq!(merged.summary().retained, 3);
    assert_eq!(merged.summary().capacity, 27 << 30);
    assert_eq!(merged.bytes(-4, 23), 16 << 30);
    assert!(
        merged
            .coverage()
            .iter()
            .any(|m| m.membership.0 == 1 && m.last_success == Some(later))
    );
}

#[test]
fn same_version_membership_can_tighten_or_relax_the_limit() {
    let at = Instant::now();
    for (amounts, before, after) in [([9_i64, 8, 8], 25_u128, 16_u128), ([7, 9, 8], 24, 17)] {
        let [a, b, c] = amounts;
        let mut first = report(1, at, a * GIB);
        let id = first.member.process_id;
        let mut cluster = view([
            first.clone(),
            report(2, at, b * GIB),
            report(3, at, c * GIB),
        ]);
        let mut previous = None;
        let full = MemoryInput::take(&mut previous, &cluster).unwrap();
        assert_eq!(full.bytes(-4, 23), before << 30);
        assert_eq!(full.summary().capacity, 30 << 30);
        cluster.nodes.get_mut(&id).unwrap().member.state = WorkerNodeState::Draining;
        assert!(MemoryInput::take(&mut previous, &cluster).is_none());

        cluster.nodes.remove(&id);
        let reduced = MemoryInput::take(&mut previous, &cluster).unwrap();
        assert_eq!(reduced.summary().version, full.summary().version);
        assert_eq!(reduced.bytes(-4, 23), after << 30);
        assert_eq!(reduced.summary().capacity, 20 << 30);
        first.member.membership.1 += 1;
        first.last_success = None;
        first.last_result = None;
        cluster.nodes.insert(id, first);
        let rejoined = MemoryInput::take(&mut previous, &cluster).unwrap();
        assert_eq!(rejoined.bytes(-4, 23), after << 30);
        assert_eq!(rejoined.summary().sampled, 2);
        assert_eq!(rejoined.summary().members, 3);

        // An exit and rejoin can also coalesce with no change in count.
        cluster.nodes.get_mut(&id).unwrap().member.membership.1 += 1;
        assert!(MemoryInput::take(&mut previous, &cluster).is_some());
        assert!(MemoryInput::take(&mut previous, &cluster).is_none());
    }
}

#[test]
fn signed_balances_are_clamped_per_process_and_per_complete_query_id() {
    let at = Instant::now();
    let mut first = report(1, at, -(2 << 20));
    let reading = Arc::make_mut(&mut first.last_success.as_mut().unwrap().reading);
    reading.balances.insert(QueryId::new(4, 23), 19);
    reading.accounted_bytes += 19;
    let cluster = view([first, report(2, at, 8 << 20)]);
    let input = MemoryInput::take(&mut None, &cluster).unwrap();
    assert_eq!(input.bytes(-4, 23), 8 << 20);
    assert_eq!(input.bytes(4, 23), 19);
    assert_eq!(input.bytes(-4, 24), 0);
}
