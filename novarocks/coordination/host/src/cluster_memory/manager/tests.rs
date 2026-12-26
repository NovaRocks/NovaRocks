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

use super::*;
use crate::cluster_memory::{
    ClusterMemoryFailure as Reason, MemoryEnd, QueryId,
    policy::{Wait, previous},
};
use crate::topology::WorkerNodeState;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_execution_types::RuntimeEndpoint;

fn member(i: u64) -> MemoryMember {
    MemoryMember {
        process_id: worker_process_id(),
        membership: (i, 1),
        endpoint: RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9100 + i as u16).into()),
        state: WorkerNodeState::Active,
    }
}
fn request(s: &mut Sampler, m: &MemoryMember, at: Instant, amount: i64) -> Completion {
    let id = m.process_id;
    let deadline = at + TIMEOUT;
    let (abort, _) = AbortHandle::new_pair();
    assert!(s.pending.insert(id, Pending { deadline, abort }).is_none());
    Completion {
        id,
        membership: m.membership,
        deadline,
        at,
        result: Ok(MemoryInfo {
            process_id: id,
            capacity_bytes: 10,
            accounted_bytes: amount,
            residual_bytes: 0,
            balances: BTreeMap::from([(QueryId::new(1, m.membership.0 as i64), amount)]),
        }),
    }
}
fn finish(s: &mut Sampler, m: &MemoryMember, at: Instant, amount: i64) {
    let c = request(s, m, at, amount);
    s.complete(Some(c));
}

#[test]
fn cluster_memory_one_version_for_both_completion_orders_while_peer_is_slow() {
    let (a, b, c) = (member(1), member(4), member(3));
    let members = [&a, &b, &c]
        .into_iter()
        .map(|m| (m.process_id, m.clone()))
        .collect();
    for order in [[&a, &b], [&b, &a]] {
        let mut s = Sampler::default();
        s.reconcile(&members);
        let (tx, mut rx) = watch::channel(Arc::default());
        let now = Instant::now();
        let _slow = request(&mut s, &c, now, 10);
        for m in order {
            finish(&mut s, m, now, if m == &a { 10 } else { 6 });
            assert!(!rx.has_changed().unwrap());
        }
        let completed = s.publish(now, &tx);
        let view = rx.borrow_and_update().clone();
        assert_eq!(view.version, 1);
        assert_eq!(completed, BTreeSet::from([a.process_id, b.process_id]));
        let scores = view.scores(&completed);
        assert_eq!((scores.full, scores.usable), (1, 2));
        assert!(scores.queries[&QueryId::new(1, 1)].fresh_pressure);
        assert_eq!(scores.queries[&QueryId::new(1, 4)].total, 6);
        assert_eq!(s.pending.len(), 1);
        let idle = s.publish(now + PERIOD, &tx);
        assert!(!rx.has_changed().unwrap());
        assert!(!view.scores(&idle).queries[&QueryId::new(1, 1)].fresh_pressure);
    }
}

#[test]
fn cluster_memory_expiry_removes_stale_scores_even_before_timer_future_runs() {
    let a = member(1);
    let mut b = member(2);
    b.membership = (1, 2);
    let id = a.process_id;
    let q = QueryId::new(1, 1);
    let mut s = Sampler::default();
    s.reconcile(&BTreeMap::from([
        (id, a.clone()),
        (b.process_id, b.clone()),
    ]));
    let (tx, rx) = watch::channel(Arc::default());
    let start = Instant::now();
    finish(&mut s, &a, start, 6);
    s.publish(start, &tx);
    let late = request(&mut s, &a, start + PERIOD, 6);
    let expiry = late.deadline;
    finish(&mut s, &b, expiry, 6);
    let updated = s.publish(expiry, &tx);
    let before = rx.borrow().clone();
    assert_eq!(before.scores(&updated).queries[&q].total, 6);
    assert_eq!(
        before.nodes[&id].last_result,
        Some(Err((expiry, MemoryInfoError::Timeout)))
    );
    assert_eq!(before.nodes[&id].last_success.as_ref().unwrap().at, start);
    let retry = request(&mut s, &a, expiry, 0);
    s.complete(Some(late));
    assert_eq!(s.pending[&id].deadline, retry.deadline);
    s.complete(Some(retry));
    s.publish(expiry + PERIOD, &tx);
    assert_eq!(rx.borrow().nodes[&id].usable().unwrap().balances[&q], 0);
    assert!(before.nodes[&id].usable().is_none());
    finish(&mut s, &a, expiry + PERIOD, 6);
    let updated = s.publish(expiry + PERIOD * 2, &tx);
    assert_eq!(rx.borrow().scores(&updated).queries[&q].total, 12);
}

#[test]
fn cluster_memory_withdrawal_rejoin_and_same_version_do_not_inherit_old_authority() {
    let mut a = member(1);
    let id = a.process_id;
    let mut s = Sampler::default();
    let (tx, rx) = watch::channel(Arc::default());
    let now = Instant::now();
    s.reconcile(&BTreeMap::from([(id, a.clone())]));
    finish(&mut s, &a, now, 10);
    s.publish(now, &tx);
    let mut filtered = (**rx.borrow()).clone();
    a.state = WorkerNodeState::Draining;
    filtered.reconcile(&BTreeMap::from([(id, a.clone())]));
    assert!(filtered.nodes[&id].usable().is_some());
    let old = request(&mut s, &a, now, 10);
    let abort = s.pending[&id].abort.clone();
    a.membership.1 += 1;
    let current = BTreeMap::from([(id, a)]);
    assert!(filtered.reconcile(&current));
    assert_eq!(filtered.version, 1);
    assert!(filtered.nodes[&id].last_success.is_none());
    s.reconcile(&current);
    assert!(abort.is_aborted());
    s.complete(Some(old));
    assert!(s.publish(now + PERIOD, &tx).is_empty());
    assert!(rx.borrow().nodes[&id].last_success.is_none());
    s.reconcile(&BTreeMap::new());
    assert!(s.view.nodes.is_empty());
}

#[test]
fn cluster_memory_in_flight_then_failed_peer_and_same_address_replacement() {
    let a = member(1);
    let mut b = member(2);
    b.state = WorkerNodeState::Draining;
    let mut s = Sampler::default();
    let (tx, mut rx) = watch::channel(Arc::default());
    let now = Instant::now();
    let q1 = QueryId::new(1, 1);
    let q2 = QueryId::new(1, 2);
    s.reconcile(&BTreeMap::from([
        (a.process_id, a.clone()),
        (b.process_id, b.clone()),
    ]));
    let mut initial = request(&mut s, &b, now, 10);
    initial.result.as_mut().unwrap().balances = BTreeMap::from([(q1, 1), (q2, 5)]);
    initial.result.as_mut().unwrap().residual_bytes = 4;
    s.complete(Some(initial));
    s.publish(now, &tx);
    let mut peer = request(&mut s, &b, now + PERIOD, 10);
    for (n, expected) in [(1, (7, 8)), (2, (6, 3))] {
        let mut fresh = request(&mut s, &a, now + PERIOD * n, 10);
        let report = fresh.result.as_mut().unwrap();
        report.balances = BTreeMap::from([(q1, 6), (q2, 3)]);
        report.residual_bytes = 1;
        s.complete(Some(fresh));
        let completed = s.publish(now + PERIOD * n, &tx);
        let view = rx.borrow_and_update().clone();
        assert_eq!(view.version, u64::from(n) + 1);
        let scores = view.scores(&completed);
        assert_eq!(
            (scores.queries[&q1].blocked, scores.queries[&q2].blocked),
            expected
        );
        assert!(scores.queries[&q1].fresh_pressure && scores.queries[&q2].fresh_pressure);
        assert!(view.positive_last_balance(q2));
        if n == 1 {
            assert!(s.pending.contains_key(&b.process_id));
            assert_eq!(completed, BTreeSet::from([a.process_id]));
            peer.result = Err(MemoryInfoError::Timeout);
            s.complete(Some(peer));
            peer = request(&mut s, &b, now + PERIOD * 2, 10);
        }
    }
    let mut replacement = member(3);
    replacement.endpoint = b.endpoint.clone();
    s.reconcile(&BTreeMap::from([(
        replacement.process_id,
        replacement.clone(),
    )]));
    s.complete(Some(peer));
    assert!(s.publish(now + PERIOD * 3, &tx).is_empty());
    let current = rx.borrow_and_update();
    assert_eq!(current.version, 4);
    assert_eq!(current.nodes.len(), 1);
    assert!(
        current.nodes[&replacement.process_id]
            .last_success
            .is_none()
    );
}

#[test]
fn cluster_memory_failed_read_retains_only_d2_evidence_not_trigger() {
    let a = member(1);
    let id = a.process_id;
    let q = QueryId::new(1, 1);
    let mut s = Sampler::default();
    let (tx, _) = watch::channel(Arc::default());
    let now = Instant::now();
    s.reconcile(&BTreeMap::from([(id, a.clone())]));
    let mut c = request(&mut s, &a, now, 10);
    c.result.as_mut().unwrap().balances = BTreeMap::from([(q, 6), (QueryId::new(1, 2), 4)]);
    s.complete(Some(c));
    s.publish(now, &tx);
    let mut failed = request(&mut s, &a, now + PERIOD, 10);
    failed.result = Err(MemoryInfoError::Rejected("response too large".into()));
    s.complete(Some(failed));
    let failed = s.publish(now + PERIOD, &tx);
    let end = Some(MemoryEnd::Business {
        at: now,
        failure: Some(Reason::Pressure),
    });
    assert_eq!(
        previous(end, s.view.positive_last_balance(q), now + PERIOD * 60),
        Wait::Positive
    );
    assert_eq!(
        previous(end, s.view.positive_last_balance(q), now + PERIOD * 61),
        Wait::SuspectedLeak
    );
    assert_eq!(s.view.scores(&failed).full, 0);
    assert!(s.view.scores(&failed).queries.is_empty());
}

#[tokio::test]
async fn cluster_memory_pending_shutdown_retains_the_same_join() {
    let (stop, mut closing) = watch::channel(false);
    let (release, done) = tokio::sync::oneshot::channel();
    let worker = novarocks_coordination_runtime::CoordinationExecutor::for_test(
        tokio::runtime::Handle::current(),
    )
    .spawn_supervisor(async move {
        closing.changed().await.unwrap();
        done.await.unwrap();
    });
    let original = worker.id();
    let topology = Arc::new(CoordinatorNodeManager::new_transient_for_test(1));
    let mut manager = Manager {
        worker: Some(worker),
        exit: Ok(()),
        stop,
        subscription: Subscription {
            membership: topology.subscribe_memory_changes(),
            topology,
            published: watch::channel(Arc::default()).1,
        },
    };
    assert!(manager.shutdown_until(Instant::now()).await.is_err());
    assert_eq!(manager.worker.as_ref().unwrap().id(), original);
    release.send(()).unwrap();
    manager
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert!(!manager.join_pending());
}

/// Reconcile before deduplicating by sample version. Coalesced changes
/// must invalidate a departed worker's reading even at the same address.
#[tokio::test]
async fn membership_wakes_the_subscription_without_a_new_memory_sample() {
    use novarocks_cluster_types::{InstallationNodeId, NodeVersion};
    use novarocks_execution_types::WorkerProcessDescriptor;
    let topology = Arc::new(CoordinatorNodeManager::new_transient_for_test(1));
    let id = worker_process_id();
    let descriptor = WorkerProcessDescriptor::try_new(
        id,
        RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9101).into()),
        RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9102).into()),
        "topology-test",
        "test-build",
        NodeVersion::try_new("novarocks-00000071").unwrap(),
        Some(InstallationNodeId::try_new("memory-subscription").unwrap()),
    )
    .unwrap();
    topology.observe_backend_for_test(&descriptor);
    let (publish, published) = watch::channel(Arc::default());
    let mut reader = Subscription {
        membership: topology.subscribe_memory_changes(),
        topology: topology.clone(),
        published,
    };
    let mut sampler = Sampler::default();
    let members = topology.memory_members();
    let member = &members[&id];
    sampler.reconcile(&members);
    let at = Instant::now();
    finish(&mut sampler, member, at, 32);
    sampler.publish(at, &publish);
    let success = reader.current();
    assert_eq!(success.nodes[&id].last_result, Some(Ok(at)));
    for round in 1..=2 {
        let time = at + PERIOD * round;
        let mut failure = request(&mut sampler, member, time, 0);
        failure.result = Err(MemoryInfoError::Timeout);
        sampler.complete(Some(failure));
        sampler.publish(time, &publish);
        reader.changed().await.unwrap();
        let current = reader.current();
        let node = &current.nodes[&id];
        assert_eq!(
            node.last_result,
            Some(Err((time, MemoryInfoError::Timeout)))
        );
        assert!(node.usable().is_none());
        let last = node.last_success.as_ref().unwrap();
        assert_eq!(last.at, at);
        assert!(Arc::ptr_eq(
            &last.reading,
            &success.nodes[&id].last_success.as_ref().unwrap().reading
        ));
    }
    let version = reader.current().version;
    topology.expire_for_test(at + Duration::from_secs(31));
    assert!(topology.memory_members().is_empty());
    topology.observe_backend_for_test(&descriptor);
    assert!(reader.changed().now_or_never().unwrap().is_ok());
    let next = reader.current();
    assert_eq!(next.version, version);
    assert_ne!(next.nodes[&id].member.membership, member.membership);
    assert!(next.nodes[&id].last_result.is_none());
    assert!(next.nodes[&id].last_success.is_none());
    assert!(!topology.memory_members_current(&members));
}
