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

/// Drive the two private watch channels independently of the sampler timer.
#[tokio::test]
async fn membership_takes_priority_and_publication_closure_is_visible_before_the_next_read() {
    let (members, membership) = watch::channel(());
    let (publish, published) = watch::channel(Arc::default());
    let mut source = Subscription {
        topology: Arc::new(CoordinatorNodeManager::new_transient_for_test(1)),
        published,
        membership,
    };
    assert_eq!(source.current().version, 0);
    publish.send_modify(|view| Arc::make_mut(view).version += 1);
    members.send_replace(());
    assert_eq!(source.changed_kind().await.unwrap(), Change::Membership);
    assert_eq!(source.current().version, 1);
    assert!(source.changed_kind().now_or_never().is_none());

    publish.send_modify(|view| Arc::make_mut(view).version += 1);
    assert_eq!(source.changed_kind().await.unwrap(), Change::Publication);
    assert!(!source.is_closed());
    drop(publish);
    assert!(source.is_closed());
    assert!(source.changed_kind().await.is_err());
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

#[cfg(novarocks_dev_controls)]
#[test]
fn cluster_memory_drain_consumes_the_second_collection_on_the_next_tick() {
    use novarocks_dev_controls::memory::ProbeStep::*;
    use probes::Phase;

    let mut sampler = Sampler::default();
    let a = member(1);
    let (publish, rx) = watch::channel(Arc::default());
    sampler.reconcile(&BTreeMap::from([(a.process_id, a.clone())]));
    let now = Instant::now();
    let c = request(&mut sampler, &a, now, 10);
    let (respond, result) = tokio::sync::oneshot::channel();
    sampler.calls.push(async move { result.await.ok() }.boxed());

    let drain = Phase::Pending(Drain);
    assert!(!drain.dispatch(Some(Drain)));
    sampler.collect_ready();
    assert!(sampler.publish(now, &publish).is_empty());
    assert_eq!(drain.ready(&sampler, false), None);
    assert!(respond.send(c).is_ok());
    sampler.collect_ready();
    assert!(sampler.calls.is_empty() && sampler.pending.is_empty());
    assert_eq!(drain.ready(&sampler, false), None);
    assert!(rx.borrow().nodes[&a.process_id].usable().is_none());

    let fresh = sampler.publish(now + PERIOD, &publish);
    assert_eq!(fresh, BTreeSet::from([a.process_id]));
    assert_eq!(rx.borrow().scores(&fresh).full, 1);
    assert_eq!(drain.ready(&sampler, true), None);
    assert_eq!(drain.ready(&sampler, false), Some(Drain));

    let version = sampler.view.version;
    let idle = sampler.publish(now + PERIOD * 2, &publish);
    let scores = sampler.view.scores(&idle);
    assert_eq!(scores.full, 1);
    assert!(!scores.queries[&QueryId::new(1, 1)].fresh_pressure);
    assert_eq!(sampler.view.version, version);
    assert!(!Phase::Paused.dispatch(None));
}

#[cfg(novarocks_dev_controls)]
#[test]
fn cluster_memory_probe_batch_never_replaces_a_slow_or_expired_call() {
    use novarocks_dev_controls::memory::ProbeStep::*;
    use probes::Phase;

    for step in [Prepare, Trigger] {
        let batch = Phase::Pending(step);
        let mut sampler = Sampler::default();
        let (a, b) = (member(1), member(2));
        sampler.reconcile(&BTreeMap::from([
            (a.process_id, a.clone()),
            (b.process_id, b.clone()),
        ]));
        let (publish, _) = watch::channel(Arc::default());
        let now = Instant::now();
        assert!(batch.dispatch(Some(step)));
        finish(&mut sampler, &a, now, 12);
        let late = request(&mut sampler, &b, now, 5);
        let (pending, abort) = abortable(std::future::pending::<Completion>());
        sampler.pending.get_mut(&b.process_id).unwrap().abort = abort;
        sampler.calls.push(pending.map(Result::ok).boxed());
        let first = sampler.publish(now, &publish);
        assert_eq!(first, BTreeSet::from([a.process_id]));
        assert!(sampler.view.scores(&first).queries[&QueryId::new(1, 1)].fresh_pressure);
        assert_eq!(batch.ready(&sampler, false), None);
        assert!(!batch.dispatch(None));

        let expired = sampler.publish(late.deadline, &publish);
        assert_eq!(expired, BTreeSet::from([b.process_id]));
        assert_eq!(batch.ready(&sampler, false), None);
        sampler.collect_ready();
        sampler.complete(Some(late));
        assert!(sampler.view.nodes[&b.process_id].usable().is_none());
        assert_eq!(batch.ready(&sampler, true), Some(step));
        assert!(!batch.dispatch(None));
    }
}

#[cfg(all(unix, novarocks_dev_controls))]
#[tokio::test]
async fn cluster_memory_role_permits_one_batch_then_natural_reads_and_disconnect_releases() {
    exercise_probe_exit(false).await;
}

#[cfg(all(unix, novarocks_dev_controls))]
#[tokio::test]
async fn cluster_memory_withdrawal_skips_queued_trigger_and_restores_natural_reads() {
    exercise_probe_exit(true).await;
}

#[cfg(all(unix, novarocks_dev_controls))]
async fn exercise_probe_exit(withdraw: bool) {
    use crate::execution::LogicalExecutionRuntimeRegistry;
    use novarocks_cluster_types::{
        InstallationNodeId, NodeVersion, testkit::coordinator_process_id,
    };
    use novarocks_dev_controls::{
        liveness::{PreparedRoleSession, RunnerSession},
        memory::{PROBE_DOMAIN, ProbeControl, ProbePlan, ProbeStep::*, ProbeWindow},
        scope::ProcessBinding,
        session::{DomainGrant, SessionRole},
        testkit::PrivateRoot,
    };
    use novarocks_execution_types::WorkerProcessDescriptor;

    let directory = PrivateRoot::create();
    let mut declaration = directory.declaration(20_000);
    declaration.role = SessionRole::Coordinator;
    let windows = [ProbePlan::PrepareAndTrigger, ProbePlan::Trigger].map(|plan| {
        let token = format!("participant-{plan:?}");
        let path = directory.path().join(&token);
        std::fs::create_dir(&path).unwrap();
        let window = ProbeWindow {
            plan,
            directory: path,
            participants: vec![token.clone()],
        };
        declaration.domain_grants.push(DomainGrant {
            domain: PROBE_DOMAIN.into(),
            grant_id: token,
            parameters: serde_json::to_value(&window).unwrap(),
        });
        window
    });
    let path = directory.path().join("session.json");
    declaration.write_private(&path).unwrap();
    let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator).unwrap();
    let mut runner = RunnerSession::start(declaration).unwrap();
    let mut role = prepared
        .bind(ProcessBinding::Coordinator(coordinator_process_id()))
        .unwrap();
    let control = ProbeControl::bind(role.scope()).unwrap().unwrap();
    let observer = ProbeControl::bind(role.scope()).unwrap().unwrap();
    let mut probes = Some(Probes::new(control));
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let runtime = PendingReader;
    let mut telemetry = ProbeObserver(observer);
    telemetry.observe_probes();
    let mut arbitration = Arbitration::new(
        registry.handle(),
        Default::default(),
        Default::default(),
        telemetry,
    );
    let topology = CoordinatorNodeManager::new_transient_for_test(1);
    let id = worker_process_id();
    let descriptor = WorkerProcessDescriptor::try_new(
        id,
        RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9911).into()),
        RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], 9912).into()),
        "topology-test",
        "test-build",
        NodeVersion::try_new("novarocks-00000071").unwrap(),
        Some(InstallationNodeId::try_new("worker-probe-test").unwrap()),
    )
    .unwrap();
    topology.observe_backend_for_test(&descriptor);
    let (stop, stopped) = watch::channel(false);
    let (publish, _) = watch::channel(Arc::default());
    let mut sampler = Sampler::default();
    let tick = |sampler: &mut Sampler,
                arbitration: &mut Arbitration<ProbeObserver>,
                probes: &mut Option<Probes>| {
        sampler.round(&topology, &publish, arbitration, &runtime, &stopped, probes)
    };
    // Inject each original completion before polling the socket. Preserve
    // the real pending identity, deadline, abort and publication paths.
    let complete = |sampler: &mut Sampler| {
        let pending = &sampler.pending[&id];
        pending.abort.abort();
        let deadline = pending.deadline;
        sampler.complete(Some(Completion {
            id,
            membership: sampler.view.nodes[&id].member.membership,
            at: Instant::now(),
            deadline,
            result: Ok(MemoryInfo {
                process_id: id,
                capacity_bytes: 12,
                accounted_bytes: 0,
                residual_bytes: 0,
                balances: BTreeMap::new(),
            }),
        }));
    };
    let first = &windows[0];
    first.request(Drain).unwrap();
    assert!(tick(&mut sampler, &mut arbitration, &mut probes));
    assert!(sampler.drained() && first.completed(Drain).unwrap());
    for step in [Prepare, Trigger] {
        first.request(step).unwrap();
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        assert_eq!(sampler.pending.len(), 1);
        assert!(!first.completed(step).unwrap());
        let before = sampler.view.version;
        complete(&mut sampler);
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        assert_eq!(sampler.view.version, before + 1);
        assert!(sampler.drained() && first.completed(step).unwrap());
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        assert!(sampler.drained());
    }
    let before = sampler.view.version;
    first.request(Resume).unwrap();
    assert!(tick(&mut sampler, &mut arbitration, &mut probes));
    assert!(first.completed(Resume).unwrap());
    assert_eq!(sampler.calls.len(), 1);
    complete(&mut sampler);
    windows[1].request(Drain).unwrap();
    assert!(tick(&mut sampler, &mut arbitration, &mut probes));
    assert_eq!(sampler.view.version, before + 1);
    assert!(windows[1].completed(Drain).unwrap());
    assert!(sampler.drained());
    if withdraw {
        windows[1].request(Trigger).unwrap();
        windows[1].withdraw().unwrap();
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        assert!(probes.is_none() && sampler.drained());
        assert!(!windows[1].directory.join("Trigger.done").exists());
        assert!(windows[1].completed(Trigger).is_err());
        // The session remains connected. The next original tick is natural.
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
    } else {
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
        assert!(tick(&mut sampler, &mut arbitration, &mut probes));
        assert!(!windows[1].completed(Resume).unwrap());
    }
    assert!(probes.is_none());
    assert_eq!(sampler.calls.len(), 1);
    complete(&mut sampler);
    stop.send_replace(true);
    assert!(!tick(&mut sampler, &mut arbitration, &mut probes));
    assert!(sampler.calls.is_empty());
    let deadline = Instant::now() + Duration::from_secs(5);

    registry.shutdown_until(deadline).await.unwrap();
}

#[cfg(all(unix, novarocks_dev_controls))]
mod observer {
    use crate::cluster_memory::*;
    use std::time::Instant;
    pub(super) struct ProbeObserver(pub(super) novarocks_dev_controls::memory::ProbeControl);
    impl RoundObserver for ProbeObserver {
        #[cfg(novarocks_dev_controls)]
        fn observing(&self) -> bool {
            self.0.active()
        }
        #[cfg(novarocks_dev_controls)]
        fn observe_probes(&mut self) {}
        #[cfg(novarocks_dev_controls)]
        fn end_probes(&mut self) {}
        #[cfg(novarocks_dev_controls)]
        fn probe_participants(&self, _tokens: &[String]) -> bool {
            true
        }
        #[cfg(novarocks_dev_controls)]
        fn unresolved(&mut self) -> bool {
            false
        }
        #[cfg(novarocks_dev_controls)]
        fn time_us(&self, _at: Instant) -> u64 {
            0
        }
        #[cfg(novarocks_dev_controls)]
        fn finish_probes(&mut self, _facts: serde_json::Value) {}

        fn begin(
            &mut self,
            _view: &ClusterMemoryView,
            _fresh: &BTreeSet<WorkerProcessId>,
            _now: Instant,
            _policy: LowMemoryKillerPolicy,
        ) {
        }
        #[cfg(novarocks_dev_controls)]
        fn candidates(&mut self, _stage: Stage, _scores: &Scores, _candidates: &[MemoryCandidate]) {
        }
        fn submission(
            &mut self,
            _candidate: MemoryCandidate,
            _reason: ClusterMemoryFailure,
            _balance: Balance,
            _outcome: &MemoryRequest,
        ) {
        }
        fn wait(&mut self, _query: QueryId, _end: Option<MemoryEnd>, _state: Wait) {}
        fn finish(&mut self, _decision: &Decision<MemoryEndObservation>, _waiting: bool) {}
    }
    #[derive(Clone)]
    pub(super) struct PendingReader;
    impl MemoryReader for PendingReader {
        async fn read(
            &self,
            _endpoint: &RuntimeEndpoint,
            _process_id: WorkerProcessId,
            _deadline: Instant,
        ) -> Result<MemoryInfo, MemoryInfoError> {
            std::future::pending().await
        }
    }
}
#[cfg(all(unix, novarocks_dev_controls))]
use observer::{PendingReader, ProbeObserver};
