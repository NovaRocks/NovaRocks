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

//! Test composition uses the same registry, original obligations and retirement
//! as production. A pending child is never declared exited to clean a fixture.

use super::*;
use crate::{
    FinalNodeExecutionEvidence, HostRejection, NodeExecutionHostInstance,
    NodeExecutionMaterializationControl, SharedFactsRequest,
};
use novarocks_control_runtime::{
    exit_work::{ExitWorkError, ObligatedFuture, run_future},
    history::HistoryCapture,
};
use novarocks_control_runtime_core::identity::Generation;
use novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
#[cfg(test)]
use novarocks_memory::ExternalRef;
use std::{
    future::Future,
    pin::Pin,
    sync::Weak,
    task::{Context, Poll, Waker},
    time::Duration,
};

/// A real, isolated NodeExecution Lifetime owner for adapter and Worker tests.
/// `finish().await` must follow destruction of all granted instances/senders.
/// A timeout or an unresolved original is a fixture failure, never a fake exit.
pub struct NodeExecutionWorkTestOwner {
    registry: NodeExecutionWorkRegistry,
    lifetime: Option<ExitObligation>,
    lifetime_custody: ExitCustody,
    lifetime_report: ReportSlot,
    lifetime_retirement: WorkRetirementObserver,
    sender_parent: Option<(ExitObligation, InstanceWorkIssuer)>,
    finished: bool,
    #[cfg(test)]
    history: HistoryCapture,
}
impl Default for NodeExecutionWorkTestOwner {
    fn default() -> Self {
        Self::new()
    }
}
impl NodeExecutionWorkTestOwner {
    pub fn new() -> Self {
        Self::new_for(NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(8761, 8762), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ))
    }

    pub fn new_for(node_execution: NodeExecutionRef) -> Self {
        let history = HistoryCapture::new(256);
        let ledger = RuntimeLedger::with_history(Default::default(), history.clone());
        let generation = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let mut reserved = scope
            .reserve_next(
                generation,
                ReservationResources::new(
                    Default::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        completions: 1,
                        captures: 1,
                        ..Default::default()
                    },
                ),
                WorkKind::Cleanup,
                WorkAdmission::External,
            )
            .unwrap();
        let lifetime_report = ReportSlot::reserve_next(
            &mut reserved,
            generation,
            1,
            [(OBSERVER, ConsumerKind::Observer)],
        )
        .unwrap();
        let (work, capacity) = reserved.bind(WorkKind::Cleanup).unwrap();
        let parent = Parent::from_work(&work).unwrap();
        let lifetime_retirement = work.retirement_observer();
        let (lifetime_custody, mut lifetime) = ExitCustody::from_admitted(adopt_reported_work(
            work,
            capacity,
            lifetime_report.clone(),
        ));
        lifetime.start().unwrap();
        let registry = NodeExecutionWorkRegistry(Arc::new(Inner {
            ledger,
            scope,
            node_execution,
            lifetime: parent,
            // Tests poll actual retirement directly; they do not invent an
            // Actor registration or substitute notification for real exit.
            wake: None,
            health: Arc::new(ExecutionHealth::new()),
            state: Mutex::new(State {
                entries: BTreeMap::new(),
                retained: None,
                scan_requested: false,
                scan_upper: None,
                scan_after: None,
                delivery_failure: None,
                delivery_failure_reported: false,
            }),
        }));
        Self {
            registry,
            lifetime: Some(lifetime),
            lifetime_custody,
            lifetime_report,
            lifetime_retirement,
            sender_parent: None,
            finished: false,
            #[cfg(test)]
            history,
        }
    }

    pub fn instance(&self) -> NodeExecutionInstanceGrant {
        self.registry.issue_instance().expect("live test Lifetime")
    }

    /// Issues under an actual started instance held by this fixture until its
    /// original RF sender children have all retired from the real registry.
    pub fn runtime_filter_sender(&mut self) -> RuntimeFilterSenderWork {
        if self.sender_parent.is_none() {
            let (mut work, issuer) = self.instance().into_parts();
            work.start().expect("test sender instance starts once");
            self.sender_parent = Some((work, issuer));
        }
        self.sender_parent
            .as_ref()
            .expect("original test sender instance")
            .1
            .runtime_filter_sender()
            .expect("live test sender instance")
    }

    /// Makes bounded progress using actual reports, custody and original
    /// header observations. False means an original capture is still live.
    pub fn poll_finish(&mut self) -> Result<bool, NodeExecutionWorkError> {
        if self.finished {
            return Ok(true);
        }
        // This fixture has no Actor wake endpoint. Its explicit caller polls
        // actual originals; production instead requests sweeps on real events.
        self.registry.request_scan();
        self.registry.retire_ready(64)?;
        if let Some((_, issuer)) = &self.sender_parent {
            let children_live = self
                .registry
                .0
                .state
                .lock()
                .expect("test original registry lock")
                .entries
                .values()
                .any(|entry| entry.parent == issuer.parent.work.work);
            if !children_live {
                self.sender_parent
                    .take()
                    .expect("same original sender parent")
                    .0
                    .exited()?;
                self.registry.request_scan();
                self.registry.retire_ready(64)?;
            }
        }
        if !self
            .registry
            .0
            .state
            .lock()
            .expect("test original registry lock")
            .entries
            .is_empty()
        {
            return Ok(false);
        }
        if let Some(lifetime) = self.lifetime.take() {
            lifetime.exited()?;
            self.lifetime_report.consume(OBSERVER)?;
        }
        if (self.lifetime_custody.phase() != ExitCustodyPhase::Retired
            && !self.lifetime_custody.try_retire()?)
            || !self
                .registry
                .0
                .ledger
                .reap_observed_header(&self.lifetime_retirement)?
        {
            return Ok(false);
        }
        self.registry.0.scope.close_external()?;
        self.registry
            .0
            .ledger
            .remove_scope(self.registry.0.scope.id())?;
        self.finished = true;
        assert!(self.registry.0.ledger.is_empty());
        Ok(true)
    }

    pub async fn finish(mut self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.poll_finish().expect("original test work must resolve") {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("original test work did not actually exit");
        assert!(self.registry.0.ledger.is_empty());
    }
}

type TestInstanceFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
struct TestWorkNotify(NodeExecutionWorkWake);
impl Drop for TestWorkNotify {
    fn drop(&mut self) {
        self.0.notify();
    }
}
struct TestNodeExecutionInstance {
    inner: Weak<dyn NodeExecutionHostInstance>,
    // Field order matters: destroy the actual owned inner capture and settle
    // its obligation before notifying, including an explicit Drop panic.
    _work: Mutex<ObligatedFuture<TestInstanceFuture>>,
    _wake: TestWorkNotify,
}
impl NodeExecutionInstanceGrant {
    pub fn bind_test_instance(
        self,
        inner: Arc<dyn NodeExecutionHostInstance>,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, NodeExecutionWorkError> {
        if self.node_execution() != inner.node_execution() {
            return Err(RuntimeError::Scope(
                novarocks_control_runtime_core::scope::ScopeError::InvalidTransition,
            )
            .into());
        }
        let panic = self
            .issuer
            .registry
            .0
            .state
            .lock()
            .expect("test original registry lock")
            .entries
            .get(&self.issuer.parent.work.work)
            .expect("same original granted instance")
            .panic
            .clone();
        let wake = TestWorkNotify(NodeExecutionWorkWake {
            registry: self.issuer.registry.clone(),
        });
        let weak = Arc::downgrade(&inner);
        let (work, _) = self.into_parts();
        let capture: TestInstanceFuture = Box::pin(async move {
            std::future::pending::<()>().await;
            drop(inner);
        });
        let mut work = run_future(work, capture, panic);
        match Pin::new(&mut work).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Pending => Ok(Arc::new(TestNodeExecutionInstance {
                inner: weak,
                _work: Mutex::new(work),
                _wake: wake,
            })),
            Poll::Ready(Err(ExitWorkError::NotStarted(error) | ExitWorkError::Exit(error))) => {
                Err(error.into())
            }
            Poll::Ready(Ok(())) => unreachable!("test instance remains live until actual Drop"),
        }
    }
}
impl NodeExecutionHostInstance for TestNodeExecutionInstance {
    fn node_execution(&self) -> NodeExecutionRef {
        self.inner
            .upgrade()
            .expect("live original test instance")
            .node_execution()
    }
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        self.inner
            .upgrade()
            .expect("live original test instance")
            .materialize(request, control)
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        self.inner
            .upgrade()
            .expect("live original test instance")
            .release()
    }
    fn advance_shared_domain(
        &self,
        domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.inner
            .upgrade()
            .expect("live original test instance")
            .advance_shared_domain(domain)
    }
}

#[cfg(test)]
mod evidence {
    use super::*;
    use novarocks_control_runtime::exit_work::ForwardedWorkPanic;
    use novarocks_control_runtime_core::history::HistoryFact;
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Condvar,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    #[tokio::test]
    async fn unused_original_grants_retire_without_consuming_an_unfilled_report() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let history = owner.history.clone();
        drop(owner.instance());
        drop(owner.runtime_filter_sender());
        owner.finish().await;
        let facts = history.drain(256);
        assert!(facts.complete);
        assert!(
            !facts
                .entries
                .iter()
                .any(|entry| matches!(entry.fact, HistoryFact::WorkUnresolved { .. }))
        );
        assert_eq!(
            facts
                .entries
                .iter()
                .filter(|entry| matches!(entry.fact, HistoryFact::WorkRetired { .. }))
                .count(),
            4
        );
        assert_eq!(
            facts
                .entries
                .iter()
                .filter(|entry| matches!(entry.fact, HistoryFact::ScopeRemoved { .. }))
                .count(),
            1
        );
    }

    struct MetadataInstance {
        node_execution: NodeExecutionRef,
        custody: ExitCustody,
        dropped: Arc<AtomicBool>,
        releases: Arc<AtomicUsize>,
    }
    impl Drop for MetadataInstance {
        fn drop(&mut self) {
            assert!(!self.custody.captures_exited());
            self.dropped.store(true, Ordering::SeqCst);
        }
    }
    impl NodeExecutionHostInstance for MetadataInstance {
        fn node_execution(&self) -> NodeExecutionRef {
            self.node_execution
        }
        fn materialize(
            &self,
            _: SharedFactsRequest<'_>,
            _: &dyn NodeExecutionMaterializationControl,
        ) -> Result<(), HostRejection> {
            unreachable!("metadata-only test instance")
        }
        fn release(&self) -> FinalNodeExecutionEvidence {
            self.releases.fetch_add(1, Ordering::SeqCst);
            FinalNodeExecutionEvidence::none()
        }
        fn advance_shared_domain(
            &self,
            _: &NodeExecutionDomainUpdate,
        ) -> Result<(), HostRejection> {
            unreachable!("metadata-only test instance")
        }
    }

    #[tokio::test]
    async fn test_instance_delegates_and_exits_only_after_its_original_capture_drops() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let grant = owner.instance();
        let custody = owner.registry.0.state.lock().unwrap().entries
            [&grant.issuer.parent.work.work]
            .custody
            .clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let releases = Arc::new(AtomicUsize::new(0));
        let instance = grant
            .bind_test_instance(Arc::new(MetadataInstance {
                node_execution: owner.registry.0.node_execution,
                custody: custody.clone(),
                dropped: dropped.clone(),
                releases: releases.clone(),
            }))
            .unwrap();
        assert_eq!(instance.node_execution(), owner.registry.0.node_execution);
        instance.release();
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        assert_eq!(custody.phase(), ExitCustodyPhase::Started);
        let copy = instance.clone();
        drop(instance);
        assert!(!owner.poll_finish().unwrap());
        assert!(!dropped.load(Ordering::SeqCst));
        drop(copy);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(custody.phase(), ExitCustodyPhase::Exited);
        owner.finish().await;
        assert_eq!(custody.phase(), ExitCustodyPhase::Retired);
    }

    #[tokio::test]
    async fn original_sender_header_retires_before_its_instance_and_lifetime() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let history = owner.history.clone();
        let lifetime = owner.registry.0.lifetime.work.work;
        let grant = owner.instance();
        let instance = grant.issuer.parent.work.work;
        let (mut instance_work, issuer) = grant.into_parts();
        instance_work.start().unwrap();
        let sender = issuer.runtime_filter_sender().unwrap();
        let sender_id = *owner
            .registry
            .0
            .state
            .lock()
            .unwrap()
            .entries
            .last_key_value()
            .unwrap()
            .0;
        let inventory = owner.registry.0.scope.work_inventory().unwrap();
        let instance_entry = inventory
            .entries
            .iter()
            .find(|entry| entry.work == instance)
            .unwrap();
        let sender_entry = inventory
            .entries
            .iter()
            .find(|entry| entry.work == sender_id)
            .unwrap();
        assert_eq!(instance_entry.parent, Some(lifetime));
        assert_eq!(
            instance_entry.label,
            Some(work_labels::NODE_EXECUTION_INSTANCE)
        );
        assert_eq!(sender_entry.parent, Some(instance));
        assert_eq!(sender_entry.label, Some(work_labels::RUNTIME_FILTER_SENDER));
        assert_eq!(
            inventory.live_by_label[work_labels::NODE_EXECUTION_INSTANCE],
            1
        );
        assert_eq!(
            inventory.live_by_label[work_labels::RUNTIME_FILTER_SENDER],
            1
        );
        instance_work.exited().unwrap();
        assert!(!owner.poll_finish().unwrap());
        assert!(
            owner
                .registry
                .0
                .state
                .lock()
                .unwrap()
                .entries
                .contains_key(&instance)
        );
        // This child was truly unused: its own grant destructor revokes it.
        drop(sender);
        owner.finish().await;
        let facts = history.drain(256);
        assert!(facts.complete);
        let retired: Vec<_> = facts
            .entries
            .iter()
            .filter_map(|entry| match entry.fact {
                HistoryFact::WorkRetired { work, .. } => Some(work),
                _ => None,
            })
            .collect();
        assert_eq!(retired, [sender_id, instance, lifetime]);
    }

    #[tokio::test]
    async fn original_sender_delivery_failure_is_consumed_before_independent_exit() {
        use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
        use novarocks_memory_failure::GrowthFailure;

        let mut owner = NodeExecutionWorkTestOwner::new();
        let sender = owner.runtime_filter_sender();
        let report = sender.delivery_failure_reporter();
        let (mut work, _, wake) = sender.into_parts();
        work.start().unwrap();
        let manager = LocalMemoryManager::for_worker(4096, 0, 512).unwrap();
        let query = manager.open_query(ExternalRef::new(731, 65), None).unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap();
        let cause = scope.growth().set_bytes(513).unwrap_err();
        let failure = SharedFailureCause::new(GrowthFailure(cause));
        report(failure.clone());
        assert_eq!(
            owner.registry.take_delivery_failure(),
            Some(failure.clone())
        );
        report(failure);
        assert_eq!(owner.registry.take_delivery_failure(), None);
        assert!(
            !owner.poll_finish().unwrap(),
            "the original sender still owes its real exit"
        );
        work.exited().unwrap();
        wake.notify();
        owner.finish().await;
    }

    /// The original instance's missing exit stays in its own slot while the
    /// same registry can admit and retire later independent instance grants.
    #[test]
    fn unknown_instance_keeps_its_original_parent_and_allows_sibling_progress() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let (mut work, _) = owner.instance().into_parts();
        work.start().unwrap();
        drop(work);
        assert!(!owner.poll_finish().unwrap());
        assert!(owner.registry.take_delivery_failure().is_some());
        let (mut next, _) = owner.instance().into_parts();
        next.start().unwrap();
        next.exited().unwrap();
        owner.registry.request_scan();
        assert_eq!(owner.registry.retire_ready(1), Ok(0));
        assert_eq!(owner.registry.retire_ready(1), Ok(1));
        assert!(!owner.poll_finish().unwrap());
        assert!(owner.registry.take_delivery_failure().is_none());
        let state = owner.registry.0.state.lock().unwrap();
        assert_eq!(state.entries.len(), 1);
        assert_eq!(
            state.entries.first_key_value().unwrap().1.custody.phase(),
            ExitCustodyPhase::Unresolved
        );
        drop(state);
        let _retained = std::mem::ManuallyDrop::new(owner);
    }

    #[tokio::test]
    async fn original_sender_panic_parks_only_its_own_record_until_payload_is_taken() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let sender = owner.runtime_filter_sender();
        let (work, panic, wake) = sender.into_parts();
        let mut future = run_future(
            work,
            async { panic!("original RF sender panic") },
            panic.clone(),
        );
        let marker = catch_unwind(AssertUnwindSafe(|| {
            Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop()))
        }))
        .unwrap_err();
        assert!(marker.is::<ForwardedWorkPanic>());
        drop(future);
        wake.notify();
        assert!(!owner.poll_finish().unwrap());
        assert!(owner.registry.take_delivery_failure().is_some());
        assert_eq!(owner.registry.0.scope.snapshot().unwrap().unresolved, 0);
        assert!(panic.has_panic());
        assert_eq!(
            panic.take().unwrap().downcast_ref::<&str>(),
            Some(&"original RF sender panic")
        );
        assert!(!panic.has_panic());
        owner.finish().await;
    }

    #[test]
    fn explicit_sender_capture_panic_retains_the_original_unknown_in_inventory() {
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("original RF capture Drop panic");
            }
        }
        let mut owner = NodeExecutionWorkTestOwner::new();
        let (work, panic, wake) = owner.runtime_filter_sender().into_parts();
        let capture = PanicOnDrop;
        let future = run_future(
            work,
            async move {
                let _capture = capture;
                std::future::pending::<()>().await;
            },
            panic.clone(),
        );
        let marker = catch_unwind(AssertUnwindSafe(|| drop(future))).unwrap_err();
        assert!(marker.is::<ForwardedWorkPanic>());
        wake.notify();
        assert!(!owner.poll_finish().unwrap());
        assert!(owner.registry.take_delivery_failure().is_some());
        assert_eq!(
            panic.take().unwrap().downcast_ref::<&str>(),
            Some(&"original RF capture Drop panic")
        );
        assert!(!owner.poll_finish().unwrap());
        // Newer live originals cannot hide this older Unknown behind a fixed
        // reverse prefix when the actual production turn budget is smaller.
        let newer: Vec<_> = (0..4).map(|_| owner.runtime_filter_sender()).collect();
        owner.registry.request_scan();
        assert_eq!(owner.registry.retire_ready(1), Ok(0));
        assert_eq!(owner.registry.retire_ready(1), Ok(0));
        drop(newer);
        let mut reaped = 0;
        for _ in 0..12 {
            reaped += owner.registry.retire_ready(1).unwrap();
        }
        assert_eq!(reaped, 4, "newer senders retire past the parked original");
        let inventory = owner.registry.0.scope.work_inventory().unwrap();
        let sender = inventory
            .entries
            .iter()
            .find(|entry| entry.label == Some(work_labels::RUNTIME_FILTER_SENDER))
            .unwrap();
        assert!(sender.unresolved);
        assert!(!sender.body_exited);
        assert!(!sender.captures_exited);
        assert_eq!(
            inventory.unresolved_by_label[work_labels::RUNTIME_FILTER_SENDER],
            1
        );
        assert_eq!(owner.lifetime_custody.phase(), ExitCustodyPhase::Started);
        assert!(owner.registry.0.health.failure().is_some());
        // This intentional destructor defect cannot retire. Retain its actual
        // Lifetime owner as production must, rather than forging fixture exit
        // or silently dropping its still-required parent obligation.
        let _retained_original = std::mem::ManuallyDrop::new(owner);
    }

    #[tokio::test]
    async fn bounded_sweeps_reach_older_ready_work_and_quiesce_with_newer_live_work() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let older = owner.runtime_filter_sender();
        let older_id = *owner
            .registry
            .0
            .state
            .lock()
            .unwrap()
            .entries
            .last_key_value()
            .unwrap()
            .0;
        let mut newer: Vec<_> = (0..4).map(|_| owner.runtime_filter_sender()).collect();
        drop(older);
        // Visit the started instance, then the older ready child. Four newer
        // live children exceed this budget but cannot consume every turn.
        assert_eq!(owner.registry.retire_ready(1), Ok(0));
        let frozen_upper = owner.registry.0.state.lock().unwrap().scan_upper;
        newer.push(owner.runtime_filter_sender());
        assert_eq!(
            owner.registry.0.state.lock().unwrap().scan_upper,
            frozen_upper
        );
        assert_eq!(owner.registry.retire_ready(1), Ok(1));
        assert!(
            !owner
                .registry
                .0
                .state
                .lock()
                .unwrap()
                .entries
                .contains_key(&older_id)
        );
        let pending = || {
            let state = owner.registry.0.state.lock().unwrap();
            state.scan_requested || state.scan_upper.is_some()
        };
        let mut turns = 0;
        while pending() {
            assert!(
                turns < 16,
                "a live original cannot cause an endless self-wake sweep"
            );
            owner.registry.retire_ready(1).unwrap();
            turns += 1;
        }
        // No new event: repeated advance/teardown calls must not reopen a pass.
        for _ in 0..4 {
            assert_eq!(owner.registry.retire_ready(1), Ok(0));
            assert!(!pending());
        }
        assert_eq!(owner.registry.0.state.lock().unwrap().entries.len(), 6);
        drop(newer);
        owner.finish().await;
    }

    struct BlockingDrop {
        started: Option<tokio::sync::oneshot::Sender<()>>,
        released: Arc<(Mutex<bool>, Condvar)>,
        destroyed: Arc<AtomicBool>,
    }
    impl Drop for BlockingDrop {
        fn drop(&mut self) {
            self.started.take().unwrap().send(()).unwrap();
            let (lock, changed) = &*self.released;
            let (released, _) = changed
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(3), |released| {
                    !*released
                })
                .unwrap();
            assert!(*released, "test must release the actual capture destructor");
            self.destroyed.store(true, Ordering::SeqCst);
        }
    }
    struct PendingSender {
        started: Option<tokio::sync::oneshot::Sender<()>>,
        _capture: BlockingDrop,
    }
    impl Future for PendingSender {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            if let Some(started) = self.started.take() {
                started.send(()).unwrap();
            }
            Poll::Pending
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_sender_cannot_finish_while_its_actual_capture_destructor_is_live() {
        let mut owner = NodeExecutionWorkTestOwner::new();
        let (work, panic, wake) = owner.runtime_filter_sender().into_parts();
        let custody = owner
            .registry
            .0
            .state
            .lock()
            .unwrap()
            .entries
            .last_key_value()
            .unwrap()
            .1
            .custody
            .clone();
        let (poll_tx, poll_rx) = tokio::sync::oneshot::channel();
        let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
        let released = Arc::new((Mutex::new(false), Condvar::new()));
        let destroyed = Arc::new(AtomicBool::new(false));
        let future = PendingSender {
            started: Some(poll_tx),
            _capture: BlockingDrop {
                started: Some(drop_tx),
                released: released.clone(),
                destroyed: destroyed.clone(),
            },
        };
        let task = tokio::spawn(async move {
            let _wake = TestWorkNotify(wake);
            run_future(work, future, panic).await
        });
        poll_rx.await.unwrap();
        assert!(!owner.poll_finish().unwrap());
        task.abort();
        drop_rx.await.unwrap();
        assert!(!destroyed.load(Ordering::SeqCst));
        assert!(!custody.captures_exited());
        assert!(!owner.poll_finish().unwrap());
        {
            let (lock, changed) = &*released;
            *lock.lock().unwrap() = true;
            changed.notify_all();
        }
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(destroyed.load(Ordering::SeqCst));
        assert_eq!(custody.phase(), ExitCustodyPhase::Exited);
        owner.finish().await;
        assert_eq!(custody.phase(), ExitCustodyPhase::Retired);
    }
}

#[tokio::test]
async fn replacement_node_execution_accounts_for_output_ownership_and_bare_residual() {
    use novarocks_memory::{
        AttemptMemoryLimit, GrowthError, LocalMemoryManager, MemoryConsumer, QueryMemoryError,
        attribution::AttributingAllocator,
    };
    use std::alloc::System;

    const MIB: u64 = 1024 * 1024;
    let query = QueryId::new(18, 19);
    let memory_id = ExternalRef::new(query.high() as u64, query.low() as u64);
    let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let owner = |attempt| {
        NodeExecutionWorkTestOwner::new_for(NodeExecutionRef::new(
            QueryExecutionId::new(query, AttemptId::new(attempt).unwrap()).unwrap(),
            coordinator,
            backend,
        ))
    };
    for (retained, requested) in [(60 * MIB, 60 * MIB), (70 * MIB, 50 * MIB)] {
        for retain_output in [false, true] {
            let manager = LocalMemoryManager::for_worker(400 * MIB, 0, 100 * MIB).unwrap();
            let allocator = AttributingAllocator::new(System);
            let original = owner(1);
            let (mut old_exit, old) = original.instance().into_parts();
            old_exit.start().unwrap();
            let original_query = manager.open_query(memory_id, None).unwrap();
            assert!(matches!(
                manager.open_query(memory_id, Some(90 * MIB)),
                Err(QueryMemoryError::LimitMismatch { .. })
            ));
            let scope = original_query
                .open_memory_context(
                    &Arc::new(AttemptMemoryLimit::new()),
                    MemoryConsumer::Stage(1),
                )
                .unwrap();
            let backing = AttributedBacking::allocate(&scope, &allocator, retained);
            let output_owner = retain_output.then(|| scope.clone());
            assert_eq!(original_query.accounted_bytes(), retained as i64);
            old_exit.exited().unwrap();
            original.finish().await;
            drop((old, scope));

            let replacement = owner(2);
            let (mut next_exit, next) = replacement.instance().into_parts();
            next_exit.start().unwrap();
            let replacement_query = manager.open_query(memory_id, Some(100 * MIB)).unwrap();
            assert!(replacement_query.same_query(&original_query));
            let replacement_scope = replacement_query
                .open_memory_context(
                    &Arc::new(AttemptMemoryLimit::new()),
                    MemoryConsumer::Stage(1),
                )
                .unwrap();
            let pool = manager.pool().unwrap();
            assert_eq!(pool.accounted_bytes(), retained as i64);
            if let Some(alias) = output_owner {
                assert_eq!(pool.residual_bytes(), 0);
                assert!(matches!(
                    replacement_scope.growth().set_bytes(requested),
                    Err(GrowthError::QueryLimit { allocated, .. }) if allocated == retained as i64
                ));
                drop(alias);
            }
            assert_eq!(pool.residual_bytes(), retained as i64);
            assert_eq!(replacement_query.accounted_bytes(), 0);
            let mut credit = replacement_scope.growth();
            credit.set_bytes(requested).unwrap();
            assert_eq!(pool.accounted_bytes(), (retained + requested) as i64);
            drop(backing);
            assert_eq!(allocator.snapshot().live_bytes, 0);
            assert_eq!(pool.residual_bytes(), 0);
            assert_eq!(pool.accounted_bytes(), requested as i64);
            drop((credit, replacement_scope));
            assert_eq!(pool.accounted_bytes(), 0);
            next_exit.exited().unwrap();
            replacement.finish().await;
            drop(next);
        }
    }
}

#[cfg(test)]
struct AttributedBacking<'a> {
    allocator: &'a novarocks_memory::attribution::AttributingAllocator<std::alloc::System>,
    ptr: std::ptr::NonNull<u8>,
    layout: std::alloc::Layout,
}

#[cfg(test)]
impl<'a> AttributedBacking<'a> {
    fn allocate(
        scope: &novarocks_memory::MemoryTrackingContext,
        allocator: &'a novarocks_memory::attribution::AttributingAllocator<std::alloc::System>,
        charged_bytes: u64,
    ) -> Self {
        use novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES;
        use std::alloc::{GlobalAlloc, Layout};

        let payload = usize::try_from(charged_bytes).unwrap() - ATTRIBUTION_TOKEN_BYTES;
        let layout = Layout::from_size_align(payload, 8).unwrap();
        let pointer = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        Self {
            allocator,
            ptr: std::ptr::NonNull::new(pointer).expect("the test allocation must succeed"),
            layout,
        }
    }
}

#[cfg(test)]
impl Drop for AttributedBacking<'_> {
    fn drop(&mut self) {
        use std::alloc::GlobalAlloc;
        // SAFETY: the backing exclusively owns the allocation and original layout.
        unsafe { self.allocator.dealloc(self.ptr.as_ptr(), self.layout) };
    }
}
