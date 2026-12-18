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

mod source_storage;

use super::*;
use bytes::Bytes;
use novarocks_control_runtime::transaction::RuntimeLedger;
use novarocks_control_runtime_core::capacity::ResourceVector;
use novarocks_control_runtime_core::{
    completion::ConsumerKind,
    identity::{ConsumerId, Generation},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{CreationContent, FrozenBytes};
use std::sync::atomic::{AtomicUsize, Ordering};

fn generation() -> Generation {
    Generation::new(1).unwrap()
}
fn core() -> ConsumerId {
    ConsumerId::new(1).unwrap()
}
fn observer() -> ConsumerId {
    ConsumerId::new(2).unwrap()
}
fn identity(n: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(7401, 7402), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
struct Pending;
impl TaskPendingNotice for Pending {
    fn pending(&self) {}
}
#[derive(Debug)]
struct Assignment(Arc<AtomicUsize>);
impl Drop for Assignment {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl CreationContent for Assignment {
    fn encoded_len(&self) -> usize {
        1
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn into_stored(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}
fn input(drops: Arc<AtomicUsize>) -> TaskCreationInput {
    TaskCreationInput::new(
        FrozenBytes::freeze(Bytes::from_static(b"actual-plan")),
        Box::new(Assignment(drops)),
    )
}
struct Fixture {
    usage: Arc<crate::control_runtime::node_metrics::PreparationUsage>,
    ledger: RuntimeLedger,
    scopes: Vec<ScopeHandle>,
}
impl Fixture {
    fn new() -> Self {
        Self {
            ledger: RuntimeLedger::new(ResourceVector::default()),
            scopes: Vec::new(),
            usage: Arc::default(),
        }
    }
    fn scope(&mut self) -> ScopeHandle {
        let scope = self.ledger.open_scope_next(None, generation()).unwrap();
        self.scopes.push(scope.clone());
        scope
    }
    fn admitted(
        &self,
        scope: &ScopeHandle,
        n: u32,
        input: TaskCreationInput,
    ) -> (PreparationCustody, PreparationJob) {
        let (work, mut capacity) = scope
            .reserve_next(
                generation(),
                novarocks_control_runtime_core::capacity::ReservationResources::new(
                    ResourceVector::default(),
                    novarocks_control_runtime_core::owned_storage::OwnedSlotNeed {
                        work_headers: 1,
                        completions: 2,
                        captures: 1,
                        ..novarocks_control_runtime_core::owned_storage::OwnedSlotNeed::default()
                    },
                ),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let mut report = || {
            ReportSlot::reserve_next(
                &mut capacity,
                generation(),
                2,
                [
                    (
                        core(),
                        ConsumerKind::Owner {
                            scope: scope.id(),
                            generation: generation(),
                        },
                    ),
                    (observer(), ConsumerKind::Observer),
                ],
            )
            .unwrap()
        };
        let reports = [report(), report()];
        let (owner, job) = PreparationCustody::from_admitted(
            PreparationBinding {
                stop: crate::task_port::TaskStopSignal::initial(identity(n)),
                pending: Arc::new(Pending),
                health: Arc::new(ExecutionHealth::default()),
            },
            work,
            capacity,
            reports,
            input,
        );
        job.observe_handoff(self.usage.observe(10));
        (owner, job)
    }
    fn release(&self, owner: &PreparationCustody) {
        assert!(owner.host_borrowers_exited());
        assert!(owner.publish_whole_exit().unwrap());
        for report in [owner.body_report(), owner.exit_report()] {
            report.consume(core()).unwrap();
            report.consume(observer()).unwrap();
        }
        let mut bundle = owner
            .take_after_exit()
            .unwrap()
            .expect("whole exited original bundle");
        assert!(bundle.resources().unwrap().quota.is_empty());
        let resources = bundle.resources().unwrap();
        bundle.release_quota(&resources.quota).unwrap();
        bundle.finish().unwrap();
    }
    fn finish(self) {
        for scope in self.scopes {
            self.ledger.reap_scope_ready(scope.id(), 16).unwrap();
            scope.close_external().unwrap();
            self.ledger.remove_scope(scope.id()).unwrap();
        }
        assert!(self.ledger.is_empty());
    }
}
#[test]
fn body_slot_reuse_does_not_return_preparation_capacity_before_whole_exit_and_consumption() {
    let mut fixture = Fixture::new();
    let a = fixture.scope();
    let b = fixture.scope();
    let drops = Arc::new(AtomicUsize::new(0));
    let (owner_a, job_a) = fixture.admitted(&a, 1, input(drops.clone()));
    let (owner_b, job_b) = fixture.admitted(&b, 2, input(drops.clone()));
    // Work IDs are scope-local; both original queue entries deliberately use 1.
    assert_eq!(job_a.key().1, job_b.key().1);
    let original = owner_a
        .0
        .state
        .lock()
        .unwrap()
        .capacity
        .as_ref()
        .unwrap()
        .id();
    let queue = PreparationQueue::new(2, 1, 1);
    queue
        .enqueue(job_a)
        .unwrap_or_else(|_| panic!("first Accepted enqueue"));
    queue
        .enqueue(job_b)
        .unwrap_or_else(|_| panic!("second Accepted enqueue"));
    let running = queue.pop().unwrap();
    assert!(queue.pop().is_none());
    let mut child = match running.run(|input, parent| {
        drop(input);
        let (mut child, capacity) = parent
            .derive(WorkKind::Cleanup)
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        child.start().unwrap();
        (child, capacity)
    }) {
        PreparationOutcome::Returned(child) => child,
        _ => panic!("actual first body"),
    };
    assert!(!owner_a.publish_whole_exit().unwrap());
    assert_eq!(fixture.usage.live.load(Ordering::Relaxed), 2);
    assert!(matches!(
        queue.pop().unwrap().run(|input, _| drop(input)),
        PreparationOutcome::Returned(())
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    assert!(owner_b.publish_whole_exit().unwrap());
    assert_eq!(fixture.usage.bytes.load(Ordering::Relaxed), 20);
    child.0.body_exited().unwrap();
    child.0.captures_exited().unwrap();
    let resources = child.1.resources().unwrap();
    child.1.release_quota(&resources.quota).unwrap();
    child.1.finish().unwrap();
    fixture.ledger.reap_scope_ready(a.id(), 16).unwrap();
    assert!(owner_a.publish_whole_exit().unwrap());
    owner_a.body_report().consume(core()).unwrap();
    owner_a.body_report().consume(observer()).unwrap();
    owner_a.exit_report().consume(core()).unwrap();
    assert!(owner_a.take_after_exit().unwrap().is_none());
    assert_eq!(fixture.usage.live.load(Ordering::Relaxed), 2);
    owner_a.exit_report().consume(observer()).unwrap();
    let mut retained = owner_a.take_after_exit().unwrap().unwrap();
    assert_eq!(retained.id(), original);
    assert_eq!(fixture.usage.live.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.usage.bytes.load(Ordering::Relaxed), 10);
    assert!(retained.resources().unwrap().is_empty());
    assert!(owner_a.take_after_exit().unwrap().is_none());
    fixture.release(&owner_b);
    assert_eq!(fixture.usage.live.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.usage.bytes.load(Ordering::Relaxed), 0);
    let resources = retained.resources().unwrap();
    retained.release_quota(&resources.quota).unwrap();
    retained.finish().unwrap();
    fixture.finish();
}

#[derive(Debug)]
struct ReentrantDrop {
    queue: std::sync::Weak<Queue>,
    drops: Arc<AtomicUsize>,
    expected_origin: novarocks_memory::lane::RecordRef,
}
impl CreationContent for ReentrantDrop {
    fn encoded_len(&self) -> usize {
        1
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn into_stored(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}
impl Drop for ReentrantDrop {
    fn drop(&mut self) {
        let queue = self.queue.upgrade().unwrap();
        assert!(
            queue.state.try_lock().is_ok(),
            "opaque input disposal must not hold the queue lock"
        );
        use novarocks_memory::attribution::AttributingAllocator;
        use std::alloc::{GlobalAlloc, Layout, System};

        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(600, 8).unwrap();
        // Observe the exact request's tagged tail before the original free.
        let origin = unsafe {
            let block = allocator.alloc(layout);
            assert!(!block.is_null());
            let origin = novarocks_memory::lane::RecordRef::read(block.add(layout.size()));
            allocator.dealloc(block, layout);
            origin
        };
        assert_eq!(origin, self.expected_origin);
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn loom_dequeue_and_withdraw_transfer_one_original_and_preserve_the_successor() {
    use loom::sync::{Arc as ModelArc, Mutex as ModelMutex};

    loom::model(|| {
        let mut fixture = Fixture::new();
        let scope = fixture.scope();
        let drops = Arc::new(AtomicUsize::new(0));
        let (first, job) = fixture.admitted(&scope, 1, input(drops.clone()));
        let (next, successor) = fixture.admitted(&scope, 2, input(drops.clone()));
        let key = job.key();
        let next_key = successor.key();
        let queue = PreparationQueue::eligible_fifo(1);
        assert!(queue.enqueue(job).is_ok());
        assert!(queue.enqueue(successor).is_ok());

        // Loom orders the two original queue transactions at their mutex.
        // Neither removal nor dequeue is evidence of actual body exit.
        let model = ModelArc::new(ModelMutex::new(queue.clone()));
        let worker = model.clone();
        let dequeue = loom::thread::spawn(move || worker.lock().unwrap().pop().unwrap());
        let withdraw = loom::thread::spawn(move || model.lock().unwrap().cancel(key.0, key.1));
        let running = dequeue.join().unwrap();
        let cancellation = withdraw.join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(!first.publish_whole_exit().unwrap());
        assert!(!next.publish_whole_exit().unwrap());
        assert!(queue.pop().is_none());
        let run = |item: RunningPreparation| {
            assert!(matches!(
                item.run(|input, _| drop(input)),
                PreparationOutcome::Returned(())
            ));
        };
        let remaining = match cancellation {
            Ok(original) => {
                assert_eq!(original.key(), key);
                assert!(original.dispose());
                running
            }
            Err(FairQueueError::UnknownWork) => {
                assert_eq!(running.key, key);
                run(running);
                queue.pop().expect("the successor remains eligible")
            }
            Err(other) => panic!("unexpected withdrawal error: {other:?}"),
        };
        fixture.release(&first);
        assert_eq!(remaining.key, next_key);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        run(remaining);
        assert!(queue.is_empty());
        fixture.release(&next);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        fixture.finish();
    });
}

#[test]
fn queued_cancel_and_refused_start_dispose_the_original_input_outside_queue_locks() {
    let mut fixture = Fixture::new();
    let scope = fixture.scope();
    let queue = PreparationQueue::new(2, 2, 1);
    let drops = Arc::new(AtomicUsize::new(0));
    use novarocks_memory::{LaneShards, LocalMemoryManager};
    let memory = LocalMemoryManager::for_coordinator(1 << 30);
    let owner_a = memory.create_service_observation();
    let owner_b = memory.create_service_observation();
    let create_input = |owner: &LaneShards| {
        TaskCreationInput::new(
            FrozenBytes::freeze(Bytes::new()),
            Box::new(ReentrantDrop {
                queue: Arc::downgrade(&queue.0),
                drops: drops.clone(),
                expected_origin: owner.explicit_owner().reference().unwrap(),
            }),
        )
    };
    let (a, mut job_a) = fixture.admitted(&scope, 1, create_input(&owner_a));
    job_a.set_memory_observation(Some(owner_a.clone()));
    let (b, mut job_b) = fixture.admitted(&scope, 2, create_input(&owner_b));
    job_b.set_memory_observation(Some(owner_b.clone()));
    let key = job_a.key();
    queue
        .enqueue(job_a)
        .unwrap_or_else(|_| panic!("first queue"));
    queue
        .enqueue(job_b)
        .unwrap_or_else(|_| panic!("second queue"));
    let canceled = queue.cancel(key.0, key.1).unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(!a.publish_whole_exit().unwrap());
    assert!(owner_b.run(|| canceled.dispose()));
    scope.request_stop().unwrap();
    let refused = queue.pop().unwrap();
    match owner_a.run(|| refused.run(|_, _| panic!("stopped queued work cannot start"))) {
        PreparationOutcome::StartRefused(RuntimeError::Scope(
            novarocks_control_runtime_core::scope::ScopeError::Stopped,
        )) => {}
        _ => panic!("actual current start fence"),
    }
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    fixture.release(&a);
    fixture.release(&b);
    fixture.finish();
}

#[test]
fn lost_job_authority_keeps_its_actual_input_work_and_charges_unresolved() {
    let mut fixture = Fixture::new();
    let scope = fixture.scope();
    let drops = Arc::new(AtomicUsize::new(0));
    let (owner, job) = fixture.admitted(&scope, 1, input(drops.clone()));
    drop(job);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.ledger.unresolved_work(), vec![owner.key()]);
    assert_eq!(fixture.usage.bytes.load(Ordering::Relaxed), 10);
    assert!(!owner.publish_whole_exit().unwrap());
    assert!(owner.take_after_exit().unwrap().is_none());
    assert!(scope.close_external().is_ok());
    assert!(!scope.join_ready().unwrap());
    // Deliberately unresolved physical custody retains itself; no fictitious
    // cleanup/exit is introduced to make teardown report empty.
}

#[derive(Debug)]
struct PanicGraph(Arc<AtomicUsize>);
impl Drop for PanicGraph {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Debug)]
struct PanickingInput(Arc<AtomicUsize>);
impl CreationContent for PanickingInput {
    fn encoded_len(&self) -> usize {
        1
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn into_stored(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}
impl Drop for PanickingInput {
    fn drop(&mut self) {
        std::panic::panic_any(PanicGraph(self.0.clone()));
    }
}
#[test]
fn input_destructor_panic_retains_unknown_work_and_payload_while_other_context_progresses() {
    let mut fixture = Fixture::new();
    let a = fixture.scope();
    let b = fixture.scope();
    let payload_drops = Arc::new(AtomicUsize::new(0));
    let bad_input = TaskCreationInput::new(
        FrozenBytes::freeze(Bytes::new()),
        Box::new(PanickingInput(payload_drops.clone())),
    );
    let (bad, bad_job) = fixture.admitted(&a, 1, bad_input);
    let (good, good_job) = fixture.admitted(&b, 2, input(Arc::new(AtomicUsize::new(0))));
    let queue = PreparationQueue::new(2, 1, 1);
    queue
        .enqueue(bad_job)
        .unwrap_or_else(|_| panic!("bad original job"));
    queue
        .enqueue(good_job)
        .unwrap_or_else(|_| panic!("good original job"));
    assert!(matches!(
        queue.pop().unwrap().run(|input, _| drop(input)),
        PreparationOutcome::Unresolved
    ));
    assert_eq!(
        payload_drops.load(Ordering::SeqCst),
        0,
        "the caught opaque panic is still in original custody"
    );
    assert!(!bad.host_borrowers_exited());
    assert!(!bad.publish_whole_exit().unwrap());
    assert!(bad.take_after_exit().unwrap().is_none());
    assert_eq!(fixture.ledger.unresolved_work(), vec![bad.key()]);
    assert!(matches!(
        queue.pop().unwrap().run(|input, _| drop(input)),
        PreparationOutcome::Returned(())
    ));
    fixture.release(&good);
    assert_eq!(fixture.usage.live.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.usage.bytes.load(Ordering::Relaxed), 10);
    assert!(bad.0.state.lock().unwrap().body_exited);
    assert!(!bad.0.state.lock().unwrap().captures_exited);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 0);
}

#[test]
fn never_invoked_host_body_needs_no_late_cleanup_derivation_or_connector_hook() {
    let mut fixture = Fixture::new();
    let scope = fixture.scope();
    let drops = Arc::new(AtomicUsize::new(0));
    let (owner, job) = fixture.admitted(&scope, 1, input(drops.clone()));
    let children = Arc::new(crate::task_preparation::TaskPreparationScope::new(
        owner.0.task,
        owner.0.health.clone(),
    ));
    owner.bind_host_children(children.clone());
    scope.request_stop().unwrap();
    let outcome = job.run(|_, _| panic!("stopped original host body must not run"));
    assert!(matches!(
        outcome,
        PreparationOutcome::TaskStopped | PreparationOutcome::StartRefused(_)
    ));
    children.body_exited();
    assert!(owner.rollback_host_runtime(
        || panic!("an uninvoked host installed no inbound capability"),
        || panic!("an uninvoked host installed no receiver"),
    ));
    let proof = children
        .never_adopted_rollback_exit()
        .expect("positive original uninvoked-body proof");
    assert_eq!(
        proof.output_exit(),
        crate::TaskPreparationOutputExit::NoOutputCreated
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(fixture.ledger.unresolved_work().is_empty());
    fixture.release(&owner);
    fixture.finish();
}
