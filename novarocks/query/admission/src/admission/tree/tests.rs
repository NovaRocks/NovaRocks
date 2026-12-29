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

//! Inspect subtree counts, local waiters, and actual attachment separately.
//! The public snapshot only reports totals across all roots.
use super::*;
use crate::admission::tests::idle_usage;
use crate::{
    CancellationReason, ConfigurationManager, DecisionOutcome, ExpansionFailure, QueryAdmission,
    QueryPriority as Priority, ResourceGroup, SchedulingPolicy::*, SelectionCriteria,
    StatementClaim, StatementPlace, StatementScheduling,
};
use novarocks_resource_api::{CountedPosition, PositionCount};
use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;

mod decisions;
mod memory;
mod quotas;
mod scheduling;

// The file parser and selector are tested at the server seam. These tests
// supply the resolved segments and settings directly at the submission port.
struct Resolved;

impl ConfigurationManager for Resolved {
    fn select(
        &self,
        _: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
        panic!("submission must not rematch criteria")
    }
}

fn scheduler() -> QueryAdmission {
    let admission = QueryAdmission::with_manager(Arc::new(Resolved), Waker::wake);
    admission.open();
    admission
}

type Level<'a> = (&'a str, GroupSettings);

fn settings(hard: u32, queued: u32) -> GroupSettings {
    GroupSettings {
        hard_concurrency_limit: hard,
        soft_concurrency_limit: None,
        max_queued: Some(queued),
        scheduling_policy: None,
        scheduling_weight: None,
        quotas: Default::default(),
        soft_memory_limit: SoftMemoryLimit::Disabled,
        jmx_export: false,
    }
}

#[derive(Default)]
struct Trace {
    parents: AtomicUsize,
    // Decimal digits in configuration order, for the short test paths.
    configured: AtomicUsize,
}

#[derive(Clone)]
struct Binding {
    names: Arc<[String]>,
    settings: Arc<[GroupSettings]>,
    depth: usize,
    trace: Arc<Trace>,
}

impl Binding {
    fn new(levels: &[Level<'_>]) -> Self {
        Self {
            names: levels.iter().map(|(name, _)| name.to_string()).collect(),
            settings: levels.iter().map(|(_, setting)| *setting).collect(),
            depth: levels.len(),
            trace: Arc::default(),
        }
    }

    fn schedule(self, value: i32) -> StatementScheduling {
        StatementScheduling {
            group: ResourceGroup::File(Box::new(self)),
            priority: Priority {
                value,
                ..Priority::DEFAULT
            },
        }
    }
}

impl SelectedGroup for Binding {
    fn path(&self) -> ResourceGroupPath {
        ResourceGroupPath::new(self.names.clone(), self.depth)
    }

    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        self.trace.parents.fetch_add(1, Relaxed);
        assert!(self.depth > 1);
        Some(Box::new(Self {
            depth: self.depth - 1,
            ..self.clone()
        }))
    }

    fn configure(&self) -> Result<GroupSettings, AdmissionError> {
        let order = self.trace.configured.load(Relaxed);
        self.trace
            .configured
            .store(order * 10 + self.depth, Relaxed);
        Ok(self.settings[self.depth - 1])
    }
}

struct Entry {
    place: Arc<StatementPlace>,
    claim: StatementClaim,
    count: PositionCount,
}

impl Entry {
    fn poll(&mut self) -> Poll<Result<Option<CountedPosition>, AdmissionError>> {
        Pin::new(&mut self.claim).poll(&mut Context::from_waker(Waker::noop()))
    }

    fn claim(&mut self) -> CountedPosition {
        let Poll::Ready(Ok(Some(position))) = self.poll() else {
            panic!("expected the original counted position");
        };
        assert!(position.belongs_to(&self.count));
        position
    }

    fn finish(&mut self) {
        let position = self.claim();
        assert!(self.place.settle());
        assert_eq!(self.count.get(), 1);
        assert!(!self.place.settle());
        drop(position);
        assert_eq!(self.count.get(), 0);
    }

    fn pending(&mut self) {
        assert!(self.place.observation().queued_at().is_some());
        assert_eq!(self.place.observation().dequeued_at(), None);
        assert!(!self.place.is_granted());
        assert_eq!(self.count.get(), 0);
        assert!(self.poll().is_pending());
    }
}

fn submit(admission: &QueryAdmission, path: &[Level<'_>], priority: i32) -> Entry {
    let place = admission.statement();
    let count = PositionCount::default();
    let claim = place
        .submit(
            Binding::new(path).schedule(priority),
            Some(count.clone()),
            idle_usage(),
        )
        .unwrap();
    Entry {
        place,
        claim,
        count,
    }
}

fn reject(
    admission: &QueryAdmission,
    path: &[Level<'_>],
    priority: i32,
    expected: AdmissionError,
) -> Arc<StatementPlace> {
    let place = admission.statement();
    let result = place.submit(Binding::new(path).schedule(priority), None, idle_usage());
    assert_eq!(result.err(), Some(expected.clone()));
    let snapshot = place.observation().snapshot();
    let names = path.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    assert_eq!(snapshot.group().unwrap().segments(), names);
    let (reason, at) = snapshot.rejection().unwrap();
    assert_eq!(*reason, expected);
    assert_eq!(place.outcome(), DecisionOutcome::Failed(expected, at));
    assert_eq!(snapshot.queued_at(), None);
    assert_eq!(snapshot.dequeued_at(), None);
    assert_eq!(snapshot.granted_at(), None);
    assert_eq!(snapshot.released_at(), None);
    place
}

fn full(blocked_depth: usize) -> AdmissionError {
    AdmissionError::QueryQueueFull(crate::QueueLimit::File { blocked_depth })
}

fn group<'a>(queue: &'a Queue, path: &[Level<'_>]) -> &'a Group {
    let mut id = queue.roots[path[0].0];
    for &(name, _) in &path[1..] {
        id = queue.groups[id.0].children[name];
    }
    &queue.groups[id.0]
}

fn counts(admission: &QueryAdmission, path: &[Level<'_>], running: u32, waiting: u32) {
    let queue = admission.0.queue.lock().unwrap();
    let group = group(&queue, path);
    assert_eq!((group.usage.running, group.queued), (running, waiting));
    assert_eq!(group.local.is_empty(), waiting == 0 || group.attached);
    assert_eq!(
        queue.running.len(),
        queue
            .roots
            .values()
            .map(|id| queue.groups[id.0].usage.running as usize)
            .sum::<usize>()
    );
    assert_eq!(
        queue.waiting.len(),
        queue
            .roots
            .values()
            .map(|id| queue.groups[id.0].queued as usize)
            .sum::<usize>()
    );
}

#[test]
fn a_busy_child_does_not_block_its_sibling_and_grants_precede_delivery() {
    let (tx, rx) = std::sync::mpsc::channel();
    let q = QueryAdmission::with_manager(Arc::new(Resolved), move |w| tx.send(w).unwrap());
    q.open();
    let root = ("global", settings(2, 2));
    let i = [root, ("interactive", settings(1, 2))];
    let b = [root, ("batch", settings(1, 2))];
    let check = |ir, iq, br, bq| {
        counts(&q, &[root], ir + br, iq + bq);
        counts(&q, &i, ir, iq);
        counts(&q, &b, br, bq);
    };
    let mut i1 = submit(&q, &i, 1);
    counts(&q, &[root], 1, 0);
    counts(&q, &i, 1, 0);
    let mut b1 = submit(&q, &b, 1);
    check(1, 0, 1, 0);
    let mut i2 = submit(&q, &i, 1);
    i2.pending();
    check(1, 1, 1, 0);
    let mut b2 = submit(&q, &b, 1);
    b2.pending();
    check(1, 1, 1, 1);
    reject(&q, &i, 1, full(1));
    check(1, 1, 1, 1);
    b1.finish();
    check(1, 1, 1, 0);
    assert_eq!(b2.place.outcome(), DecisionOutcome::Open);
    assert!(b2.place.is_granted());
    assert_eq!(b2.count.get(), 1);
    i2.pending();
    let late = rx.try_recv().unwrap();
    assert!(
        b2.place
            .record_cancel(CancellationReason::Requested, None)
            .0
    );
    b2.place.withdraw_failed();
    b2.place.withdraw_failed();
    assert_eq!(b2.count.get(), 0);
    check(1, 1, 0, 0);
    late.wake();
    assert!(matches!(
        b2.poll(),
        Poll::Ready(Err(AdmissionError::Cancelled(
            CancellationReason::Requested
        )))
    ));
    assert!(b2.place.observation().granted_at().is_some());
    assert!(b2.place.observation().released_at().is_some());
    i1.finish();
    check(1, 0, 0, 0);
    assert!(i2.place.is_granted());
    rx.try_recv().unwrap().wake();
    i2.finish();
    check(0, 0, 0, 0);
}

#[test]
fn direct_start_ignores_queue_pressure_and_nonpositive_priority() {
    let q = scheduler();
    let g = ("g", settings(2, 1));
    let a = [g, ("a", settings(1, 2))];
    let b = [g, ("b", settings(1, 2))];
    let mut a1 = submit(&q, &a, 1);
    let mut a2 = submit(&q, &a, 1);
    let mut b1 = submit(&q, &b, 0);
    assert!(b1.place.is_granted());
    reject(&q, &b, 0, full(1));
    counts(&q, &[g], 2, 1);
    b1.finish();
    a2.pending();
    counts(&q, &[g], 1, 1);
    let mut b3 = submit(&q, &b, -1);
    assert!(b3.place.is_granted());
    a1.finish();
    assert!(a2.place.is_granted());
    counts(&q, &[g], 2, 0);
    a2.finish();
    b3.finish();
    counts(&q, &[g], 0, 0);
}

#[test]
fn independent_roots_share_only_simultaneous_peaks_and_close_ineligible_branches() {
    let q = scheduler();
    let g = ("g", settings(1, 3));
    let blocked = [g, ("blocked", settings(0, 2))];
    let other = [("other", settings(1, 2))];
    let live = [g, ("live", settings(1, 2))];
    let mut o1 = submit(&q, &other, 1);
    let mut o2 = submit(&q, &other, 1);
    let mut o3 = submit(&q, &other, 1);
    counts(&q, &other, 1, 2);
    o1.finish();
    o2.finish();
    let mut blocked1 = submit(&q, &blocked, 1);
    let mut blocked2 = submit(&q, &blocked, 1);
    let mut running = submit(&q, &live, 1);
    counts(&q, &blocked, 0, 2);
    counts(&q, &[g], 1, 2);
    assert_eq!(
        q.snapshot(),
        AdmissionSnapshot {
            admitted_queries: 2,
            queued_queries: 2,
            peak_queued_queries: 2
        }
    );
    assert!(
        blocked2
            .place
            .record_cancel(CancellationReason::Requested, None)
            .0
    );
    q.close();
    assert!(
        !blocked1
            .place
            .record_cancel(CancellationReason::Requested, None)
            .0
    );
    assert!(matches!(
        blocked1.poll(),
        Poll::Ready(Err(AdmissionError::Closed))
    ));
    assert!(matches!(
        blocked2.poll(),
        Poll::Ready(Err(AdmissionError::Cancelled(
            CancellationReason::Requested
        )))
    ));
    counts(&q, &blocked, 0, 0);
    counts(&q, &[g], 1, 0);
    o3.finish();
    running.finish();
    counts(&q, &[g], 0, 0);
    counts(&q, &other, 0, 0);
    assert_eq!(q.snapshot().peak_queued_queries, 2);
}

#[test]
fn actual_path_reuses_the_first_configuration_in_either_order() {
    for (first, second) in [(1, 2), (2, 1)] {
        let q = scheduler();
        let g = ("g", settings(4, 4));
        let path = |hard| [g, ("alice", settings(hard, 0))];
        let mut one = submit(&q, &path(first), 1);
        if first == 2 {
            let mut two = submit(&q, &path(second), 1);
            counts(&q, &path(first), 2, 0);
            reject(&q, &path(second), 1, full(2));
            two.finish();
        } else {
            reject(&q, &path(second), 1, full(2));
        }
        counts(&q, &path(first), 1, 0);
        one.finish();
        counts(&q, &[g], 0, 0);
    }
}

#[test]
fn rejection_after_configuration_keeps_that_configuration() {
    let q = scheduler();
    let g = ("g", settings(2, 2));
    let disabled = [
        g,
        (
            "x",
            GroupSettings {
                max_queued: None,
                ..settings(0, 0)
            },
        ),
    ];
    reject(&q, &disabled, 1, full(2));
    reject(&q, &[g, ("x", settings(1, 1))], 1, full(2));
    let waiting = [g, ("y", settings(0, 1))];
    reject(&q, &waiting, 0, AdmissionError::NonPositiveQueryPriority);
    let mut saved = submit(&q, &[g, ("y", settings(1, 1))], 1);
    saved.pending();
    counts(&q, &waiting, 0, 1);
    counts(&q, &[g], 0, 1);
}

#[test]
fn only_missing_suffixes_derive_shared_contexts_and_dots_remain_in_segments() {
    let q = scheduler();
    let g = ("global", settings(4, 4));
    let dotted = [g, ("a.b", settings(1, 0))];
    let nested = [g, ("a", settings(1, 1)), ("b", settings(1, 0))];
    let check = |path: &[Level<'_>], parents, configured| {
        let binding = Binding::new(path);
        let place = q.statement();
        let claim = place
            .submit(binding.clone().schedule(1), None, idle_usage())
            .unwrap();
        let observation = place.observation().snapshot();
        assert_eq!(binding.trace.parents.load(Relaxed), parents);
        assert_eq!(binding.trace.configured.load(Relaxed), configured);
        assert!(std::ptr::eq(
            observation.group().unwrap().segments(),
            binding.names.as_ref()
        ));
        claim
    };
    let one = check(&dotted, 1, 12);
    let two = check(&nested, 1, 23);
    counts(&q, &nested, 1, 0);
    counts(&q, &dotted, 1, 0);
    counts(&q, &[g], 2, 0);
    reject(&q, &nested, 1, full(3));
    reject(&q, &dotted, 1, full(2));
    drop(two);
    counts(&q, &nested, 0, 0);
    let again = check(&nested, 0, 0);
    counts(&q, &[g], 2, 0);
    drop((again, one));
    counts(&q, &[g], 0, 0);
}

#[test]
fn conflict_attaches_without_registering_and_successful_retry_keeps_the_binding() {
    let q = scheduler();
    let g = (
        "g",
        GroupSettings {
            scheduling_policy: Some(QueryPriority),
            ..settings(4, 4)
        },
    );
    let fixed = [
        g,
        (
            "alice",
            GroupSettings {
                scheduling_policy: Some(Fair),
                ..settings(3, 2)
            },
        ),
    ];
    let dynamic = [g, ("alice", settings(1, 0))];
    reject(&q, &fixed, 1, AdmissionError::PolicyConflict);
    reject(&q, &[g], 1, AdmissionError::NonLeaf);
    reject(&q, &fixed, 1, AdmissionError::PolicyConflict);
    counts(&q, &[g], 0, 0);
    {
        let queue = q.0.queue.lock().unwrap();
        let parent = group(&queue, &[g]);
        assert!(parent.attached);
        assert!(parent.children.is_empty());
    }
    let mut one = submit(&q, &dynamic, 1);
    assert_eq!(
        group(&q.0.queue.lock().unwrap(), &dynamic).policy,
        SchedulingPolicy::QueryPriority
    );
    reject(&q, &dynamic, 1, full(2));
    counts(&q, &dynamic, 1, 0);
    one.finish();
    let mut two = submit(&q, &fixed, 1);
    reject(&q, &fixed, 1, full(2));
    reject(&q, &[g], 1, AdmissionError::NonLeaf);
    two.finish();
    counts(&q, &[g], 0, 0);
}
