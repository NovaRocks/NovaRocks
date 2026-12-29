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

use super::*;
use crate::{QuotaEvent, QuotaEventKind, QuotaSettings};
use std::sync::Mutex;
use tokio::time::advance;

const MIB: u64 = 1024 * 1024;

type DuringRead = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(super) struct Meter {
    value: Mutex<Usage>,
    reads: AtomicUsize,
    hook: Mutex<Option<DuringRead>>,
}

impl Meter {
    pub(super) fn set(&self, cpu_ms: u64, physical_bytes: u64) {
        *self.value.lock().unwrap() = Usage {
            cpu_ms,
            physical_bytes,
        };
    }

    // Act between independent counter reads. The hook reenters admission
    // synchronously so it cannot depend on runtime scheduling.
    fn during(&self, hook: impl FnOnce() + Send + 'static) {
        *self.hook.lock().unwrap() = Some(Box::new(hook));
    }
}

impl UsageSource for Meter {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        self.reads.fetch_add(1, Relaxed);
        let cpu_ms = self.value.lock().unwrap().cpu_ms;
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let physical_bytes = self.value.lock().unwrap().physical_bytes;
        Usage {
            cpu_ms,
            physical_bytes,
        }
    }
}

pub(super) fn metered(q: &QueryAdmission, path: &[Level<'_>]) -> (Entry, Arc<Meter>) {
    let source = Arc::new(Meter::default());
    let count = PositionCount::default();
    let place = q.statement();
    let claim = place
        .submit(
            Binding::new(path).schedule(1),
            Some(count.clone()),
            source.clone(),
        )
        .unwrap();
    (
        Entry {
            place,
            claim,
            count,
        },
        source,
    )
}

fn limited(hard: u32, queued: u32, quotas: QuotaSettings) -> GroupSettings {
    GroupSettings {
        quotas,
        ..settings(hard, queued)
    }
}

fn spent(q: &QueryAdmission, path: &[Level<'_>], cpu: i64, bytes: i64) {
    let tree = q.0.queue.lock().unwrap();
    let usage = group(&tree, path).spent;
    assert_eq!((usage.cpu_ms, usage.physical_bytes), (cpu, bytes));
}

#[tokio::test(start_paused = true)]
async fn recovery_with_no_running_queries_observes_both_limits_and_late_cancellation() {
    for cancel in [false, true] {
        let q = scheduler();
        let path = [
            (
                "g",
                limited(
                    4,
                    1,
                    QuotaSettings::default().with_cpu(Some(2000), 4000, 4000),
                ),
            ),
            (
                "x",
                limited(2, 1, QuotaSettings::default().with_scan(12 * MIB, 6000)),
            ),
        ];
        let (mut first, meter) = metered(&q, &path);
        meter.set(4000, 12 * MIB);
        q.refresh_quotas();
        let (mut second, waiting) = metered(&q, &path);
        second.pending();
        reject(&q, &path, 1, full(2));
        meter.set(4300, 14 * MIB);
        first.finish();
        meter.set(4320, 14 * MIB);
        for prefix in [&path[..1], &path[..]] {
            counts(&q, prefix, 0, 1);
            spent(&q, prefix, 4300, 14 * MIB as i64);
        }
        advance(Duration::from_secs(1)).await;
        q.refresh_quotas();
        spent(&q, &path[..1], 3300, 0);
        spent(&q, &path, 0, 12 * MIB as i64);
        second.pending();
        if cancel {
            second
                .place
                .record_cancel(CancellationReason::Requested, None);
            second.place.withdraw_failed();
        }
        advance(Duration::from_secs(1)).await;
        q.refresh_quotas();
        spent(&q, &path[..1], 2300, 0);
        spent(&q, &path, 0, 10 * MIB as i64);
        assert_eq!(meter.reads.load(Relaxed), 2);
        assert_eq!(waiting.reads.load(Relaxed), 0);
        assert_eq!(second.place.is_granted(), !cancel);
        if !cancel {
            second.finish();
        }
        counts(&q, &path, 0, 0);
    }
}

// Inspect the original private request identity and both locks at delivery.
// The callbacks hold only weak references to the scheduler and request.
fn observe(q: &QueryAdmission, entry: &Entry) -> std::sync::mpsc::Receiver<QuotaEvent> {
    let scheduler = Arc::downgrade(&q.0);
    let request = Arc::downgrade(&entry.place.request);
    let (send, receive) = std::sync::mpsc::channel();
    entry.place.observe_quotas(move |event| {
        assert!(scheduler.upgrade().unwrap().queue.try_lock().is_ok());
        assert!(request.upgrade().unwrap().state.try_lock().is_ok());
        let _ = send.send(event.clone());
    });
    receive
}

#[tokio::test(start_paused = true)]
async fn late_binding_preserves_the_original_blocked_path_and_actual_grant() {
    use QuotaEventKind::*;
    let q = scheduler();
    let path = [
        (
            "root",
            limited(2, 1, QuotaSettings::default().with_cpu(None, 100, 2000)),
        ),
        ("leaf", settings(2, 1)),
    ];
    let (mut first, source) = metered(&q, &path);
    let one = observe(&q, &first);
    source.set(100, 8);
    q.refresh_quotas();
    q.refresh_quotas();
    let mut second = submit(&q, &path, 1);
    second.pending();
    let history = second.place.observation();
    let id = history.quota_queued().unwrap().request_id;
    assert!(
        q.0.queue
            .lock()
            .unwrap()
            .waiting
            .contains_key(&RequestId(id))
    );
    assert!(history.quota_granted().is_none());
    first.finish();
    second.pending();
    advance(Duration::from_millis(1500)).await;
    q.refresh_quotas();
    assert!(
        q.0.queue
            .lock()
            .unwrap()
            .running
            .contains_key(&RequestId(id))
    );
    advance(Duration::from_secs(2)).await;
    let two = observe(&q, &second);
    second.place.observe_quotas(|_| panic!("duplicate binding"));
    second.finish();

    let first_events = one.try_iter().collect::<Vec<_>>();
    let [grant, apply, returned] = first_events.as_slice() else {
        panic!("{first_events:?}")
    };
    assert_eq!(grant.kind, Granted);
    assert!(
        first_events
            .iter()
            .all(|event| event.request_id == grant.request_id)
    );
    assert_ne!(id, grant.request_id);
    let Applied(sample) = apply.kind else {
        panic!("{apply:?}")
    };
    assert_eq!(sample.previous, Usage::default());
    assert_eq!(sample.delta, sample.read);
    assert_eq!(
        sample.read,
        Usage {
            cpu_ms: 100,
            physical_bytes: 8
        }
    );
    let Returned(last) = returned.kind else {
        panic!("{returned:?}")
    };
    assert_eq!(last.read, sample.read);
    assert_eq!(last.previous, sample.read);
    assert_eq!(last.delta, Usage::default());
    assert_eq!(Some(returned.at), first.place.observation().released_at());
    let root = returned.groups[0];
    assert_eq!((root.running, root.queued), (0, 1));
    assert!(root.cpu_blocked && !root.concurrency_full);

    let next = two.try_iter().collect::<Vec<_>>();
    let [queued, granted, done] = next.as_slice() else {
        panic!("{next:?}")
    };
    assert!(next.iter().all(|event| event.request_id == id));
    assert_eq!(queued.kind, Queued);
    assert_eq!(granted.kind, Granted);
    assert!(matches!(done.kind, Returned(_)));
    let order = [grant, apply, queued, returned, granted, done].map(|event| event.sequence);
    assert!(order.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(Some(queued.at), history.queued_at());
    assert_eq!(Some(granted.at), history.granted_at());
    assert_eq!((queued.boundary_seconds, granted.boundary_seconds), (0, 1));
    assert_eq!(granted.at_ns, 1_500_000_000);
    let [root, leaf] = queued.groups.as_slice() else {
        panic!("{queued:?}")
    };
    assert_eq!((root.running, root.queued), (1, 1));
    assert!(root.cpu_blocked && !root.concurrency_full && !leaf.cpu_blocked);
    assert_eq!(root.cpu_rate, Some(50));
    assert_eq!(root.spent_cpu_ms, 100);
    let recovered = granted.groups[0];
    assert_eq!(recovered.spent_cpu_ms, 50);
    assert!(!recovered.cpu_blocked);
    assert_eq!((recovered.running, recovered.queued), (0, 1));

    let (mut unobserved, meter) = metered(&q, &path);
    meter.set(8, 1);
    q.refresh_quotas();
    unobserved.finish();
    assert!(one.try_recv().is_err() && two.try_recv().is_err());
    let mut disconnected = submit(&q, &path, 1);
    drop(observe(&q, &disconnected));
    disconnected.finish();
    counts(&q, &path, 0, 0);
}

#[tokio::test(start_paused = true)]
async fn crossing_samples_apply_each_dimension_once_and_ignore_removed_ids() {
    let path = [("g", settings(2, 1))];
    for release_first in [true, false] {
        let q = scheduler();
        let (mut original, source) = metered(&q, &path);
        let events = observe(&q, &original);
        let _position = original.claim();
        source.set(4, 10);
        q.refresh_quotas();
        source.set(5, 12);
        let q2 = q.clone();
        let place = original.place.clone();
        let newer = source.clone();
        let next = Arc::new(Mutex::new(None));
        let slot = next.clone();
        source.during(move || {
            newer.set(6, 12);
            if release_first {
                assert!(place.settle());
                *slot.lock().unwrap() = Some(submit(&q2, &path, 1));
            } else {
                q2.refresh_quotas();
            }
            spent(&q2, &path, 6, 12);
            newer.set(6, 14);
        });
        if release_first {
            q.refresh_quotas();
        } else {
            assert!(original.place.settle());
        }
        assert!(!original.place.settle());
        spent(&q, &path, 6, if release_first { 12 } else { 14 });
        let events = events.try_iter().collect::<Vec<_>>();
        assert_eq!(events.len(), if release_first { 3 } else { 4 });
        let QuotaEventKind::Returned(last) = events.last().unwrap().kind else {
            panic!("{events:?}")
        };
        if release_first {
            assert_eq!(
                last.delta,
                Usage {
                    cpu_ms: 2,
                    physical_bytes: 2
                }
            );
        } else {
            assert_eq!(
                last.read,
                Usage {
                    cpu_ms: 5,
                    physical_bytes: 14
                }
            );
            assert_eq!(
                last.previous,
                Usage {
                    cpu_ms: 6,
                    physical_bytes: 12
                }
            );
            assert_eq!(
                last.delta,
                Usage {
                    cpu_ms: 0,
                    physical_bytes: 2
                }
            );
        }
        if let Some(mut next) = next.lock().unwrap().take() {
            next.finish();
        }
        counts(&q, &path, 0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn return_does_not_poll_a_sibling_or_preempt_an_existing_grant() {
    let q = scheduler();
    let path = [(
        "g",
        limited(2, 2, QuotaSettings::default().with_cpu(None, 4000, 4000)),
    )];
    let (mut first, a) = metered(&q, &path);
    let (mut second, b) = metered(&q, &path);
    a.set(3500, 0);
    q.refresh_quotas();
    let (mut third, c) = metered(&q, &path);
    third.pending();
    a.set(4000, 0);
    second.finish();
    assert_eq!([&a, &b, &c].map(|x| x.reads.load(Relaxed)), [1, 2, 0]);
    spent(&q, &path, 3500, 0);
    assert!(third.place.is_granted());
    q.refresh_quotas();
    counts(&q, &path, 2, 0);
    spent(&q, &path, 4000, 0);
    third.finish();
    let (mut fourth, _) = metered(&q, &path);
    fourth.pending();
    advance(Duration::from_secs(1)).await;
    q.refresh_quotas();
    a.set(4300, 0);
    first.finish();
    spent(&q, &path, 3300, 0);
    fourth.finish();
}

#[tokio::test(start_paused = true)]
async fn soft_limit_recovers_at_the_root_at_a_leaf_or_only_at_an_ancestor() {
    for (soft, used) in [(2000, 3500), (0, 2500)] {
        for depth in 0..3 {
            let q = scheduler();
            let quota = limited(
                4,
                2,
                QuotaSettings::default().with_cpu(Some(soft), 4000, 8000),
            );
            let path = match depth {
                0 => vec![("g", quota)],
                1 => vec![("g", settings(4, 2)), ("a", quota)],
                _ => vec![("g", quota), ("a", settings(4, 2))],
            };
            let (mut held, source) = metered(&q, &path);
            source.set(used, 0);
            q.refresh_quotas();
            let mut queued = submit(&q, &path, 1);
            queued.pending();
            advance(Duration::from_secs(1)).await;
            q.refresh_quotas();
            counts(&q, &path, 2, 0);
            queued.finish();
            held.finish();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn direct_submission_and_return_see_recovery_before_new_usage() {
    for action in 0..3 {
        let q = scheduler();
        let path = [(
            "g",
            limited(
                4,
                3,
                QuotaSettings::default().with_cpu(Some(2000), 4000, 8000),
            ),
        )];
        let (mut first, source) = metered(&q, &path);
        let other = (action == 2).then(|| submit(&q, &path, 1));
        source.set(3500, 0);
        q.refresh_quotas();
        let mut second = submit(&q, &path, 1);
        second.pending();
        advance(Duration::from_secs(1)).await;
        source.set(4000, 0);
        let q2 = q.clone();
        let extra = Arc::new(Mutex::new(None));
        let slot = extra.clone();
        source.during(move || {
            spent(&q2, &path, 3000, 0);
            if let Some(mut other) = other {
                other.finish();
            }
            if action == 0 {
                *slot.lock().unwrap() = Some(submit(&q2, &path, 1));
            }
        });
        q.refresh_quotas();
        spent(&q, &path, 3500, 0);
        if action == 1 {
            *extra.lock().unwrap() = Some(submit(&q, &path, 1));
        }
        match action {
            0 => {
                counts(&q, &path, 2, 1);
                assert!(extra.lock().unwrap().as_ref().unwrap().place.is_granted());
            }
            1 => counts(&q, &path, 1, 2),
            _ => counts(&q, &path, 2, 0),
        }
        assert_eq!(second.place.is_granted(), action == 2);
        drop(extra);
        first.finish();
        second.finish();
    }
}

#[tokio::test(start_paused = true)]
async fn fair_branch_keeps_its_turn_only_if_continuously_eligible() {
    for debt in [10, 11] {
        let q = scheduler();
        let g = ("g", settings(1, 3));
        let a = ("a", settings(2, 2));
        let quota = QuotaSettings::default().with_scan(10, 10000);
        let x = [g, a, ("x", limited(2, 1, quota))];
        let y = [g, a, ("y", limited(1, 1, quota))];
        let b = [g, ("b", settings(1, 1))];
        let (mut prior, meter) = metered(&q, &y);
        meter.set(0, debt);
        prior.finish();
        let (mut held, meter) = metered(&q, &x);
        let mut x1 = submit(&q, &x, 1);
        let mut b1 = submit(&q, &b, 1);
        let mut y1 = submit(&q, &y, 1);
        meter.set(0, 10);
        advance(Duration::from_secs(1)).await;
        let q2 = q.clone();
        meter.during(move || {
            spent(&q2, &y, 0, debt as i64 - 1);
            assert!(group(&q2.0.queue.lock().unwrap(), &x[..2]).slot.is_some());
        });
        q.refresh_quotas();
        assert_eq!(
            group(&q.0.queue.lock().unwrap(), &x[..2]).slot.is_some(),
            debt == 10
        );
        if debt == 11 {
            advance(Duration::from_secs(1)).await;
            q.refresh_quotas();
        }
        held.finish();
        assert_eq!(y1.place.is_granted(), debt == 10);
        assert_eq!(b1.place.is_granted(), debt == 11);
        if debt == 10 {
            y1.finish();
            b1.finish();
            advance(Duration::from_secs(1)).await;
            q.refresh_quotas();
            x1.finish();
        } else {
            b1.finish();
            if x1.place.is_granted() {
                x1.finish();
                y1.finish();
            } else {
                y1.finish();
                x1.finish();
            }
        }
        counts(&q, &[g], 0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn elapsed_seconds_are_shared_and_watermarks_do_not_follow_recovery() {
    let q = scheduler();
    let path = [
        (
            "p",
            limited(2, 2, QuotaSettings::default().with_cpu(None, 8000, 8000)),
        ),
        ("middle", settings(2, 2)),
        (
            "c",
            limited(2, 2, QuotaSettings::default().with_cpu(None, 4000, 8000)),
        ),
    ];
    let (mut entry, meter) = metered(&q, &path);
    meter.set(3500, i64::MAX as u64 - 1);
    q.refresh_quotas();
    q.refresh_quotas();
    spent(&q, &path[..2], 3500, i64::MAX - 1);
    advance(Duration::from_millis(2400)).await;
    q.refresh_quotas();
    spent(&q, &path[..1], 1500, 0);
    spent(&q, &path[..2], 0, 0);
    spent(&q, &path, 2500, 0);
    advance(Duration::from_millis(600)).await;
    meter.set(3499, i64::MAX as u64 + 9);
    q.refresh_quotas();
    spent(&q, &path[..1], 500, 10);
    spent(&q, &path, 2000, 10);
    meter.set(3600, 1);
    entry.finish();
    spent(&q, &path, 2100, 10);
    advance(Duration::from_secs(100)).await;
    q.refresh_quotas();
    assert!(q.0.queue.lock().unwrap().nonzero.is_empty());
}

#[tokio::test(start_paused = true)]
async fn only_nonzero_groups_and_waiting_roots_stay_indexed() {
    let q = scheduler();
    for i in 0..24 {
        let (mut old, source) = metered(&q, &[(&format!("old{i}"), settings(1, 1))]);
        source.set(1, 1);
        old.finish();
    }
    advance(Duration::from_secs(1)).await;
    q.refresh_quotas();
    let blocked = [("pending", settings(0, 1))];
    let mut waiting = submit(&q, &blocked, 1);
    let (mut live, source) = metered(&q, &[("live", settings(1, 1))]);
    source.set(1, 0);
    q.refresh_quotas();
    {
        let tree = q.0.queue.lock().unwrap();
        assert_eq!(tree.roots.len(), 26);
        assert!(tree.nonzero.iter().copied().eq([tree.roots["live"]]));
        assert!(
            tree.waiting_roots
                .iter()
                .copied()
                .eq([tree.roots["pending"]])
        );
    }
    let q2 = q.clone();
    source.during(move || q2.close());
    q.refresh_quotas();
    assert!(matches!(
        waiting.poll(),
        Poll::Ready(Err(AdmissionError::Closed))
    ));
    assert!(q.0.queue.lock().unwrap().waiting_roots.is_empty());
    live.finish();
}

#[tokio::test(start_paused = true)]
async fn original_target_and_first_settings_survive_attachment_and_resubmission() {
    let q = scheduler();
    let g = (
        "g",
        limited(2, 1, QuotaSettings::default().with_scan(10, 10000)),
    );
    let (mut original, meter) = metered(&q, &[g]);
    let path = [("g", settings(2, 1)), ("child", settings(2, 1))];
    let mut child = submit(&q, &path, 1);
    meter.set(0, 10);
    original.finish();
    spent(&q, &[g], 0, 10);
    spent(&q, &path, 0, 0);
    let mut queued = submit(&q, &path, 1);
    queued.pending();
    child.finish();
    queued.pending();
    advance(Duration::from_secs(1)).await;
    q.refresh_quotas();
    queued.finish();
    counts(&q, &[g], 0, 0);
}

#[tokio::test(start_paused = true)]
async fn default_group_clears_balances_but_never_reapplies_an_old_reading() {
    let q = QueryAdmission::new(
        crate::AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        Waker::wake,
    )
    .unwrap();
    q.open();
    let source = Arc::new(Meter::default());
    let place = q.statement();
    let claim = place
        .submit(
            StatementScheduling::for_default_group(),
            None,
            source.clone(),
        )
        .unwrap();
    source.set(17, 23);
    q.refresh_quotas();
    q.refresh_quotas();
    spent(&q, &[("global", settings(1, 1))], 17, 23);
    advance(Duration::from_secs(1)).await;
    q.refresh_quotas();
    assert!(q.0.queue.lock().unwrap().nonzero.is_empty());
    source.set(18, 26);
    drop(claim);
    spent(&q, &[("global", settings(1, 1))], 1, 3);
    assert_eq!(q.snapshot().admitted_queries, 0);
    assert_eq!(source.reads.load(Relaxed), 4);
    place.withdraw_failed();
    assert_eq!(source.reads.load(Relaxed), 4);
}

#[tokio::test(start_paused = true)]
async fn cancelled_expired_and_live_waiters_share_a_recovery_turn() {
    for policy in [Fair, Weighted, WeightedFair, QueryPriority] {
        let q = scheduler();
        let path = [(
            "g",
            GroupSettings {
                scheduling_policy: Some(policy),
                ..limited(2, 4, QuotaSettings::default().with_scan(1, 1000))
            },
        )];
        let (mut held, meter) = metered(&q, &path);
        meter.set(0, 1);
        held.finish();
        let mut cancelled = submit(&q, &path, 4);
        let mut expired = submit(&q, &path, 3);
        let mut a = submit(&q, &path, 2);
        let mut b = submit(&q, &path, 1);
        cancelled
            .place
            .record_cancel(CancellationReason::Requested, None);
        expired
            .place
            .bind_deadline(Some(Instant::now() + Duration::from_millis(100)));
        advance(Duration::from_secs(1)).await;
        q.refresh_quotas();
        // Weighted draws may leave either failed entry for the next turn.
        a.finish();
        b.finish();
        assert!(matches!(cancelled.poll(), Poll::Ready(Err(_))));
        assert!(matches!(expired.poll(), Poll::Ready(Err(_))));
        counts(&q, &path, 0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn small_balance_is_not_recovered_before_it_is_applied() {
    for before in [false, true] {
        let q = scheduler();
        let path = [(
            "g",
            limited(1, 1, QuotaSettings::default().with_cpu(None, 1000, 1000)),
        )];
        let (mut held, source) = metered(&q, &path);
        source.set(100, 0);
        q.refresh_quotas();
        source.set(400, 0);
        advance(Duration::from_secs(1)).await;
        if before {
            held.finish();
            q.refresh_quotas();
        } else {
            q.refresh_quotas();
            held.finish();
        }
        spent(&q, &path, if before { 0 } else { 300 }, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn weighted_fair_recovery_work_depends_on_live_candidates() {
    use std::{sync::Barrier, time::Instant as WallClock};
    for history in [0, 256] {
        for width in [8u32, 64] {
            let q = scheduler();
            for i in 0..history {
                let (mut entry, source) = metered(&q, &[(&format!("old{i}"), settings(1, 0))]);
                source.set(1, 1);
                entry.finish();
            }
            advance(Duration::from_secs(1)).await;
            q.refresh_quotas();
            let root = (
                "g",
                GroupSettings {
                    scheduling_policy: Some(WeightedFair),
                    ..limited(width, width, QuotaSettings::default().with_scan(1, 1000))
                },
            );
            let (mut holder, meter) = metered(&q, &[root]);
            meter.set(0, 1);
            holder.finish();
            let mut entries = (0..width)
                .map(|i| submit(&q, &[root, (&format!("leaf{i}"), settings(1, 1))], 1))
                .collect::<Vec<_>>();
            counts(&q, &[root], 0, width);
            advance(Duration::from_secs(1)).await;
            let barrier = Arc::new(Barrier::new(2));
            let gate = barrier.clone();
            let other = q.clone();
            std::thread::scope(|scope| {
                let submitter = scope.spawn(move || {
                    gate.wait();
                    let start = WallClock::now();
                    let mut entry = submit(&other, &[("other", settings(1, 0))], 1);
                    let elapsed = start.elapsed();
                    entry.finish();
                    elapsed
                });
                let recovery = q.update(|queue, _| {
                    assert_eq!((queue.nonzero.len(), queue.waiting_roots.len()), (1, 1));
                    let start = WallClock::now();
                    queue.recover(Instant::now());
                    start.elapsed()
                });
                let (scheduling, candidates) = q.update(|queue, pending| {
                    let candidates = queue.waiting.len();
                    barrier.wait();
                    let start = WallClock::now();
                    queue.advance_waiting_roots(pending);
                    (start.elapsed(), candidates)
                });
                let concurrent = submitter.join().unwrap();
                eprintln!(
                    "history={history} recover_groups=1 waiting_roots=1 candidates={candidates} recovery={recovery:?} scheduling={scheduling:?} concurrent_submit={concurrent:?}"
                );
            });
            counts(&q, &[root], width, 0);
            for entry in &mut entries {
                entry.finish();
            }
        }
    }
}
