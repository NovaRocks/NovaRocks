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
use crate::SoftMemoryLimit::{Bytes, Disabled, Fraction};

fn configured(limit: SoftMemoryLimit, export: bool) -> GroupSettings {
    GroupSettings {
        soft_memory_limit: limit,
        jmx_export: export,
        ..settings(3, 1)
    }
}

#[test]
fn disabled_is_distinct_from_zero_and_full_capacity() {
    let default = crate::DefaultGroup::new(&crate::AdmissionConfig::default())
        .configure()
        .unwrap();
    assert_eq!(default.soft_memory_limit, Disabled);
    assert!(!default.jmx_export);

    let q = scheduler();
    for (name, limit) in [
        ("disabled", Disabled),
        ("zero-bytes", Bytes(0)),
        ("zero-share", Fraction(0.0)),
        ("full", Fraction(1.0)),
        ("fixed", Bytes(24 << 30)),
        ("decimal", Fraction(0.805)),
    ] {
        submit(&q, &[(name, configured(limit, false))], 0).finish();
    }

    let mut tree = q.0.queue.lock().unwrap();
    assert!(tree.exported.is_empty());
    assert_eq!(tree.memory_limit(tree.roots["disabled"]), None);
    for name in ["zero-bytes", "zero-share", "full"] {
        let id = tree.roots[name];
        assert_eq!(tree.memory_limit(id), Some(0));
        assert!(tree.groups[id.0].has_capacity(id, tree.capacity));
    }
    tree.notify_capacity(200);
    for (name, bytes) in [
        ("zero-bytes", 0),
        ("zero-share", 0),
        ("full", 200),
        ("fixed", 24 << 30),
        ("decimal", 161),
    ] {
        let id = tree.roots[name];
        assert_eq!(tree.memory_limit(id), Some(bytes));
        tree.groups[id.0].memory_bytes = bytes;
        assert!(tree.groups[id.0].has_capacity(id, tree.capacity));
        tree.groups[id.0].memory_bytes += 1;
        assert!(!tree.groups[id.0].has_capacity(id, tree.capacity));
    }
}

#[test]
fn same_capacity_notification_distinguishes_old_and_new_idle_groups() {
    let q = scheduler();
    q.0.queue.lock().unwrap().notify_capacity(3);
    let parent = ("global", configured(Fraction(0.5), false));
    let alice = [parent, ("alice", configured(Fraction(0.5), true))];
    submit(&q, &alice, 1).finish();
    {
        let tree = q.0.queue.lock().unwrap();
        let root = tree.roots["global"];
        let a = tree.groups[root.0].children["alice"];
        assert_eq!(tree.memory_limit(a), Some(1));
    }
    submit(&q, &alice, 1).finish();
    {
        let mut tree = q.0.queue.lock().unwrap();
        let root = tree.roots["global"];
        let a = tree.groups[root.0].children["alice"];
        assert_eq!(tree.memory_limit(root), Some(1));
        assert_eq!(tree.memory_limit(a), Some(1));
        tree.notify_capacity(3);
    }
    submit(&q, &[parent, ("bob", configured(Fraction(0.5), false))], 1).finish();
    // A later selection of an already configured path cannot rebind it.
    let other = [
        ("global", configured(Bytes(99), true)),
        ("alice", configured(Bytes(42), false)),
    ];
    submit(&q, &other, 1).finish();
    let mut tree = q.0.queue.lock().unwrap();
    let root = tree.roots["global"];
    let a = tree.groups[root.0].children["alice"];
    let b = tree.groups[root.0].children["bob"];
    assert_eq!(tree.exported, [a]);
    assert_eq!(tree.memory_limit(root), Some(2));
    assert_eq!(tree.memory_limit(a), Some(2));
    assert_eq!(tree.memory_limit(b), Some(1));
    tree.notify_capacity(3);
    assert_eq!(tree.memory_limit(a), Some(2));
    assert_eq!(tree.memory_limit(b), Some(2));
}

#[test]
fn capacity_contraction_changes_only_fractional_limits_across_creation() {
    let q = scheduler();
    let half = configured(Fraction(0.5), false);
    let root = ("global", configured(Bytes(8 << 30), true));
    q.0.queue.lock().unwrap().notify_capacity(30 << 30);
    submit(&q, &[root, ("before", half)], 1).finish();
    {
        let mut tree = q.0.queue.lock().unwrap();
        let parent = tree.roots["global"];
        let child = tree.groups[parent.0].children["before"];
        assert_eq!(tree.memory_limit(child), Some(15 << 30));
        tree.notify_capacity(20 << 30);
    }
    submit(&q, &[root, ("after", half)], 1).finish();
    let tree = q.0.queue.lock().unwrap();
    let parent = tree.roots["global"];
    assert_eq!(tree.exported, [parent]);
    assert_eq!(tree.memory_limit(parent), Some(8 << 30));
    for name in ["before", "after"] {
        let child = tree.groups[parent.0].children[name];
        assert_eq!(tree.memory_limit(child), Some(10 << 30));
    }
}

#[test]
fn failed_child_configuration_does_not_add_an_export() {
    let q = scheduler();
    let parent = GroupSettings {
        scheduling_policy: Some(QueryPriority),
        ..configured(Bytes(1), true)
    };
    let child = GroupSettings {
        scheduling_policy: Some(Fair),
        ..configured(Bytes(2), true)
    };
    reject(
        &q,
        &[("global", parent), ("child", child)],
        1,
        AdmissionError::PolicyConflict,
    );
    let tree = q.0.queue.lock().unwrap();
    assert_eq!(tree.exported, [tree.roots["global"]]);
    assert_eq!(tree.groups.len(), 1);
}

struct Balance(i64);
impl UsageSource for Balance {
    fn read_usage(&self) -> Usage {
        Usage::default()
    }
    fn memory_bytes(&self, lookup: &dyn Fn(i64, i64) -> u128) -> u128 {
        lookup(1, self.0)
    }
}

fn active(q: &QueryAdmission, path: &[Level<'_>], key: i64) -> Entry {
    let place = q.statement();
    let count = PositionCount::default();
    let claim = place
        .submit(
            Binding::new(path).schedule(1),
            Some(count.clone()),
            Arc::new(Balance(key)),
        )
        .unwrap();
    Entry {
        place,
        claim,
        count,
    }
}

fn report(q: &QueryAdmission, version: u64, capacity: u128, a: u128, b: u128) {
    q.begin_membership_refresh().finish_with_memory(
        crate::MemorySummary {
            version,
            capacity,
            ..Default::default()
        },
        &|_, low| if low == 1 { a } else { b },
    );
}

#[test]
fn balance_swap_is_one_application_and_return_debits_the_new_share() {
    let q = scheduler();
    let path = [
        ("parent", configured(Bytes(8), true)),
        ("batch", configured(Bytes(8), true)),
    ];
    let mut a = active(&q, &path, 1);
    let mut b = active(&q, &path, 2);
    report(&q, 1, 30, 9, 3);
    let mut waiter = submit(&q, &path, 1);
    waiter.pending();
    report(&q, 2, 30, 3, 9);
    waiter.pending();
    let stale = q.begin_quota_refresh();
    b.finish();
    let grant = waiter.place.observation().snapshot().grant.unwrap();
    assert_eq!(grant.update.source, crate::AdvanceSource::Return);
    assert_eq!(grant.groups.len(), 2);
    for group in &grant.groups {
        assert_eq!(group.bytes, 3);
        assert!(group.relief.unwrap().cleared.memory);
        assert_eq!(group.started, 2);
    }
    stale.finish_with_memory(crate::MemorySummary::default(), &|_, id| {
        if id == 1 { 3 } else { 9 }
    });
    for group in q.exported_groups() {
        assert_eq!(group.stats.bytes, 3);
        assert_eq!(group.stats.started, 3);
    }
    waiter.finish();
    a.finish();
    assert!(q.exported_groups().iter().all(|g| g.stats.bytes == 0));
}

#[test]
fn capacity_alone_reconsiders_unchanged_balances_and_freezes_each_grant() {
    let q = scheduler();
    report(&q, 1, 30, 0, 0);
    let group = GroupSettings {
        max_queued: Some(2),
        ..configured(Fraction(0.5), true)
    };
    let path = [("batch", group)];
    let mut a = active(&q, &path, 1);
    report(&q, 1, 20, 12, 0);
    let mut b = submit(&q, &path, 1);
    let mut c = submit(&q, &path, 1);
    b.pending();
    c.pending();
    assert_eq!(
        a.place.observation().active_path().unwrap().groups[0].limit,
        Some(10)
    );
    report(&q, 2, 24, 12, 0);
    let before = |e: &Entry| e.place.observation().snapshot().grant.unwrap();
    let first = before(&b);
    let second = before(&c);
    assert_eq!(first.update.sequence, second.update.sequence);
    assert_eq!(first.update.source, crate::AdvanceSource::Membership);
    assert_eq!(first.groups[0].quota.running, 1);
    assert_eq!(second.groups[0].quota.running, 2);
    assert_eq!(first.groups[0].limit, Some(12));
    assert!(first.groups[0].relief.unwrap().cleared.memory);
    b.finish();
    c.finish();
    a.finish();
    assert!(a.place.observation().active_path().is_none());
}

#[test]
fn recovery_and_the_operation_selecting_the_waiter_are_independent() {
    let q = scheduler();
    let mut parent = settings(3, 3);
    parent.quotas = QuotaSettings::default().with_cpu(None, 10, 1000);
    let path = [("parent", parent), ("leaf", settings(3, 3))];
    let (mut a, meter) = super::quotas::metered(&q, &path);
    meter.set(10, 0);
    q.refresh_quotas();
    let b = submit(&q, &path, 1);
    let mut c = submit(&q, &path, 1);
    c.pending();
    let mut tree = q.0.queue.lock().unwrap();
    let next = Instant::now() + Duration::from_secs(1);
    tree.recover(next);
    drop(tree);
    c.pending();
    drop(b);
    let path = c.place.observation().snapshot().grant.unwrap();
    assert_eq!(path.update.source, crate::AdvanceSource::Withdrawal);
    let relief = path.groups[0].relief.unwrap();
    assert_eq!(relief.update.source, crate::AdvanceSource::Recovery);
    assert!(relief.cleared.cpu);
    c.finish();
    a.finish();
}

#[test]
fn waiting_observer_sees_only_final_balances_and_the_grant_in_the_same_update() {
    use crate::MemoryEventKind::*;
    let q = scheduler();
    let path = [
        ("parent", configured(Bytes(8), true)),
        ("leaf", configured(Bytes(8), false)),
    ];
    let mut a = active(&q, &path, 1);
    let mut b = active(&q, &path, 2);
    report(&q, 1, 30, 9, 3);
    let place = q.statement();
    let (tx, rx) = std::sync::mpsc::channel();
    let original = q.clone();
    place.observe_memory(move |e| {
        // Delivery must run after both original locks have been released.
        let _ = original.snapshot();
        tx.send((
            e.kind,
            e.path.update.sequence,
            e.path.groups[0].bytes,
            e.path.groups[1].quota.running,
        ))
        .unwrap();
    });
    let claim = place
        .submit(Binding::new(&path).schedule(1), None, Arc::new(Balance(3)))
        .unwrap();
    report(&q, 2, 30, 3, 9);
    report(&q, 3, 30, 3, 0);
    drop(claim);
    let events = rx.try_iter().collect::<Vec<_>>();
    assert_eq!(
        events.iter().map(|e| e.0).collect::<Vec<_>>(),
        [Queued, Applied, Applied, Granted, Returned]
    );
    assert_eq!(events[1].2, 12);
    assert_eq!(events[2].2, 3);
    assert_eq!(events[2].1, events[3].1);
    assert_eq!((events[2].3, events[3].3, events[4].3), (2, 3, 2));
    let groups = q.exported_groups();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].stats.started, 3);
    a.finish();
    b.finish();
}

#[tokio::test(start_paused = true)]
async fn only_the_last_restriction_on_the_path_explains_eligibility() {
    for memory_last in [true, false] {
        let q = scheduler();
        let mut parent = settings(4, 2);
        parent.quotas = QuotaSettings::default().with_cpu(None, 10, 1000);
        let mut leaf = configured(Bytes(8), true);
        leaf.quotas = QuotaSettings::default().with_scan(20, 1000);
        let path = [("parent", parent), ("leaf", leaf)];
        let mut held = active(&q, &path, 1);
        let (mut work, meter) = super::quotas::metered(&q, &path);
        meter.set(10, 20);
        q.begin_quota_refresh()
            .finish_with_memory(crate::MemorySummary::default(), &|_, _| 9);
        let mut w = submit(&q, &path, 1);
        w.pending();
        let blocked = w.place.observation().snapshot().blocked.unwrap();
        assert!(blocked.groups[0].quota.cpu_blocked && blocked.groups[1].quota.scan_blocked);
        if !memory_last {
            report(&q, 2, 30, 8, 0);
            w.pending();
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        q.refresh_quotas();
        if memory_last {
            w.pending();
            report(&q, 3, 30, 8, 0);
        }
        let grant = w.place.observation().snapshot().grant.unwrap();
        if memory_last {
            assert!(grant.groups[0].relief.is_none());
            assert!(grant.groups[1].relief.unwrap().cleared.memory);
        } else {
            assert!(grant.groups[0].relief.unwrap().cleared.cpu);
            assert!(grant.groups[1].relief.unwrap().cleared.scan);
        }
        w.finish();
        work.finish();
        held.finish();
    }
}

#[test]
fn siblings_share_the_parent_balance_but_do_not_share_the_leaf_limit() {
    for limit in [11, 12] {
        let q = scheduler();
        let root = GroupSettings {
            max_queued: Some(2),
            hard_concurrency_limit: 4,
            ..configured(Bytes(limit), true)
        };
        let left = [("p", root), ("a", configured(Bytes(2), true))];
        let right = [("p", root), ("b", configured(Bytes(10), true))];
        let mut a = active(&q, &left, 1);
        let mut b = active(&q, &right, 2);
        report(&q, 1, 30, 3, 9);
        let mut aw = submit(&q, &left, 1);
        let mut bw = submit(&q, &right, 1);
        aw.pending();
        if limit == 11 {
            bw.pending();
        } else {
            bw.finish();
        }
        a.finish();
        assert_eq!(q.exported_groups()[0].stats.bytes, 9);
        if limit == 11 {
            bw.finish();
        }
        aw.finish();
        b.finish();
    }
}

#[test]
fn starts_count_each_grant_even_if_the_client_never_claims_it() {
    for policy in [Fair, Weighted, WeightedFair, QueryPriority] {
        let q = scheduler();
        let parent = GroupSettings {
            hard_concurrency_limit: 1,
            max_queued: Some(2),
            scheduling_policy: Some(policy),
            ..configured(Bytes(8), true)
        };
        let leaf = GroupSettings {
            scheduling_policy: None,
            scheduling_weight: matches!(policy, Weighted | WeightedFair).then_some(7),
            ..parent
        };
        let path = [("p", parent), ("c", leaf)];
        let direct = submit(&q, &path, 1);
        let mut cancelled = submit(&q, &path, 1);
        let mut successor = submit(&q, &path, 1);
        cancelled.pending();
        successor.pending();
        let occupied = q.exported_groups();
        assert_eq!(occupied.len(), 2);
        assert_eq!(occupied[0].stats.policy, policy);
        assert_eq!(
            occupied[1].stats.policy,
            if policy == QueryPriority {
                QueryPriority
            } else {
                Fair
            }
        );
        assert_eq!(
            occupied[1].stats.weight,
            leaf.scheduling_weight.unwrap_or(1)
        );
        assert_eq!((occupied[0].waiting, occupied[1].waiting), (0, 2));
        for group in occupied {
            assert_eq!((group.stats.started, group.stats.quota.queued), (1, 2));
        }
        drop(cancelled);
        successor.pending();
        drop(direct.claim);
        let grant = successor.place.observation().snapshot().grant.unwrap();
        assert_eq!(grant.update.source, crate::AdvanceSource::UnclaimedReturn);
        assert!(direct.place.observation().snapshot().claimed_at().is_none());
        assert_eq!(direct.count.get(), 0);
        for group in q.exported_groups() {
            assert_eq!(
                (
                    group.stats.started,
                    group.stats.quota.running,
                    group.waiting
                ),
                (2, 1, 0)
            );
        }
        successor.finish();
        for group in q.exported_groups() {
            assert_eq!(
                (
                    group.stats.started,
                    group.stats.quota.running,
                    group.waiting
                ),
                (2, 0, 0)
            );
        }
    }
}
