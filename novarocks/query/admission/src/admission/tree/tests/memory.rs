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
