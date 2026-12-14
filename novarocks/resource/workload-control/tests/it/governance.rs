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

use super::fixtures::{config, key, resources, root};
use novarocks_workload_control::*;
use std::time::Duration;

#[test]
fn configuration_rejects_invalid_bounds_without_an_extra_queue_limit() {
    let mut invalid = config();
    invalid.root_limit = 0;
    assert!(matches!(
        WorkloadControl::try_new_split(invalid, resources()),
        Err(WorkError::InvalidConfig(_))
    ));
    let mut invalid = config();
    invalid.scope_records_limit = 7;
    assert!(invalid.validate().is_err());
    // Entries are allocated as they arrive; this configured queue limit does
    // not imply preallocation or another policy ceiling.
    for waiting_limit in [1_000_001, usize::MAX] {
        let mut configured = config();
        configured.waiting_limit = waiting_limit;
        assert_eq!(configured.validate(), Ok(()));
    }
    let mut invalid = config();
    invalid.waiting_bytes = u64::MAX;
    assert!(invalid.validate().is_err());
    let mut limits = config();
    limits.unknown_creates_limit = limits.obligation_records_limit;
    assert_eq!(limits.validate(), Ok(()));
    limits.unknown_creates_limit += 1;
    assert_eq!(
        limits.validate(),
        Err(WorkError::InvalidConfig(
            "unknown_creates_limit exceeds obligation_records_limit"
        ))
    );
    assert_eq!(
        WorkloadConfig::default().capacity_wait_timeout,
        Duration::from_secs(30)
    );
    for timeout in [Duration::ZERO, Duration::from_secs(31), Duration::MAX] {
        let mut invalid = config();
        invalid.capacity_wait_timeout = timeout;
        assert_eq!(
            invalid.validate(),
            Err(WorkError::InvalidConfig("capacity_wait_timeout"))
        );
    }
    for invalid in [
        ResourceConfig {
            total_bytes: 0,
            control_bytes: 1,
            per_scope_bytes: 1,
        },
        ResourceConfig {
            total_bytes: 10,
            control_bytes: 10,
            per_scope_bytes: 10,
        },
        ResourceConfig {
            total_bytes: u64::MAX,
            control_bytes: 1,
            per_scope_bytes: 1,
        },
        ResourceConfig {
            total_bytes: 10,
            control_bytes: 1,
            per_scope_bytes: 11,
        },
    ] {
        assert!(invalid.validate().is_err());
    }
}

#[test]
fn unknown_create_and_running_work_bounds_preserve_last_known_usage() {
    let mut limits = config();
    limits.obligation_records_limit = 4;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    let work = root(&control, WorkClass::Query);
    let scope = work.owner.scope();
    let running = scope
        .register_obligation(key(1), ObligationKind::RunningWork)
        .unwrap();
    let duplicate = scope
        .register_obligation(key(1), ObligationKind::RunningWork)
        .unwrap();
    assert_eq!(control.snapshot().obligations, 1);
    running.observe_usage(10_000).unwrap();
    duplicate.mark_current_unknown().unwrap();
    let snapshot = control.snapshot();
    let record = &snapshot.scopes[0].obligations[0];
    assert_eq!(record.key, key(1));
    assert_eq!(record.kind, ObligationKind::RunningWork);
    let usage = record.usage.as_ref().unwrap();
    assert_eq!(usage.last_known_bytes, 10_000);
    assert!(usage.current_unknown);
    assert_eq!(control.resources().unwrap().snapshot().held_bytes(), 0);

    let unknown1 = scope
        .register_obligation(key(2), ObligationKind::UnknownCreate)
        .unwrap();
    let unknown2 = scope
        .register_obligation(key(3), ObligationKind::UnknownCreate)
        .unwrap();
    assert!(matches!(
        scope.register_obligation(key(4), ObligationKind::UnknownCreate),
        Err(WorkError::Capacity("unknown creates"))
    ));
    let second = scope
        .register_obligation(key(5), ObligationKind::RunningWork)
        .expect("the unknown-create limit does not block running work");
    let snapshot = control.snapshot();
    assert_eq!(snapshot.unknown_creates, 2);
    assert_eq!(snapshot.obligations, 4);
    assert!(matches!(
        scope.register_obligation(key(6), ObligationKind::RunningWork),
        Err(WorkError::Capacity("obligation records"))
    ));
    let same_create = scope
        .register_obligation(key(2), ObligationKind::UnknownCreate)
        .expect("the same record needs no new capacity");
    assert!(running.resolve());
    assert!(!duplicate.resolve());
    assert!(unknown1.resolve());
    assert!(!same_create.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 2);
    assert_eq!(snapshot.unknown_creates, 1);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 2);
    assert!(second.resolve());
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    assert!(unknown2.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 0);
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.unknown_creates, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 4);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 0);
}

#[test]
fn finite_remote_tracking_retirement_returns_governance_capacity_without_claiming_stop() {
    let mut limits = config();
    limits.unknown_creates_limit = 1;
    limits.obligation_records_limit = 2;
    let control = WorkloadControl::try_new_split(limits, resources())
        .unwrap()
        .owner;
    let first = root(&control, WorkClass::Query);
    let first_scope = first.owner.scope();
    let unknown = first_scope
        .register_obligation(key(31), ObligationKind::UnknownCreate)
        .unwrap();
    let second = root(&control, WorkClass::Query);
    let second_scope = second.owner.scope();
    assert!(matches!(
        second_scope.register_obligation(key(32), ObligationKind::UnknownCreate),
        Err(WorkError::Capacity("unknown creates"))
    ));

    assert!(unknown.end_remote_tracking_unknown());
    assert!(!unknown.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.unknown_creates, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 0);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 1);
    let next = second_scope
        .register_obligation(key(32), ObligationKind::UnknownCreate)
        .expect("ending remote tracking returns unknown-create capacity to another root");
    let running = first_scope
        .register_obligation(key(33), ObligationKind::RunningWork)
        .unwrap();
    assert!(matches!(
        second_scope.register_obligation(key(34), ObligationKind::RunningWork),
        Err(WorkError::Capacity("obligation records"))
    ));
    assert!(running.end_remote_tracking_unknown());
    assert!(!running.resolve());
    let snapshot = control.snapshot();
    assert_eq!(snapshot.obligations, 1);
    assert_eq!(snapshot.unknown_creates, 1);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 0);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 2);
    let follow_up = second_scope
        .register_obligation(key(34), ObligationKind::RunningWork)
        .expect("ending remote tracking returns shared record capacity");
    assert!(next.resolve());
    assert!(!next.end_remote_tracking_unknown());
    assert!(follow_up.resolve());
    first.owner.complete();
    first.business.release();
    second.owner.complete();
    second.business.release();
    let snapshot = control.snapshot();
    assert_eq!(snapshot.root_responsibilities, 0);
    assert_eq!(snapshot.obligations, 0);
    assert_eq!(snapshot.unknown_creates, 0);
    assert_eq!(snapshot.obligation_endings.settled_with_evidence, 2);
    assert_eq!(snapshot.obligation_endings.tracking_ended_remote_unknown, 2);
}
