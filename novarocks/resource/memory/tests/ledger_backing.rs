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

#![cfg(not(loom))]
mod common;

use novarocks_memory::{AccountKind, CapacityError, ExternalRef, LimitDimension};

const MIB: u64 = 1024 * 1024;

#[test]
fn growing_external_backing_releases_the_original_domain_charge() {
    let authority = common::authority(16 * MIB);
    let account = authority
        .create_account(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    account.install_policy(4 * MIB, LimitDimension::Work);
    let domain = account.create_domain(0).unwrap();
    let mut bound = domain.external_bound(0).unwrap();
    let initial = account.committed_bytes();
    bound.grow_by(MIB).unwrap();
    assert_eq!(domain.snapshot().external, MIB);
    assert_eq!(account.committed_bytes(), initial + MIB);
    assert_eq!(domain.trim_idle_to(0), 0);
    assert!(matches!(
        bound.grow_by(4 * MIB),
        Err(CapacityError::QueryLimit(_))
    ));
    assert_eq!(bound.remaining_bytes(), MIB);
    assert_eq!(domain.snapshot().external, MIB);
    bound.shrink_to(0);
    assert_eq!(domain.trim_idle_to(0), MIB);
    assert_eq!(account.committed_bytes(), initial);
}

#[test]
fn funded_continuation_keeps_idle_rights_across_a_real_maintenance_request() {
    let authority = common::authority(65_536);
    let account = authority
        .create_account(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let domain = account.create_domain(2_048).unwrap();
    let initial = account.committed_bytes();

    let mut first = domain.activate(1_024).unwrap();
    let wire = first.record_allocation(1_024);
    authority.reclaim_idle_funding();
    assert!(first.finish_retaining_unused().next_step.is_ok());
    // An existing drain request and an idle sweep cannot withdraw the paid
    // second phase between synchronous writers.
    assert_eq!(domain.trim_idle_to(0), 0);
    assert_eq!(account.committed_bytes(), initial);

    let mut second = domain.activate(1_024).unwrap();
    let decoded = second.record_allocation(1_024);
    let finish = second.finish();
    assert_eq!((finish.accepted_live, finish.debt), (2_048, 0));
    domain.stop_producing().unwrap();
    let before_release = account.committed_bytes();
    common::free(wire, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(account.committed_bytes(), before_release - 1_024);
    common::free(decoded, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(account.committed_bytes(), before_release - 2_048);
}
