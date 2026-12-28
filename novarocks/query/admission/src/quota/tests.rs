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

//! Observe each group's private balances, recovery rates and simultaneous
//! restrictions independently of the scheduler's queue and clock.

use super::{GroupUsage, QuotaSettings};

#[test]
fn cpu_penalty_recomputes_from_configured_concurrency() {
    let quotas = QuotaSettings::default().with_cpu(Some(2000), 4000, 4000);
    for (cpu_ms, expected) in [(1999, 4), (2000, 3), (3000, 2), (3999, 1)] {
        let mut usage = GroupUsage::default();
        usage.add(cpu_ms, 0);
        let open = usage.restrictions(quotas, 4, expected - 1);
        assert_eq!(open.hard_concurrency, 4);
        assert_eq!(open.effective_concurrency, expected, "CPU {cpu_ms} ms");
        assert!(open.can_run());
        let full = usage.restrictions(quotas, 4, expected);
        assert!(full.concurrency_full);
        assert!(!full.can_run());
    }

    let mut usage = GroupUsage::default();
    usage.add(3999, 0);
    assert!(!usage.restrictions(quotas, 4, 3).can_run());
    usage.recover(quotas, 2);
    assert_eq!(usage.cpu_ms, 1999);
    assert!(usage.restrictions(quotas, 4, 3).can_run());
    usage.add(2001, 0);
    let blocked = usage.restrictions(quotas, 4, 0);
    assert!(blocked.cpu_blocked);
    assert!(!blocked.can_run());
}

#[test]
fn omitted_or_equal_cpu_soft_limit_has_no_penalty_interval() {
    for soft_ms in [None, Some(4000)] {
        let quotas = QuotaSettings::default().with_cpu(soft_ms, 4000, 8000);
        let mut usage = GroupUsage::default();
        usage.add(3999, 0);
        assert!(usage.restrictions(quotas, 4, 3).can_run());
        usage.add(1, 0);
        assert!(!usage.restrictions(quotas, 4, 0).can_run());
    }
}

#[test]
fn zero_concurrency_allows_one_only_inside_the_cpu_penalty_interval() {
    let none = QuotaSettings::default();
    let usage = GroupUsage::default();
    // Both 0 ms and 0.4 ms arrive here as zero after file conversion.
    for (quotas, allowed) in [
        (none, false),
        (none.with_cpu(None, 1000, 1000), false),
        (none.with_cpu(Some(0), 1000, 1000), true),
        (none.with_cpu(Some(0), 0, 1000), false),
    ] {
        let first = usage.restrictions(quotas, 0, 0);
        assert_eq!(first.can_run(), allowed, "{quotas:?}");
        assert_eq!(first.effective_concurrency, u32::from(allowed));
        assert!(!usage.restrictions(quotas, 0, 1).can_run());
    }
}

#[test]
fn zero_and_equal_hard_limits_block_and_retain_all_reasons() {
    let mut usage = GroupUsage::default();
    let zero = QuotaSettings::default().with_scan(0, 1000);
    let scan = usage.restrictions(zero, 4, 0);
    assert!(scan.scan_blocked);
    assert!(!scan.can_run());

    let quotas = QuotaSettings::default()
        .with_cpu(None, 0, 0)
        .with_scan(0, 0);
    let both = usage.restrictions(quotas, 4, 0);
    assert!(both.cpu_blocked && both.scan_blocked);
    assert!(!both.concurrency_full);
    assert!(!both.can_run());

    let quotas = QuotaSettings::default()
        .with_cpu(Some(2000), 4000, 8000)
        .with_scan(12, 6000);
    usage.add(0, 11);
    assert!(usage.restrictions(quotas, 4, 0).can_run());
    usage.add(0, 1);
    assert!(!usage.restrictions(quotas, 4, 0).can_run());
    usage.add(4000, 0);
    let all = usage.restrictions(quotas, 4, 4);
    assert!(all.cpu_blocked && all.scan_blocked && all.concurrency_full);
    assert!(!all.can_run());
}

#[test]
fn each_group_uses_its_own_limits_to_compute_recovery_rates() {
    for (limit, period_ms, expected) in [
        (8000, 8000, 1000),
        (4000, 8000, 500),
        (2, 3, 666),
        (1, i64::MAX as u64, 1),
        (1, 0, i64::MAX),
        (0, 0, 1),
        (i64::MAX as u64, 1, i64::MAX),
    ] {
        let quotas = QuotaSettings::default()
            .with_cpu(None, limit, period_ms)
            .with_scan(limit, period_ms);
        assert_eq!(
            quotas.cpu.unwrap().per_second,
            expected,
            "{limit}/{period_ms}"
        );
        assert_eq!(
            quotas.scan.unwrap().per_second,
            expected,
            "{limit}/{period_ms}"
        );
    }
}

#[test]
fn overages_survive_and_unlimited_dimensions_reset_only_on_whole_seconds() {
    const MIB: u64 = 1024 * 1024;
    let unlimited = QuotaSettings::default();
    let cpu = unlimited.with_cpu(Some(2000), 4000, 4000);
    let scan = unlimited.with_scan(12 * MIB, 6000);
    let mut usage = GroupUsage::default();
    usage.add(4300, 14 * MIB);
    for quotas in [cpu, scan, unlimited] {
        usage.recover(quotas, 0);
        assert_eq!((usage.cpu_ms, usage.physical_bytes), (4300, 14_680_064));
        assert!(!usage.is_zero());
    }

    let mut parent = usage;
    let mut child = usage;
    parent.recover(cpu, 1);
    child.recover(scan, 1);
    assert_eq!((parent.cpu_ms, parent.physical_bytes), (3300, 0));
    assert_eq!((child.cpu_ms, child.physical_bytes), (0, 12_582_912));
    assert_eq!(parent.restrictions(cpu, 4, 0).effective_concurrency, 1);
    assert!(!child.restrictions(scan, 4, 0).can_run());
    parent.recover(cpu, 1);
    child.recover(scan, 1);
    assert_eq!((parent.cpu_ms, parent.physical_bytes), (2300, 0));
    assert_eq!((child.cpu_ms, child.physical_bytes), (0, 10_485_760));
    assert_eq!(parent.restrictions(cpu, 4, 0).effective_concurrency, 3);
    assert!(child.restrictions(scan, 4, 0).can_run());

    for seconds in [1, 10] {
        let mut default_group = usage;
        default_group.recover(unlimited, seconds);
        assert!(default_group.is_zero());
    }
}

#[test]
fn additions_and_long_recovery_saturate_without_banking_credit() {
    let mut usage = GroupUsage::default();
    usage.add(i64::MAX as u64 - 1, u64::MAX);
    usage.add(10, 1);
    assert_eq!((usage.cpu_ms, usage.physical_bytes), (i64::MAX, i64::MAX));
    assert!(usage.restrictions(QuotaSettings::default(), 1, 0).can_run());
    let quotas = QuotaSettings::default()
        .with_cpu(None, 1, 0)
        .with_scan(1, 1000);
    usage.recover(quotas, 2);
    assert_eq!((usage.cpu_ms, usage.physical_bytes), (0, i64::MAX - 2));
    assert!(!usage.is_zero());
    usage.recover(quotas, u64::MAX);
    assert!(usage.is_zero());
    usage.add(1, 1);
    let blocked = usage.restrictions(quotas, 1, 0);
    assert!(blocked.cpu_blocked && blocked.scan_blocked);
}
