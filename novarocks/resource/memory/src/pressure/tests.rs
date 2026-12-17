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

//! Check the private target arithmetic and the history it supplies when an
//! epoch or a single counter fails, without polling a real allocator.

use std::time::UNIX_EPOCH;

use super::*;
use crate::observe::{AllocatorUnavailable, JemallocStats};

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

fn layout(bound: u64, headroom: u64, cache: u64) -> WorkerMemoryLayout {
    WorkerMemoryLayout::with_cache_budget(bound, Some(headroom), Some(1), cache).unwrap()
}

fn sample(active: u64, resident: u64) -> PressureSample {
    PressureSample {
        allocator: AllocatorSample {
            sampled_at: UNIX_EPOCH,
            stats: Ok(JemallocStats {
                epoch: 1,
                allocated_bytes: Ok(active / 2),
                active_bytes: Ok(active),
                resident_bytes: Ok(resident),
            }),
        },
        accounted_bytes: Some(0),
        residual_bytes: Some(0),
        outstanding_growth_bytes: Some(0),
        cache_tagged_bytes: Some(0),
    }
}

fn cycle(
    layout: WorkerMemoryLayout,
    before: PressureSample,
    purge: PurgeOutcome,
) -> PressureDecision {
    let initial = layout.pool_capacity_bytes();
    decide(
        layout,
        initial,
        initial,
        None,
        Instant::now(),
        before,
        purge,
    )
}

#[test]
fn immediate_shrink_and_adjacent_targets_confirm_recovery() {
    let layout = layout(16 * GIB, 4 * GIB, 2 * GIB);
    let mut capacity = layout.pool_capacity_bytes();
    let mut history = capacity;
    for (active, expected_target, expected_capacity) in [
        (4, 10, 10),
        (6, 8, 8),
        (4, 10, 8),
        (6, 8, 8),
        (4, 10, 8),
        (4, 10, 10),
        (14, 0, 0),
    ] {
        let decision = decide(
            layout,
            capacity,
            history,
            None,
            Instant::now(),
            sample(active * GIB, 14 * GIB),
            PurgeOutcome::NotRequested,
        );
        assert_eq!(decision.target_bytes, Some(expected_target * GIB));
        assert_eq!(decision.effective_capacity_bytes, expected_capacity * GIB);
        assert_eq!(decision.previous_target_bytes, history);
        history = decision.next_previous_target_bytes();
        capacity = decision.effective_capacity_bytes;
    }
}

#[test]
fn signed_cache_balance_survives_clamping_and_negative_samples_confirm_recovery() {
    let layout = layout(1000, 100, 100);
    for (raw, deduction) in [
        (i128::MIN, 0),
        (-5, 0),
        (0, 0),
        (40, 40),
        (140, 100),
        (i128::MAX, 100),
    ] {
        let mut before = sample(300, 400);
        before.cache_tagged_bytes = Some(raw);
        let decision = cycle(layout, before, PurgeOutcome::NotRequested);
        assert_eq!(decision.before.cache_tagged_bytes, Some(raw));
        assert_eq!(decision.cache_deduction_bytes, Some(deduction));
        assert_eq!(decision.target_bytes, Some(600 + deduction));
    }
    let mut before = sample(100, 400);
    before.cache_tagged_bytes = Some(-5);
    let first = decide(
        layout,
        600,
        600,
        None,
        Instant::now(),
        before.clone(),
        PurgeOutcome::NotRequested,
    );
    assert_eq!(first.effective_capacity_bytes, 600);
    let second = decide(
        layout,
        600,
        first.next_previous_target_bytes(),
        None,
        Instant::now(),
        before,
        PurgeOutcome::NotRequested,
    );
    assert_eq!(second.effective_capacity_bytes, 800);
}

#[test]
fn no_headroom_and_no_cache_do_not_turn_constant_active_pages_into_purges() {
    let layout = layout(GIB, 0, 0);
    let mut capacity = GIB;
    for _ in 0..4 {
        let before = sample(64 * MIB, 128 * MIB);
        assert_eq!(classify(layout, &before), InitialReading::Direct);
        let result = decide(
            layout,
            capacity,
            capacity,
            None,
            Instant::now(),
            before,
            PurgeOutcome::NotRequested,
        );
        assert_eq!(result.selected_stage, Some(PressureStage::Initial));
        assert_eq!(result.cache_deduction_bytes, Some(0));
        assert_eq!(result.effective_capacity_bytes, 960 * MIB);
        capacity = result.effective_capacity_bytes;
    }
}

#[test]
fn ratio_and_query_subtraction_widen_before_arithmetic() {
    let layout = layout(u64::MAX, 0, 0);
    let threshold = 16_602_069_666_338_596_454;
    assert_eq!(
        classify(layout, &sample(1, threshold - 1)),
        InitialReading::Direct
    );
    assert_eq!(
        classify(layout, &sample(1, threshold)),
        InitialReading::Purge
    );
    let mut reading = sample(u64::MAX, u64::MAX);
    reading.accounted_bytes = Some(i64::MIN);
    reading.outstanding_growth_bytes = Some(u64::MAX);
    assert_eq!(target(layout, &reading, 0), Some(0));
    reading.accounted_bytes = Some(i64::MAX);
    reading.outstanding_growth_bytes = Some(1);
    assert_eq!(target(layout, &reading, 0), Some(i64::MAX as u64 - 1));
}

#[test]
fn purge_at_ninety_percent_uses_only_fresh_counters_and_preserves_both_samples() {
    let layout = layout(1000, 100, 100);
    assert_eq!(classify(layout, &sample(500, 899)), InitialReading::Direct);
    let before = sample(500, 900);
    assert_eq!(classify(layout, &before), InitialReading::Purge);
    for resident in [800, 900, 999, 1000] {
        let mut after = sample(500, resident);
        after.allocator.sampled_at = UNIX_EPOCH + Duration::from_secs(1);
        after.allocator.stats.as_mut().unwrap().epoch = 2;
        after.accounted_bytes = Some(250);
        after.residual_bytes = Some(40);
        after.outstanding_growth_bytes = Some(50);
        after.cache_tagged_bytes = Some(40);
        let result = cycle(
            layout,
            before.clone(),
            PurgeOutcome::Succeeded(after.clone()),
        );
        assert_eq!(result.selected_stage, Some(PressureStage::AfterPurge));
        assert_eq!(result.before, before);
        assert_eq!(result.latest_sample(), &after);
        assert_eq!(result.cache_deduction_bytes, Some(40));
        // A=500, Q-F=200 (includes residuals), K=40, outside=260.
        assert_eq!(result.target_bytes, Some(640));
        assert_eq!(
            result.protection_resident_bytes,
            (resident == 1000).then_some(1000)
        );
    }
}

#[test]
fn missing_initial_resident_and_failed_purge_cannot_reuse_active_or_trigger_protection() {
    let layout = layout(1000, 100, 0);
    let mut missing = sample(600, 1100);
    missing.allocator.stats.as_mut().unwrap().resident_bytes = Err("resident".into());
    for reason in [
        AllocatorUnavailable::SystemAllocator,
        AllocatorUnavailable::JemallocRefreshFailed("epoch".into()),
    ] {
        let mut unavailable = sample(600, 1100);
        unavailable.allocator.stats = Err(reason);
        assert_eq!(classify(layout, &unavailable), InitialReading::Unavailable);
        let decision = cycle(layout, unavailable.clone(), PurgeOutcome::NotRequested);
        assert_eq!(decision.latest_sample(), &unavailable);
        assert_eq!(decision.target_bytes, None);
        assert_eq!(decision.effective_capacity_bytes, 900);
    }
    assert_eq!(classify(layout, &missing), InitialReading::Unavailable);
    for (before, purge) in [
        (missing, PurgeOutcome::NotRequested),
        (
            sample(600, 1100),
            PurgeOutcome::Failed(PurgeError::Mallctl(22)),
        ),
    ] {
        let decision = decide(
            layout,
            700,
            900,
            None,
            Instant::now(),
            before.clone(),
            purge.clone(),
        );
        assert_eq!(decision.selected_stage, None);
        assert_eq!(decision.before, before);
        assert_eq!(decision.purge, purge);
        assert_eq!(decision.latest_sample().allocator.active_bytes(), Some(600));
        assert_eq!(decision.target_bytes, None);
        assert_eq!(decision.effective_capacity_bytes, 700);
        assert_eq!(decision.next_previous_target_bytes(), 700);
        assert_eq!(decision.protection_resident_bytes, None);
    }
}

#[test]
fn failed_reread_resets_recovery_and_remains_visible_as_a_separate_attempt() {
    let layout = layout(1000, 100, 0);
    let mut after = sample(300, 1100);
    after.allocator.sampled_at += Duration::from_secs(1);
    after.allocator.stats = Err(AllocatorUnavailable::JemallocRefreshFailed("after".into()));
    let failed = decide(
        layout,
        700,
        900,
        None,
        Instant::now(),
        sample(300, 1100),
        PurgeOutcome::Succeeded(after.clone()),
    );
    assert_eq!(failed.latest_sample(), &after);
    assert_eq!(failed.selected_stage, Some(PressureStage::AfterPurge));
    assert_eq!(failed.target_bytes, None);
    assert_eq!(failed.protection_resident_bytes, None);
    let mut history = failed.next_previous_target_bytes();
    for expected in [700, 900] {
        let recovered = decide(
            layout,
            700,
            history,
            None,
            Instant::now(),
            sample(100, 100),
            PurgeOutcome::NotRequested,
        );
        assert_eq!(recovered.effective_capacity_bytes, expected);
        history = recovered.next_previous_target_bytes();
    }
}

#[test]
fn partial_reads_control_correction_and_process_protection_independently() {
    let layout = layout(1000, 100, 100);
    let mut before = sample(600, 1100);
    before.allocator.stats.as_mut().unwrap().active_bytes = Err("initial active".into());
    assert_eq!(classify(layout, &before), InitialReading::Purge);
    let after = sample(200, 1000);
    for missing in ["active", "accounted", "outstanding", "cache"] {
        let mut partial = after.clone();
        match missing {
            "active" => {
                partial.allocator.stats.as_mut().unwrap().active_bytes = Err("active".into())
            }
            "accounted" => partial.accounted_bytes = None,
            "outstanding" => partial.outstanding_growth_bytes = None,
            "cache" => partial.cache_tagged_bytes = None,
            _ => unreachable!(),
        }
        let result = decide(
            layout,
            600,
            800,
            None,
            Instant::now(),
            before.clone(),
            PurgeOutcome::Succeeded(partial.clone()),
        );
        assert_eq!(result.latest_sample(), &partial);
        assert_eq!(result.target_bytes, None);
        assert_eq!(result.effective_capacity_bytes, 600);
        assert_eq!(result.next_previous_target_bytes(), 600);
        assert_eq!(result.protection_resident_bytes, Some(1000));
    }
    for missing_resident in [false, true] {
        let mut partial = after.clone();
        let stats = partial.allocator.stats.as_mut().unwrap();
        stats.allocated_bytes = Err("allocated".into());
        if missing_resident {
            stats.resident_bytes = Err("resident".into());
        }
        let result = cycle(
            layout,
            before.clone(),
            PurgeOutcome::Succeeded(partial.clone()),
        );
        assert_eq!(result.latest_sample(), &partial);
        assert_eq!(result.latest_sample().allocator.allocated_bytes(), None);
        assert_eq!(result.target_bytes, Some(700));
        assert_eq!(
            result.protection_resident_bytes,
            (!missing_resident).then_some(1000)
        );
    }
}

#[test]
fn query_growth_and_submission_spacing_use_only_observed_bytes_and_actual_times() {
    let layout = layout(16 * GIB, 4 * GIB, 2 * GIB);
    let mut initial = sample(14 * GIB, 14 * GIB + GIB / 4);
    initial.accounted_bytes = Some((9 * GIB + GIB / 2) as i64);
    initial.outstanding_growth_bytes = Some(3 * GIB);
    initial.cache_tagged_bytes = Some(i128::from(2 * GIB));
    let direct = cycle(layout, initial.clone(), PurgeOutcome::NotRequested);
    assert_eq!(direct.effective_capacity_bytes, 8 * GIB + GIB / 2);
    assert_eq!(direct.protection_resident_bytes, None);

    let submitted_at = Instant::now();
    for (elapsed, resident, allowed) in [
        (None, 16 * GIB, true),
        (Some(499), 18 * GIB, false),
        (Some(500), 16 * GIB, true),
        (Some(500), 16 * GIB + GIB / 2, true),
        (Some(500), 18 * GIB, true),
        (Some(500), 15 * GIB, false),
    ] {
        let mut after = initial.clone();
        after.allocator.stats.as_mut().unwrap().resident_bytes = Ok(resident);
        let age = elapsed.map(Duration::from_millis);
        let result = decide(
            layout,
            10 * GIB,
            10 * GIB,
            elapsed.map(|_| submitted_at),
            submitted_at + age.unwrap_or_default(),
            sample(14 * GIB, 16 * GIB),
            PurgeOutcome::Succeeded(after),
        );
        assert_eq!(
            result.protection_resident_bytes,
            allowed.then_some(resident)
        );
        assert_eq!(result.since_last_submission, age);
        assert_eq!(result.effective_capacity_bytes, 8 * GIB + GIB / 2);
    }
}
