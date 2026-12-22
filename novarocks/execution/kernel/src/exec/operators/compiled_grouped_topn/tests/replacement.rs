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

//! These tests inspect actual candidate containers and their original
//! backing. The independent byte limits distinguish replacement coexistence
//! from the steady state, then cancellation and last drop must clear both.
use super::error_tests::populated;
use super::state_tests::{n_fixture, populated_n_consumer};
use super::*;
use crate::exec::pipeline::{shape::StepOperator, test_driver::TestDriver};
use crate::runtime::layout_probe::LayoutProbe;

#[test]
fn compiled_grouped_topn_actual_storage_refuses_replacement_coexistence_and_new_state() {
    // Existing generic growth coverage rejects even the final enlarged block.
    // These actual consumer containers instead get enough room for replacement
    // AFTER old-block release, but cannot admit both blocks simultaneously.
    // This is a storage-component gate through existing private owners/APIs,
    // not an injected allocation trace of a complete push or private Arrow peak.
    for storage in ["candidates", "key", "inline-state"] {
        let f = fixture(2, true, true);
        let tracker = LayoutProbe::new("grouped-owned-storage-refusal");
        let mut operator = populated(&f, tracker.clone());
        let before = tracker.current();
        let kernel = operator.kernel_for_test_mut();
        let set = kernel.candidates.as_mut().unwrap();
        let original_keys = set
            .entries
            .iter()
            .map(|entry| entry.key.to_vec())
            .collect::<Vec<_>>();
        let failure = match storage {
            "candidates" => {
                let capacity = set.entries.capacity();
                let len = set.entries.len();
                let old = std::alloc::Layout::array::<Candidate>(capacity)
                    .unwrap()
                    .size();
                let replacement = std::alloc::Layout::array::<Candidate>(len + capacity)
                    .unwrap()
                    .size();
                let limit =
                    before - i64::try_from(old).unwrap() + i64::try_from(replacement).unwrap();
                tracker.reject_above(limit);
                let refusal = set
                    .entries
                    .try_reserve_exact(capacity)
                    .expect_err("replacement must coexist with the old block");
                assert_eq!(set.entries.capacity(), capacity);
                assert_eq!(set.entries.len(), len);
                KernelFailure::from_domain(
                    novarocks_functions::allocation_failure::AllocationRefusal::new(
                        "grouped test original container replacement",
                        refusal,
                    ),
                )
            }
            "key" => {
                let key = &mut set.entries[0].key;
                let capacity = key.capacity();
                let len = key.len();
                let limit = before - i64::try_from(capacity).unwrap()
                    + i64::try_from(len + capacity).unwrap();
                tracker.reject_above(limit);
                let refusal = key
                    .try_reserve_exact(capacity)
                    .expect_err("replacement must coexist with the old key");
                assert_eq!(key.capacity(), capacity);
                assert_eq!(key.len(), len);
                KernelFailure::from_domain(
                    novarocks_functions::allocation_failure::AllocationRefusal::new(
                        "grouped test original container replacement",
                        refusal,
                    ),
                )
            }
            "inline-state" => {
                let handle = kernel.plan.calls[0].handle.clone();
                let layout = handle.state_layout().pad_to_align();
                assert!(layout.size() > 0);
                tracker.reject_above(before + i64::try_from(layout.size()).unwrap() - 1);
                OwnedAggregateState::try_new(handle, set.host.clone(), &kernel.control).unwrap_err()
            }
            _ => unreachable!(),
        };
        let fact = novarocks_failure_types::FailureProjection::failure_fact(&failure);
        assert_eq!(
            fact.class(),
            novarocks_failure_types::FailureClass::Resource
        );
        let resource = fact
            .resource()
            .expect("the actual refusal retains available fields");
        assert!(resource.requested.unwrap() > 0);
        if storage == "inline-state" {
            assert_eq!(
                resource.limit,
                Some(tracker.refusal_threshold().unwrap() as u64)
            );
        } else {
            assert_eq!(
                resource.limit, None,
                "the erased allocator refusal has no quota identity"
            );
        }
        assert_eq!(
            tracker.current(),
            before,
            "refused request preserves existing stock"
        );
        assert_eq!(
            set.entries
                .iter()
                .map(|entry| entry.key.to_vec())
                .collect::<Vec<_>>(),
            original_keys
        );
        let first = kernel.latch::<()>(Err(failure.into())).unwrap_err();
        assert!(operator.drive_for_test(&RuntimeState::default()).is_err());
        assert_eq!(
            tracker.current(),
            0,
            "real storage and typed states destroyed"
        );
        assert_eq!(
            operator
                .drive_for_test(&RuntimeState::default())
                .map(|step| step.output)
                .unwrap_err(),
            first
        );
        operator.close().unwrap();
    }
}

#[test]
fn compiled_grouped_topn_populated_n_state_drop_cancel_and_host_refusal_release_real_owners() {
    let f = n_fixture(3);
    let tracker = LayoutProbe::new("grouped-n-drop");
    let operator = populated_n_consumer(&f, tracker.clone());
    assert!(tracker.current() > 0);
    drop(operator);
    assert_eq!(
        tracker.current(),
        0,
        "actual state Drop, without cancel flag"
    );

    let tracker = LayoutProbe::new("grouped-n-cancel");
    let mut operator = populated_n_consumer(&f, tracker.clone());
    assert!(tracker.current() > 0);
    operator.cancel();
    let closed = operator.drive_for_test(&RuntimeState::default()).unwrap();
    assert!(matches!(closed.next, NextStep::Finished));
    assert!(closed.output.is_none());
    assert_eq!(tracker.current(), 0);
    operator.close().unwrap();
    assert!(
        operator
            .drive_for_test(&RuntimeState::default())
            .map(|step| step.output)
            .unwrap()
            .is_none()
    );
    assert!(
        operator.kernel_for_test().failed.is_none(),
        "mechanical exit does not invent a Task cancellation cause"
    );

    let tracker = LayoutProbe::new("grouped-n-host-refusal");
    let mut operator = populated_n_consumer(&f, tracker.clone());
    tracker.reject_above(tracker.current() + 1);
    let next = partial_chunks(&f, 0, 3).remove(0);
    let state = RuntimeState::default();
    let error = TestDriver::new(&mut operator, &state)
        .input_without_output(next)
        .unwrap_err();
    assert_eq!(
        error.cause(),
        &ExecutionFailureCause::Kernel(KernelFailure::ResourceExhausted)
    );
    assert_eq!(tracker.current(), 0);
    assert!(operator.drive_for_test(&RuntimeState::default()).is_err());
    assert_eq!(
        operator
            .drive_for_test(&RuntimeState::default())
            .map(|step| step.output)
            .unwrap_err(),
        error
    );
    operator.close().unwrap();
}

// Remove one actual candidate under the same ownership rule as eviction.
// Its key and initialized min_n/max_n states must outlive the operator
// exactly until that candidate is destroyed.
#[test]
fn compiled_grouped_topn_detached_candidate_keeps_only_its_own_backing() {
    let f = n_fixture(3);
    let tracker = LayoutProbe::new("grouped-topn-detached-winner");
    let mut operator = populated_n_consumer(&f, tracker.clone());
    let before = tracker.current();
    let winner = operator
        .kernel_for_test_mut()
        .candidates
        .as_mut()
        .unwrap()
        .entries
        .pop()
        .unwrap();
    let retained = winner
        .states
        .iter()
        .map(OwnedAggregateState::retained_heap_bytes)
        .sum::<usize>();
    assert!(retained > 0);
    assert_eq!(tracker.current(), before);
    drop(operator);
    assert!(tracker.current() < before);
    assert!(tracker.current() >= (retained + winner.key.capacity()) as i64);
    drop(winner);
    assert_eq!(tracker.current(), 0);
}
