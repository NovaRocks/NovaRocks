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

//! Observe private diagnostic cut selection and immutable original references.

use super::*;

use std::time::Duration;

fn reference(value: u64) -> PayloadRef {
    PayloadRef(NonZeroU64::new(value).unwrap())
}
fn now(value: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(value))
}
fn parts() -> Vec<NodeExecutionRef> {
    (1..=3)
        .map(|n| crate::test_support::remote(n).node_execution())
        .collect()
}
fn finish(frontier: DiagnosticSourceFrontier, state: &DiagnosticSourcesState) -> DiagnosticSources {
    let mut assembly = DiagnosticSourceAssembly::new(frontier);
    let mut steps = 0;
    while !assembly.complete() {
        assert!(assembly.advance(state));
        steps += 1;
        assert!(steps <= state.node_executions.len() + 1);
    }
    assert_eq!(steps, state.node_executions.len() + 1);
    assembly.finish().unwrap()
}
#[test]
fn first_cut_excludes_later_release_and_split_even_during_single_unit_assembly() {
    let p = parts();
    let mut state = DiagnosticSourcesState::new(p.clone(), Some(reference(99)));
    state.observe_info(p[2], true, Some(reference(3))).unwrap();
    let frontier = state.freeze(now(5));
    let mut assembly = DiagnosticSourceAssembly::new(frontier);
    assert!(assembly.advance(&state));
    state.observe_info(p[0], true, Some(reference(1))).unwrap();
    state.observe_info(p[1], true, None).unwrap();
    state
        .observe_split(
            reference(99),
            SplitDiagnosticObservation::Available(reference(100)),
        )
        .unwrap();
    while !assembly.complete() {
        assert!(assembly.advance(&state));
    }
    let cut = assembly.finish().unwrap();
    assert_eq!(cut.selected_at, now(5));
    assert_eq!(
        cut.runtime_filters.contributions,
        vec![(p[2].worker_process_id(), reference(3).0)]
    );
    assert!(!cut.runtime_filters.complete);
    assert_eq!(cut.split, SplitDiagnosticObservation::Pending);
    let later = finish(state.freeze(now(6)), &state);
    assert!(later.runtime_filters.complete);
    assert_eq!(
        later.runtime_filters.contributions,
        vec![
            (p[0].worker_process_id(), reference(1).0),
            (p[2].worker_process_id(), reference(3).0)
        ]
    );
    assert_eq!(
        later.split,
        SplitDiagnosticObservation::Available(reference(100))
    );
}
#[test]
fn complete_empty_release_and_absent_split_are_positive_facts() {
    let p = parts();
    let mut state = DiagnosticSourcesState::new(p.clone(), None);
    for part in p {
        state.observe_info(part, true, None).unwrap();
    }
    let cut = finish(state.freeze(now(2)), &state);
    assert!(cut.runtime_filters.complete);
    assert!(cut.runtime_filters.contributions.is_empty());
    assert_eq!(cut.split, SplitDiagnosticObservation::Absent);
    assert!(!state.split_pending());
    assert!(
        state
            .observe_split(reference(9), SplitDiagnosticObservation::Failed)
            .is_err()
    );
}
#[test]
fn original_split_outcome_survives_source_disappearance_without_becoming_actual_exit() {
    for outcome in [
        SplitDiagnosticObservation::Available(reference(8)),
        SplitDiagnosticObservation::Failed,
    ] {
        let mut state = DiagnosticSourcesState::new(parts(), Some(reference(7)));
        state.observe_split(reference(7), outcome).unwrap();
        state
            .observe_split(reference(7), SplitDiagnosticObservation::SourceGone)
            .unwrap();
        assert_eq!(finish(state.freeze(now(1)), &state).split, outcome);
        assert!(
            state
                .observe_split(reference(7), SplitDiagnosticObservation::Pending)
                .is_err()
        );
        assert!(
            state
                .observe_split(
                    reference(7),
                    SplitDiagnosticObservation::Available(reference(10))
                )
                .is_err()
        );
    }
    let mut state = DiagnosticSourcesState::new(parts(), Some(reference(7)));
    state
        .observe_split(reference(7), SplitDiagnosticObservation::SourceGone)
        .unwrap();
    assert_eq!(
        finish(state.freeze(now(1)), &state).split,
        SplitDiagnosticObservation::SourceGone
    );
    assert!(
        state
            .observe_split(
                reference(7),
                SplitDiagnosticObservation::Available(reference(8))
            )
            .is_err()
    );
}
#[test]
fn foreign_sources_and_regressing_or_changed_release_refs_are_rejected() {
    let p = parts();
    let mut state = DiagnosticSourcesState::new(p.clone(), Some(reference(7)));
    assert!(state.observe_info(p[0], false, Some(reference(2))).is_err());
    state.observe_info(p[0], true, Some(reference(2))).unwrap();
    for (resolved, contribution) in [
        (false, Some(reference(2))),
        (true, None),
        (true, Some(reference(3))),
    ] {
        assert!(state.observe_info(p[0], resolved, contribution).is_err());
    }
    assert!(
        state
            .observe_info(crate::test_support::remote(4).node_execution(), true, None)
            .is_err()
    );
    assert!(
        state
            .observe_split(reference(8), SplitDiagnosticObservation::Failed)
            .is_err()
    );
    assert!(
        state
            .observe_split(reference(7), SplitDiagnosticObservation::Absent)
            .is_err()
    );
    assert_eq!(
        finish(state.freeze(now(1)), &state)
            .runtime_filters
            .contributions,
        vec![(p[0].worker_process_id(), reference(2).0)]
    );
}
