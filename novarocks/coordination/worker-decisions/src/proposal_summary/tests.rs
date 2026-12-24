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
use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
use novarocks_execution_types::{AbortCause, CancelReason, TaskFailure};
use std::num::NonZeroU16;

const KINDS: u32 = 6;

fn diagnostic(n: u16, cleanup: bool) -> Diagnostic {
    Diagnostic {
        phase: TaskFailurePhase::Execution,
        fact: FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(n).unwrap()),
        ),
        detail: SafeDetail::truncating(&format!("failure {n}")),
        cleanup,
    }
}
fn proposal(kind: u8, ordinal: u16) -> Proposal {
    let diagnostic = diagnostic(ordinal, false);
    let (conclusion, evidence) = match kind {
        0 => (TaskConclusion::Succeeded, None),
        1 => (
            TaskConclusion::Terminated(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
            None,
        ),
        2 => (
            TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            None,
        ),
        3 => (
            TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
                diagnostic.fact,
                diagnostic.detail.clone(),
            ))),
            Some(FailureEvidence::Originating),
        ),
        // A cleanup error keeps its original evidence class.
        5 => {
            let mut cleanup = proposal(3, ordinal);
            cleanup.cleanup = true;
            cleanup
                .diagnostic
                .as_mut()
                .expect("failure diagnostic")
                .cleanup = true;
            return cleanup;
        }
        _ => (
            TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
                diagnostic.fact,
                diagnostic.detail.clone(),
            ))),
            Some(FailureEvidence::StopObservation),
        ),
    };
    Proposal {
        conclusion,
        evidence,
        source: (kind >= 3).then_some(SourceId(u64::from(ordinal))),
        diagnostic: (kind == 3).then_some(diagnostic),
        cleanup: false,
    }
}
fn reference(
    mut state: ConclusionState,
    diagnostics: Diagnostics,
    input: &[Proposal],
) -> (ConclusionState, Diagnostics) {
    let mut stream = diagnostics.entries;
    for (i, item) in input.iter().enumerate() {
        // Interpret every occurrence in its original order, independently
        // of the summary's candidate selection and overflow algorithm.
        let decision = if state.sealed || (item.cleanup && state.accepted.is_some()) {
            ConclusionDecision::Keep
        } else if let Some(evidence) = item.evidence {
            decide_reported_failure(state.accepted.as_ref(), &item.conclusion, evidence)
        } else {
            decide_conclusion(state.accepted.as_ref(), &item.conclusion)
        };
        if decision != ConclusionDecision::Keep {
            state.generation += 1;
            state.accepted = Some(item.conclusion.clone());
            state.source = item.source;
            state.cleanup = item.cleanup;
        } else if let Some(diagnostic) = &item.diagnostic {
            stream.push(diagnostic.clone());
        }
        if i % 2 == 0 {
            stream.push(diagnostic(100 + i as u16, true));
        }
    }
    let omitted = stream.len().saturating_sub(4) as u64;
    let kept = stream.into_iter().take(4).collect();
    (
        state,
        Diagnostics {
            entries: kept,
            dropped: diagnostics.dropped.saturating_add(omitted),
        },
    )
}
#[test]
fn every_legal_entry_state_matches_uncompressed_occurrences_and_cleanup() {
    for length in 0..=5_u32 {
        for sequence in 0..KINDS.pow(length) {
            let mut code = sequence;
            let input: Vec<_> = (0..length)
                .map(|i| {
                    let p = proposal((code % KINDS) as u8, (i + 1) as u16);
                    code /= KINDS;
                    p
                })
                .collect();
            for entry in 0..=KINDS as u8 {
                for sealed in [false, true] {
                    if entry == 0 && sealed {
                        continue;
                    }
                    let state = if entry == 0 {
                        ConclusionState::default()
                    } else {
                        let p = proposal(entry - 1, 90);
                        ConclusionState {
                            accepted: Some(p.conclusion),
                            source: p.source,
                            cleanup: p.cleanup,
                            generation: 1,
                            sealed,
                        }
                    };
                    let mut summary = ProposalSummary::default();
                    for (i, p) in input.iter().enumerate() {
                        summary.push(p.clone());
                        if i % 2 == 0 {
                            summary.cleanup(diagnostic(100 + i as u16, true));
                        }
                    }
                    assert!(summary.candidate_count() <= 2);
                    assert!(summary.diagnostic_count() <= 6);
                    for stored in 0..=4 {
                        for dropped in [0, u64::MAX - 1, u64::MAX] {
                            let diagnostics = Diagnostics {
                                entries: (0..stored).map(|n| diagnostic(200 + n, true)).collect(),
                                dropped,
                            };
                            let expected = reference(state.clone(), diagnostics.clone(), &input);
                            let actual = summary.clone().apply(state.clone(), diagnostics);
                            assert_eq!(
                                (actual.state, actual.diagnostics),
                                expected,
                                "sequence {sequence}, length {length}, entry {entry}, sealed {sealed}, stored {stored}, dropped {dropped}"
                            );
                        }
                    }
                }
            }
        }
    }
}
#[test]
fn accepting_candidate_never_subtracts_from_saturated_direct_overflow() {
    let mut summary = ProposalSummary::default();
    summary.push(proposal(3, 1));
    for i in 2..=5 {
        summary.push(proposal(3, i));
    }
    summary.omitted_other_diagnostics = u64::MAX;
    let result = summary.apply(ConclusionState::default(), Diagnostics::default());
    assert_eq!(result.diagnostics.entries.len(), 4);
    assert_eq!(result.diagnostics.dropped, u64::MAX);
    assert_eq!(result.state.source, Some(SourceId(1)));
}
#[test]
fn repeated_failure_occurrence_is_a_diagnostic_for_every_handoff() {
    let mut summary = ProposalSummary::default();
    for custody in 1..=8 {
        let mut same = proposal(3, 1);
        same.source = Some(SourceId(custody));
        summary.push(same);
    }
    let result = summary.apply(ConclusionState::default(), Diagnostics::default());
    assert_eq!(result.state.source, Some(SourceId(1)));
    assert_eq!(result.diagnostics.entries.len(), 4);
    assert_eq!(result.diagnostics.dropped, 3);
    assert!(
        result
            .diagnostics
            .entries
            .iter()
            .all(|d| d == &diagnostic(1, false))
    );
}
