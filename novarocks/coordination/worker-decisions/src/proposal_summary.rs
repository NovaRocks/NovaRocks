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

//! Summaries of adjacent proposals from the same Task in queue order.
//!
//! Only neutral facts and custody IDs enter this module. The caller disposes
//! every returned losing source after releasing its ingress lock.

use novarocks_execution_types::{
    ConclusionDecision, SafeDetail, TaskConclusion, TaskFailurePhase, TerminationDetail,
    decide_conclusion, decide_reported_failure,
    failure::{FailureEvidence, FailureFact},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct SourceId(pub u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    pub phase: TaskFailurePhase,
    pub fact: FailureFact,
    /// Already safe, bounded projection; never an arbitrary error source.
    pub detail: SafeDetail,
    pub cleanup: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Proposal {
    pub conclusion: TaskConclusion,
    pub evidence: Option<FailureEvidence>,
    /// Each handoff receives its own custody ID even when the originating
    /// failure occurrence is the same shared object. IDs do not deduplicate.
    pub source: Option<SourceId>,
    pub diagnostic: Option<Diagnostic>,
}
impl Proposal {
    fn originating(&self) -> bool {
        self.evidence == Some(FailureEvidence::Originating)
            && matches!(
                self.conclusion,
                TaskConclusion::Terminated(TerminationDetail::Failed(_))
            )
    }
    fn decide(&self, state: &ConclusionState) -> ConclusionDecision {
        if state.sealed {
            assert!(
                state.accepted.is_some(),
                "terminal Task retains its accepted conclusion"
            );
            ConclusionDecision::Keep
        } else if let Some(evidence) = self.evidence {
            decide_reported_failure(state.accepted.as_ref(), &self.conclusion, evidence)
        } else {
            decide_conclusion(state.accepted.as_ref(), &self.conclusion)
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConclusionState {
    pub accepted: Option<TaskConclusion>,
    pub source: Option<SourceId>,
    pub generation: u64,
    pub sealed: bool,
}
impl ConclusionState {
    pub fn apply(&mut self, proposal: &Proposal) -> ConclusionDecision {
        let decision = proposal.decide(self);
        if decision != ConclusionDecision::Keep {
            self.generation = self
                .generation
                .checked_add(1)
                .expect("conclusion generation exhausted");
            self.accepted = Some(proposal.conclusion.clone());
            self.source = proposal.source;
        }
        decision
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Diagnostics {
    pub entries: Vec<Diagnostic>,
    pub dropped: u64,
}
impl Diagnostics {
    pub fn record(&mut self, value: Diagnostic) {
        if self.entries.len() < 4 {
            self.entries.push(value);
        } else {
            self.dropped = self.dropped.saturating_add(1);
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ProposalSummary {
    next_order: u64,
    first: Option<(u64, Proposal)>,
    originating: Option<(u64, Proposal)>,
    originating_diagnostic: Option<(u64, Diagnostic)>,
    other_diagnostics: Vec<(u64, Diagnostic)>,
    omitted_other_diagnostics: u64,
}
#[derive(Clone, Copy)]
enum CandidateRetention {
    First { originating: bool },
    Originating,
    Discard,
}
#[derive(Debug)]
pub struct SummaryResult {
    pub state: ConclusionState,
    pub diagnostics: Diagnostics,
    /// Candidate sources no longer held by the accepted snapshot.
    pub released: Vec<SourceId>,
}
impl ProposalSummary {
    fn order(&mut self) -> u64 {
        let order = self.next_order;
        self.next_order = order
            .checked_add(1)
            .expect("proposal segment ordinal exhausted");
        order
    }
    fn record_other(&mut self, order: u64, diagnostic: Diagnostic) {
        if self.other_diagnostics.len() < 4 {
            self.other_diagnostics.push((order, diagnostic));
        } else {
            self.omitted_other_diagnostics = self.omitted_other_diagnostics.saturating_add(1);
        }
    }
    fn candidate_retention(&self, proposal: &Proposal) -> CandidateRetention {
        let first_origin = proposal.originating()
            && self.originating.is_none()
            && !self
                .first
                .as_ref()
                .is_some_and(|(_, first)| first.originating());
        if self.first.is_none() {
            CandidateRetention::First {
                originating: first_origin,
            }
        } else if first_origin {
            CandidateRetention::Originating
        } else {
            CandidateRetention::Discard
        }
    }
    /// At most two original custody IDs, in proposal order, without allocating
    /// or manufacturing an ID for a candidate which has no source.
    pub fn candidate_sources(&self) -> impl Iterator<Item = SourceId> + '_ {
        self.first
            .iter()
            .chain(self.originating.iter())
            .filter_map(|(_, proposal)| proposal.source)
    }
    /// Returns only sources guaranteed to lose for every legal entry state.
    pub fn push(&mut self, mut proposal: Proposal) -> Option<SourceId> {
        let retention = self.candidate_retention(&proposal);
        let order = self.order();
        let diagnostic = proposal.diagnostic.take();
        if matches!(
            retention,
            CandidateRetention::First { originating: true } | CandidateRetention::Originating
        ) {
            if let Some(diagnostic) = diagnostic {
                self.originating_diagnostic = Some((order, diagnostic));
            }
        } else if let Some(diagnostic) = diagnostic {
            self.record_other(order, diagnostic);
        }
        match retention {
            CandidateRetention::First { .. } => {
                self.first = Some((order, proposal));
                None
            }
            CandidateRetention::Originating => {
                self.originating = Some((order, proposal));
                None
            }
            CandidateRetention::Discard => proposal.source,
        }
    }
    pub fn cleanup(&mut self, diagnostic: Diagnostic) {
        let order = self.order();
        self.record_other(order, diagnostic);
    }
    #[cfg(test)]
    fn candidate_count(&self) -> usize {
        usize::from(self.first.is_some()) + usize::from(self.originating.is_some())
    }
    #[cfg(test)]
    fn diagnostic_count(&self) -> usize {
        self.other_diagnostics.len() + usize::from(self.originating_diagnostic.is_some())
    }
    pub fn is_empty(&self) -> bool {
        self.next_order == 0
    }
    pub fn apply(self, mut state: ConclusionState, mut diagnostics: Diagnostics) -> SummaryResult {
        let mut candidates: Vec<_> = self.first.into_iter().chain(self.originating).collect();
        candidates.sort_by_key(|(order, _)| *order);
        let mut candidate_lost = false;
        let mut released = Vec::with_capacity(2);
        for (_, proposal) in candidates {
            let previous_source = state.source;
            let decision = state.apply(&proposal);
            if proposal.originating() {
                candidate_lost = decision == ConclusionDecision::Keep;
            }
            if decision == ConclusionDecision::Keep {
                if let Some(source) = proposal.source {
                    released.push(source);
                }
            } else if let Some(source) = previous_source {
                released.push(source);
            }
        }
        let mut ordered = self.other_diagnostics;
        if candidate_lost && let Some(candidate) = self.originating_diagnostic {
            ordered.push(candidate);
        }
        ordered.sort_by_key(|(order, _)| *order);
        for (_, diagnostic) in ordered {
            diagnostics.record(diagnostic);
        }
        // Count direct overflow. Never subtract an accepted candidate from a
        // saturated total; that would undercount at u64::MAX.
        diagnostics.dropped = diagnostics
            .dropped
            .saturating_add(self.omitted_other_diagnostics);
        SummaryResult {
            state,
            diagnostics,
            released,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
    use novarocks_execution_types::{AbortCause, CancelReason, TaskFailure};
    use std::num::NonZeroU16;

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
            let decision = if state.sealed {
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
            for sequence in 0..5_u32.pow(length) {
                let mut code = sequence;
                let input: Vec<_> = (0..length)
                    .map(|i| {
                        let p = proposal((code % 5) as u8, (i + 1) as u16);
                        code /= 5;
                        p
                    })
                    .collect();
                for entry in 0..6 {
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
                        assert!(summary.diagnostic_count() <= 5);
                        for stored in 0..=4 {
                            for dropped in [0, u64::MAX - 1, u64::MAX] {
                                let diagnostics = Diagnostics {
                                    entries: (0..stored)
                                        .map(|n| diagnostic(200 + n, true))
                                        .collect(),
                                    dropped,
                                };
                                let expected =
                                    reference(state.clone(), diagnostics.clone(), &input);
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
}
