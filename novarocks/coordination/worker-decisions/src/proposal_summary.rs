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
    /// Recorded only when this proposal does not decide the conclusion.
    pub diagnostic: Option<Diagnostic>,
    /// A cleanup error decides only a Task without a conclusion. It never
    /// refines a derived one, whatever evidence class it carries.
    pub cleanup: bool,
}
impl Proposal {
    fn originating(&self) -> bool {
        !self.cleanup
            && self.evidence == Some(FailureEvidence::Originating)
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
        } else if self.cleanup && state.accepted.is_some() {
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
    /// The accepted conclusion came from a cleanup error.
    pub cleanup: bool,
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
            self.cleanup = proposal.cleanup;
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
    other_diagnostics: Vec<(u64, Diagnostic)>,
    omitted_other_diagnostics: u64,
}
#[derive(Clone, Copy)]
enum CandidateRetention {
    First,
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
            CandidateRetention::First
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
        match retention {
            CandidateRetention::First => {
                self.first = Some((order, proposal));
                None
            }
            CandidateRetention::Originating => {
                self.originating = Some((order, proposal));
                None
            }
            CandidateRetention::Discard => {
                if let Some(diagnostic) = proposal.diagnostic.take() {
                    self.record_other(order, diagnostic);
                }
                proposal.source
            }
        }
    }
    /// Record a cleanup observation which proposes no conclusion.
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
        self.other_diagnostics.len()
            + self
                .first
                .iter()
                .chain(&self.originating)
                .filter(|(_, proposal)| proposal.diagnostic.is_some())
                .count()
    }
    pub fn is_empty(&self) -> bool {
        self.next_order == 0
    }
    pub fn apply(self, mut state: ConclusionState, mut diagnostics: Diagnostics) -> SummaryResult {
        let mut candidates: Vec<_> = self.first.into_iter().chain(self.originating).collect();
        candidates.sort_by_key(|(order, _)| *order);
        let mut released = Vec::with_capacity(2);
        let mut ordered = self.other_diagnostics;
        for (order, mut proposal) in candidates {
            let previous_source = state.source;
            if state.apply(&proposal) == ConclusionDecision::Keep {
                if let Some(diagnostic) = proposal.diagnostic.take() {
                    ordered.push((order, diagnostic));
                }
                if let Some(source) = proposal.source {
                    released.push(source);
                }
            } else if let Some(source) = previous_source {
                released.push(source);
            }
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
mod tests;
