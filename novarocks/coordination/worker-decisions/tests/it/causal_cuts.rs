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

use novarocks_execution_types::{
    AbortCause, CancelReason, SafeDetail, TaskConclusion, TaskFailure, TaskFailurePhase,
    TerminationDetail,
    failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
};
use novarocks_worker_decisions::proposal_summary::{
    CausalSegments, ConclusionState, CutError, CutId, Diagnostic, Diagnostics, Proposal, SourceId,
};
use std::num::NonZeroU16;

fn diagnostic(ordinal: u16, cleanup: bool) -> Diagnostic {
    Diagnostic {
        phase: TaskFailurePhase::Execution,
        fact: FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(ordinal).unwrap()),
        ),
        detail: SafeDetail::truncating(&format!("failure {ordinal}")),
        cleanup,
    }
}

fn termination(detail: TerminationDetail) -> Proposal {
    Proposal {
        conclusion: TaskConclusion::Terminated(detail),
        evidence: None,
        source: None,
        diagnostic: None,
    }
}

fn failure(ordinal: u16) -> Proposal {
    let diagnostic = diagnostic(ordinal, false);
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            diagnostic.fact,
            diagnostic.detail.clone(),
        ))),
        evidence: Some(FailureEvidence::Originating),
        source: Some(SourceId(u64::from(ordinal))),
        diagnostic: Some(diagnostic),
    }
}

fn assert_segment_bound(cuts: &CausalSegments) {
    assert!(cuts.resident_segments() <= cuts.resident_cuts() + 2);
}

#[test]
fn reservation_precheck_does_not_publish_a_cell_or_advance_its_identity() {
    let mut cuts = CausalSegments::default();
    assert_eq!(
        cuts.check_reserve_cut(CutId(0)),
        Err(CutError::IdentityOrder)
    );
    cuts.check_reserve_cut(CutId(1)).unwrap();
    assert_eq!(cuts.resident_cuts(), 0);
    assert_eq!(cuts.next_cut(), None);
    cuts.reserve_cut(CutId(1), 1).unwrap();
    cuts.check_reserve_cut(CutId(2)).unwrap();
    assert_eq!(cuts.resident_cuts(), 1);
    cuts.seal_cut(CutId(1)).unwrap();
    cuts.begin_consume(CutId(1)).unwrap();
    cuts.finish_consume(CutId(1)).unwrap();
    cuts.observe_captures_exit(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    cuts.consume(CutId(1), 0).unwrap();
    cuts.retire(CutId(1)).unwrap();
    cuts.check_reserve_cut(CutId(2)).unwrap();
    assert_eq!(cuts.resident_cuts(), 0);
    cuts.reserve_cut(CutId(2), 0).unwrap();
    cuts.seal_cut(CutId(2)).unwrap();
    cuts.begin_abandon(CutId(2)).unwrap();
    assert_eq!(cuts.check_reserve_cut(CutId(3)), Err(CutError::NotReady));
}

#[test]
fn cut_reuse_waits_for_consumption_effects_and_capture_exit() {
    let mut cuts = CausalSegments::default();
    cuts.reserve_cut(CutId(1), 3).unwrap();
    cuts.push(termination(TerminationDetail::Aborted(
        AbortCause::PeerTaskFailed,
    )));
    cuts.seal_cut(CutId(1)).unwrap();
    cuts.reserve_cut(CutId(2), 1).unwrap();
    assert_eq!(cuts.resident_cuts(), 2);
    assert_eq!(cuts.resident_segments(), 2);
    let summary = cuts.begin_consume(CutId(1)).unwrap();
    cuts.push(failure(2));
    assert_eq!(cuts.resident_segments(), 2);
    assert!(
        summary
            .apply(ConclusionState::default(), Diagnostics::default())
            .state
            .accepted
            .is_some()
    );
    cuts.finish_consume(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    cuts.consume(CutId(1), 0).unwrap();
    cuts.observe_captures_exit(CutId(1)).unwrap();
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.consume(CutId(1), 1).unwrap();
    cuts.retire(CutId(1)).unwrap();
    assert_eq!(cuts.resident_cuts(), 1);
    assert_eq!(cuts.reserve_cut(CutId(1), 1), Err(CutError::IdentityOrder));
}

#[test]
fn open_core_ack_unblocks_a_prepaid_cut_without_reusing_original_source_custody() {
    use novarocks_control_runtime_core::completion::Consumption;
    let input = [
        failure(1),
        failure(2),
        termination(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        failure(4),
    ];
    let mut cuts = CausalSegments::default();
    cuts.reserve_cut(CutId(1), 1).unwrap();
    assert_eq!(cuts.push(input[0].clone()), None);
    cuts.cleanup(diagnostic(100, true));
    assert_eq!(cuts.push(input[1].clone()), Some(SourceId(2)));
    let open = cuts.begin_open().unwrap();
    assert_segment_bound(&cuts);
    cuts.push(input[2].clone());
    cuts.cleanup(diagnostic(102, true));
    assert_eq!(cuts.push(input[3].clone()), Some(SourceId(4)));
    cuts.seal_cut(CutId(1)).unwrap();
    assert_eq!(cuts.resident_segments(), 3);
    assert_segment_bound(&cuts);
    assert!(matches!(
        cuts.begin_consume(CutId(1)),
        Err(CutError::Consuming)
    ));
    assert_eq!(cuts.core_consumption(CutId(1)), Some(Consumption::Pending));
    let open_result = open.apply(ConclusionState::default(), Diagnostics::default());
    cuts.observe_open_consumed().unwrap();
    assert_eq!(cuts.observe_open_consumed(), Err(CutError::NotReady));
    let closing = cuts.begin_consume(CutId(1)).unwrap();
    assert_eq!(
        cuts.resident_segments(),
        3,
        "open custody and current cut occupy different slots"
    );
    assert_segment_bound(&cuts);
    let result = closing.apply(open_result.state, open_result.diagnostics);
    assert_eq!(
        (result.state, result.diagnostics),
        (
            ConclusionState {
                accepted: Some(input[0].conclusion.clone()),
                source: Some(SourceId(1)),
                generation: 1,
                sealed: false,
            },
            Diagnostics {
                entries: vec![
                    diagnostic(100, true),
                    diagnostic(2, false),
                    diagnostic(102, true),
                    diagnostic(4, false),
                ],
                dropped: 0,
            }
        )
    );
    assert!(
        result.released.is_empty(),
        "the same-segment definite loser was returned at handoff"
    );
    cuts.finish_consume(CutId(1)).unwrap();
    assert_eq!(cuts.core_consumption(CutId(1)), Some(Consumption::Consumed));
    assert!(matches!(cuts.begin_open(), Err(CutError::Consuming)));
    cuts.reserve_cut(CutId(2), 1).unwrap();
    assert_eq!(cuts.resident_cuts(), 2);
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.observe_captures_exit(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.consume(CutId(1), 0).unwrap();
    cuts.retire(CutId(1)).unwrap();
    assert_eq!(
        cuts.resident_segments(),
        2,
        "the slow original source still occupies the open custody slot"
    );
    assert_segment_bound(&cuts);
    assert_eq!(cuts.resident_cuts(), 1);
    cuts.push(failure(5));
    assert!(matches!(cuts.begin_open(), Err(CutError::Consuming)));
    cuts.finish_open().unwrap();
    cuts.begin_open().unwrap();
    cuts.finish_open().unwrap();
    assert_segment_bound(&cuts);
}
