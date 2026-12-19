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

//! Inspect internal rule selection, traversal or trace state during rewriting.

use super::*;
use crate::optimizer::rewrite::phase::RewritePhase;

#[test]
fn trace_records_phase_and_rule_events() {
    let mut trace = RewriteTrace::default();
    trace.phase_started(RewritePhase::LogicalNormalize);
    trace.iteration_started(RewritePhase::LogicalNormalize, 1);
    trace.rule_skipped(RewritePhase::LogicalNormalize, "RuleA", "disabled");
    trace.rule_matched(RewritePhase::LogicalNormalize, "RuleB");
    trace.rule_changed(RewritePhase::LogicalNormalize, "RuleB", 42);
    trace.rule_rejected(RewritePhase::LogicalNormalize, "RuleC", "not applicable");
    trace.rule_failed(RewritePhase::LogicalNormalize, "RuleD", "boom");
    trace.phase_ended(RewritePhase::LogicalNormalize);

    assert_eq!(trace.events().len(), 8);
    assert!(matches!(
        trace.events()[0],
        RewriteTraceEvent::PhaseStarted {
            phase: RewritePhase::LogicalNormalize,
            ..
        }
    ));
    assert!(matches!(
        trace.events()[4],
        RewriteTraceEvent::RuleChanged {
            phase: RewritePhase::LogicalNormalize,
            rule: "RuleB",
            elapsed_micros: 42
        }
    ));
    assert!(matches!(
        trace.events()[7],
        RewriteTraceEvent::PhaseEnded {
            phase: RewritePhase::LogicalNormalize
        }
    ));
}

#[test]
fn stage_names_returns_unique_labels_in_order() {
    let mut trace = RewriteTrace::default();
    trace.phase_started_with_stage(RewritePhase::LogicalNormalize, "stage-one");
    trace.phase_ended(RewritePhase::LogicalNormalize);
    trace.phase_started_with_stage(RewritePhase::StructuralRewrite, "stage-two");
    trace.phase_ended(RewritePhase::StructuralRewrite);
    trace.phase_started_with_stage(RewritePhase::StructuralRewrite, "stage-three");
    trace.phase_ended(RewritePhase::StructuralRewrite);

    assert_eq!(
        trace.stage_names(),
        vec!["stage-one", "stage-two", "stage-three"]
    );
}

#[test]
fn counter_helpers_aggregate_rule_events() {
    let mut trace = RewriteTrace::default();
    trace.rule_changed(RewritePhase::LogicalNormalize, "RuleA", 0);
    trace.rule_changed(RewritePhase::LogicalNormalize, "RuleA", 0);
    trace.rule_changed(RewritePhase::StructuralRewrite, "RuleB", 0);
    trace.rule_rejected(RewritePhase::Validation, "RuleC", "rejected: missing input");
    trace.rule_failed(RewritePhase::Validation, "RuleD", "boom");

    assert_eq!(trace.changed_rules_count(), 3);
    assert_eq!(trace.rejected_rules_count(), 1);
    assert_eq!(trace.failed_rules_count(), 1);
}
