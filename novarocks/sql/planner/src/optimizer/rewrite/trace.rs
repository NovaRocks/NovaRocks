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

use crate::optimizer::rewrite::phase::RewritePhase;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RewriteTraceEvent {
    PhaseStarted {
        phase: RewritePhase,
        stage: &'static str,
    },
    PhaseEnded {
        phase: RewritePhase,
    },
    IterationStarted {
        phase: RewritePhase,
        iteration: usize,
    },
    RuleSkipped {
        phase: RewritePhase,
        rule: &'static str,
        reason: String,
    },
    RuleMatched {
        phase: RewritePhase,
        rule: &'static str,
    },
    RuleChanged {
        phase: RewritePhase,
        rule: &'static str,
        elapsed_micros: u128,
    },
    RuleRejected {
        phase: RewritePhase,
        rule: &'static str,
        message: String,
    },
    RuleFailed {
        phase: RewritePhase,
        rule: &'static str,
        message: String,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RewriteTrace {
    events: Vec<RewriteTraceEvent>,
}

impl RewriteTrace {
    pub(crate) fn events(&self) -> &[RewriteTraceEvent] {
        &self.events
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn phase_started(&mut self, phase: RewritePhase) {
        self.events.push(RewriteTraceEvent::PhaseStarted {
            stage: phase.as_str(),
            phase,
        });
    }

    pub(crate) fn phase_started_with_stage(&mut self, phase: RewritePhase, stage: &'static str) {
        self.events
            .push(RewriteTraceEvent::PhaseStarted { phase, stage });
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn stage_names(&self) -> Vec<&'static str> {
        self.events
            .iter()
            .filter_map(|event| {
                if let RewriteTraceEvent::PhaseStarted { stage, .. } = event {
                    Some(*stage)
                } else {
                    None
                }
            })
            .collect()
    }

    pub(crate) fn phase_ended(&mut self, phase: RewritePhase) {
        self.events.push(RewriteTraceEvent::PhaseEnded { phase });
    }

    pub(crate) fn iteration_started(&mut self, phase: RewritePhase, iteration: usize) {
        self.events
            .push(RewriteTraceEvent::IterationStarted { phase, iteration });
    }

    pub(crate) fn rule_skipped(
        &mut self,
        phase: RewritePhase,
        rule: &'static str,
        reason: impl Into<String>,
    ) {
        self.events.push(RewriteTraceEvent::RuleSkipped {
            phase,
            rule,
            reason: reason.into(),
        });
    }

    pub(crate) fn rule_matched(&mut self, phase: RewritePhase, rule: &'static str) {
        self.events
            .push(RewriteTraceEvent::RuleMatched { phase, rule });
    }

    pub(crate) fn rule_changed(
        &mut self,
        phase: RewritePhase,
        rule: &'static str,
        elapsed_micros: u128,
    ) {
        self.events.push(RewriteTraceEvent::RuleChanged {
            phase,
            rule,
            elapsed_micros,
        });
    }

    pub(crate) fn rule_rejected(
        &mut self,
        phase: RewritePhase,
        rule: &'static str,
        message: impl Into<String>,
    ) {
        self.events.push(RewriteTraceEvent::RuleRejected {
            phase,
            rule,
            message: message.into(),
        });
    }

    pub(crate) fn rule_failed(
        &mut self,
        phase: RewritePhase,
        rule: &'static str,
        message: impl Into<String>,
    ) {
        self.events.push(RewriteTraceEvent::RuleFailed {
            phase,
            rule,
            message: message.into(),
        });
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn changed_rules_count(&self) -> usize {
        self.events
            .iter()
            .filter(|e| matches!(e, RewriteTraceEvent::RuleChanged { .. }))
            .count()
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn rejected_rules_count(&self) -> usize {
        self.events
            .iter()
            .filter(|e| matches!(e, RewriteTraceEvent::RuleRejected { .. }))
            .count()
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn failed_rules_count(&self) -> usize {
        self.events
            .iter()
            .filter(|e| matches!(e, RewriteTraceEvent::RuleFailed { .. }))
            .count()
    }
}

#[cfg(test)]
mod tests;
