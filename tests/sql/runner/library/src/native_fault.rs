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

//! One SQL statement owns one native fault selection. Replacing a client
//! submission settles the previous selection before its FE observer is drained.

use crate::{
    LifecycleStatementObservationGuard,
    cluster::TestClusterOwner,
    control_plan::StepControl,
    fault_injection::{FaultStepGuard, configured_query_lifecycle_faults},
    results_record::CaseEvidence,
    statement_controls::PlannedSubmission,
    types::{QueryLifecycleFaultKind as Fault, QueryMeta, SqlStep},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::native_fault::{NativeFaultWindow, Requirement};
use novarocks_dev_controls::target_binding::{
    StatementExecutionBinding, TaskObservationKind as Kind,
};
use serde_json::{Value, json};
use std::{
    fmt::Write,
    sync::{Arc, Mutex},
    time::Instant,
};

pub(crate) const ORACLE: &str = "native_fault";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Expectation {
    kind: Fault,
    be: usize,
    requirement: Requirement,
}

impl Expectation {
    pub(crate) fn selected(meta: &QueryMeta) -> Option<Self> {
        let configured = configured_query_lifecycle_faults(meta);
        let [fault] = configured.as_slice() else {
            return None;
        };
        let requirement = match fault.kind {
            Fault::TaskUpdateTerminalAckDrop
                if meta.hold_task_status_until_replay == Some(true) =>
            {
                Requirement::MatchedReplay
            }
            Fault::TaskUpdateTerminalAckDrop
            | Fault::CreateTaskAckDrop
            | Fault::NodeExecutionCreationHeaderAckDrop
            | Fault::TaskStatusSubscriptionDrop => Requirement::Hit,
            _ => return None,
        };
        Some(Self {
            kind: fault.kind,
            be: fault.be_index,
            requirement,
        })
    }

    pub(crate) fn needs_task_observation(self) -> bool {
        matches!(
            self.kind,
            Fault::NodeExecutionCreationHeaderAckDrop | Fault::TaskStatusSubscriptionDrop
        )
    }

    fn check_observations(
        self,
        owner: &dyn TestClusterOwner,
        token: &str,
        hit: &StatementExecutionBinding,
        facts: &mut Vec<Value>,
    ) -> Result<()> {
        if !self.needs_task_observation() {
            return Ok(());
        }
        let mut observed = |index, kind| -> Result<bool> {
            let Some(record) = owner.selected_task_observation(index, token, kind)? else {
                return Ok(false);
            };
            ensure!(
                record.fact.kind() == kind
                    && record.binding.backend_index == index
                    && record.binding.statement_run_token == token
                    && record.binding.execution()? == hit.execution()?
                    && (index != self.be || record.binding == *hit),
                "BE[{index}] {kind:?} differs from the selected fault execution"
            );
            facts.push(
                json!({"backend_index":index, "worker":record.binding.worker_process_id,
                              "fact": record.fact}),
            );
            Ok(true)
        };
        match self.kind {
            Fault::NodeExecutionCreationHeaderAckDrop => {
                let mut applied = 0;
                let mut target_applied = false;
                for index in 0..owner.be_count() {
                    if observed(index, Kind::HeaderApplied)? {
                        applied += 1;
                        target_applied |= index == self.be;
                    }
                }
                let replay = observed(self.be, Kind::HeaderIdempotent)?;
                // Preserve the three-participant placement assertion on the
                // actual topology. A different BE's replay cannot satisfy it.
                ensure!(
                    applied >= 3 && target_applied,
                    "creation header applied on {applied} BE(s), target applied={target_applied}"
                );
                ensure!(
                    replay,
                    "BE[{}] did not receive the original creation header again",
                    self.be
                );
            }
            Fault::TaskStatusSubscriptionDrop => {
                let recovered = observed(self.be, Kind::StreamRecovered)?;
                let mut terminal = false;
                for index in 0..owner.be_count() {
                    terminal |= observed(index, Kind::TerminalRetained)?;
                }
                ensure!(
                    recovered,
                    "BE[{}] did not deliver successor catch-up",
                    self.be
                );
                ensure!(
                    terminal,
                    "no retained terminal Task in the recovered execution"
                );
            }
            _ => unreachable!("only header and subscription faults require Task observations"),
        }
        Ok(())
    }
}

struct Selection {
    expected: Expectation,
    token: Option<String>,
    owner: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    deadline: Instant,
    submissions: Vec<Value>,
    facts: Vec<Value>,
    result: Option<Result<()>>,
}

impl Selection {
    fn verify(&mut self, current: Option<&LifecycleStatementObservationGuard>) -> Result<()> {
        let token = self
            .token
            .as_deref()
            .context("missing original native fault selection")?;
        let mut owner = self
            .owner
            .lock()
            .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
        let expected = self.expected;
        ensure!(
            Instant::now() < self.deadline,
            "native fault verification deadline expired"
        );
        let hits = NativeFaultWindow::new(
            expected.kind.as_str(),
            token,
            [expected.be],
            expected.requirement,
        )
        .finish(owner.as_ref())?;
        let [hit] = hits.as_slice() else {
            anyhow::bail!("expected one native fault binding")
        };
        ensure!(
            hit.backend_index == expected.be && hit.statement_run_token == token,
            "fault hit belongs to another selection"
        );
        let original = current.context("native fault has no original statement observation")?;
        owner.verify_statement_execution(&original.observation, &hits, self.deadline)?;
        self.facts.push(json!({
            "backend_index":hit.backend_index, "worker":hit.worker_process_id,
            "query_id_hi":hit.query_id_hi, "query_id_lo":hit.query_id_lo, "attempt_id":hit.attempt_id,
            "hit":true,"matched_replay":expected.requirement == Requirement::MatchedReplay,
        }));
        expected.check_observations(owner.as_ref(), token, hit, &mut self.facts)?;
        ensure!(
            Instant::now() < self.deadline,
            "native fault verification exceeded original deadline"
        );
        Ok(())
    }

    fn record(self, step: &SqlStep, evidence: &mut CaseEvidence, log: &mut String) -> bool {
        let result = self
            .result
            .expect("native fault verified before retirement");
        let action = self.expected.kind.as_str();
        let backend = self.expected.be;
        evidence.record(
            step,
            ORACLE,
            result.is_ok(),
            json!({
                "action":action, "backend_index":backend,
                "require_matched_replay":self.expected.requirement == Requirement::MatchedReplay,
                "submissions":self.submissions, "facts":self.facts,
            }),
        );
        if let Err(error) = result {
            let reason = format!("native fault {action} BE[{backend}]: {error:#}");
            let _ = writeln!(log, "    ❌ {reason}");
            evidence.record_independent_failure(Some(step.query_number), reason);
            return false;
        }
        let _ = writeln!(log, "    ✅ native fault {action} BE[{backend}] verified");
        true
    }
}

/// This owner survives both the transient and the outer retry loop. Only
/// the first submission owns the action; each POST gets its own FE observer.
#[derive(Default)]
pub(crate) struct StepLifecycle {
    pub(crate) observation: Option<LifecycleStatementObservationGuard>,
    guard: Option<FaultStepGuard>,
    selection: Option<Selection>,
    cleanup_errors: Vec<String>,
}

impl StepLifecycle {
    pub(crate) fn new(
        step: &SqlStep,
        control: Option<&StepControl>,
        guard: FaultStepGuard,
        owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
        deadline: Instant,
    ) -> Self {
        let selection = Expectation::selected(&step.meta).map(|expected| {
            let token = control
                .filter(|plan| plan.rpc_faults == [(expected.be, expected.kind.as_str())])
                .and_then(|plan| plan.submissions.first())
                .map(|s| s.run_token.clone());
            Selection {
                expected,
                token,
                owner: Arc::clone(owner),
                deadline,
                submissions: vec![],
                facts: vec![],
                result: None,
            }
        });
        Self {
            guard: Some(guard),
            selection,
            ..Self::default()
        }
    }

    fn retire(&mut self) {
        if let Some(selection) = &mut self.selection
            && selection.result.is_none()
        {
            selection.result = Some(selection.verify(self.observation.as_ref()));
        }
        if let Some(guard) = self.guard.take()
            && let Err(error) = guard.finish()
        {
            self.cleanup_errors
                .push(format!("query lifecycle fault cleanup: {error:#}"));
        }
    }

    pub(crate) fn before_submission(&mut self, target: &PlannedSubmission) -> Result<()> {
        if let Some(selection) = &mut self.selection {
            let selected = selection.token.as_deref() == Some(target.run_token.as_str());
            selection.submissions.push(json!({
                "outer_attempt":target.outer_attempt, "transient_attempt":target.transient_attempt,
                "statement_index":target.statement_index, "selected":selected,
            }));
            if !selected {
                self.retire();
            }
        }
        if let Some(mut previous) = self.observation.take() {
            previous.drain().inspect_err(|error| {
                self.cleanup_errors
                    .push(format!("previous statement observation cleanup: {error:#}"))
            })?;
        }
        Ok(())
    }

    /// Settle action evidence and cleanup once, even if activation or POST
    /// failed. The independent structured assertion gets its guard back.
    pub(crate) fn finish(
        mut self,
        step: &SqlStep,
        evidence: &mut CaseEvidence,
        log: &mut String,
        keep_structured: bool,
    ) -> (bool, Option<LifecycleStatementObservationGuard>) {
        self.retire();
        let mut ok = self
            .selection
            .is_none_or(|selection| selection.record(step, evidence, log));
        if !keep_structured
            && let Some(mut guard) = self.observation.take()
            && let Err(error) = guard.drain()
        {
            self.cleanup_errors
                .push(format!("statement observation cleanup: {error:#}"));
        }
        for reason in self.cleanup_errors {
            ok = false;
            let _ = writeln!(log, "    ❌ {reason}");
            evidence.record_case_cleanup_failure(Some(step.query_number), reason);
        }
        (ok, self.observation)
    }

    pub(crate) fn finish_failed_step(
        self,
        step: &SqlStep,
        evidence: &mut CaseEvidence,
        log: &mut String,
    ) {
        self.finish(step, evidence, log, false);
    }
}

#[cfg(test)]
mod tests;
