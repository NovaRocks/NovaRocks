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

//! Runs the statements of one case on the engines an invocation needs.
//!
//! The target keeps its own step loop. After each of its statements the same
//! statement runs on the reference, and only then may the next one start.
//! Without a target the reference follows the script by itself.

use crate::case_binding::CaseBinding;
use crate::difference::{
    Expectation, Judged, Next, ScriptCheck, Side, StatementObservation, StepInputs,
    StepObservation, StepOutcome, StepReport, Verdict, next_after,
};
use crate::execution_plan::{Engine, StepPolicy};
use crate::recording::{Publication, Recording};
use crate::results_record::CaseEvidence;
use crate::session::replay::{
    Effect, Omission, ReplayStatement, align_reference_session, prepare_step,
};
use crate::session::{StatementGate, TrinoCaseSession, split_trino_step_sql};
use crate::types::{ResultSet, SqlCase, SqlStatementOutcome, SqlStep};
use crate::{CaseOutcome, CaseStatus, SuiteRunContext};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// The reference's own context and names for a case the target also runs.
#[derive(Clone, Copy)]
pub(crate) struct Peer<'a> {
    pub ctx: &'a SuiteRunContext,
    pub case: &'a SqlCase,
}

/// The recorded answers of one case, kept apart from its execution: a missing
/// or broken file never prevents the engines from being compared.
pub(crate) enum CaseExpectation {
    /// A statement given on the command line has no script and no file.
    AdHoc,
    /// The rows of this run replace the file. Only the script judges them.
    Recording,
    Unavailable(String),
    Recorded(BTreeMap<usize, ResultSet>),
}

impl CaseExpectation {
    pub(crate) fn load(ctx: &SuiteRunContext, case: &SqlCase) -> Self {
        if ctx.ad_hoc {
            return Self::AdHoc;
        }
        if ctx.mode == crate::Mode::Record {
            return Self::Recording;
        }
        let Some(directory) = &ctx.result_dir else {
            return Self::Unavailable("the suite has no result directory".into());
        };
        let path = crate::results::case_result_path(directory, &case.case_id);
        if !path.exists() {
            return Self::Unavailable(format!("missing expected result file: {}", path.display()));
        }
        match crate::load_case_expectation(&path, case) {
            Ok(sections) => Self::Recorded(sections),
            Err(error) => Self::Unavailable(format!("{error:#}")),
        }
    }

    fn of_step(&self, step: &SqlStep) -> Expectation<'_> {
        match self {
            Self::AdHoc => Expectation::None,
            Self::Recording => Expectation::ScriptOnly,
            Self::Unavailable(reason) => Expectation::Unavailable(reason),
            Self::Recorded(sections) => Expectation::Recorded(sections.get(&step.query_number)),
        }
    }
}

/// What every step of one case is compared with.
pub(crate) struct CaseInputs<'a> {
    pub case: &'a SqlCase,
    pub expectation: CaseExpectation,
    pub order_sensitive_default: bool,
    pub float_epsilon_default: Option<f64>,
    pub reference_names: Option<(&'a str, &'a str)>,
}

impl<'a> CaseInputs<'a> {
    pub(crate) fn new(ctx: &'a SuiteRunContext, case: &'a SqlCase, peer: Option<Peer<'a>>) -> Self {
        Self {
            case,
            expectation: CaseExpectation::load(ctx, case),
            order_sensitive_default: ctx.order_sensitive_default,
            float_epsilon_default: ctx.float_epsilon,
            reference_names: peer.map(|peer| (peer.ctx.run_id.as_str(), ctx.run_id.as_str())),
        }
    }
}

/// Submits prepared statements in one session, each to its terminal response.
pub(crate) trait StatementRunner: Send {
    /// Selects the database the next step names, or the default of the case.
    fn enter_step(&mut self, database: Option<&str>) -> Result<()>;
    /// `syntax_refusal` marks text the script expects the server to reject.
    fn run(&mut self, ordinal: usize, sql: &str, syntax_refusal: bool) -> SqlStatementOutcome;
}

/// The databases and the session one case owns on the reference.
pub(crate) struct ReferenceCase {
    ctx: SuiteRunContext,
    binding: CaseBinding,
    session: TrinoCaseSession,
    omitted_defaults: Vec<Omission>,
}

impl ReferenceCase {
    /// `ctx` and `case` carry the reference's own connection and names.
    pub(crate) fn open(ctx: &SuiteRunContext, case: &SqlCase) -> Result<Self> {
        let binding = CaseBinding::new(ctx, case);
        let opened = (|| {
            for database in &binding.databases {
                binding.reset_database(ctx, database, "reference")?;
            }
            let mut session = TrinoCaseSession::new_with_session_defaults(
                &binding.session,
                ctx.control_deadline(),
                &ctx.session_defaults,
            )
            .context("create the reference session")?;
            let omitted_defaults = align_reference_session(&mut session.state);
            session.set_namespace_guard(binding.guard(ctx, &binding.session, false));
            Ok((session, omitted_defaults))
        })();
        match opened {
            Ok((session, omitted_defaults)) => Ok(Self {
                ctx: ctx.clone(),
                binding,
                session,
                omitted_defaults,
            }),
            Err(error) => {
                let mut error: anyhow::Error = error;
                for database in &binding.databases {
                    if let Err(cleanup) = binding.drop_database(ctx, database, "reference") {
                        error = error.context(format!("cleanup also failed: {cleanup:#}"));
                    }
                }
                Err(error)
            }
        }
    }

    pub(crate) fn omitted_defaults(&self) -> &[Omission] {
        &self.omitted_defaults
    }

    pub(crate) fn begin_cleanup(&mut self) -> Result<()> {
        self.session.begin_cleanup(self.ctx.cleanup_deadline())
    }

    pub(crate) fn drop_databases(&self) -> Vec<String> {
        self.binding
            .databases
            .iter()
            .filter_map(|database| {
                self.binding
                    .drop_database(&self.ctx, database, "reference")
                    .err()
                    .map(|error| {
                        format!("failed to cleanup reference case database {database}: {error:#}")
                    })
            })
            .collect()
    }
}

impl StatementRunner for ReferenceCase {
    fn enter_step(&mut self, database: Option<&str>) -> Result<()> {
        self.session.enter_step(database)
    }

    fn run(&mut self, ordinal: usize, sql: &str, syntax_refusal: bool) -> SqlStatementOutcome {
        let timeout = self.ctx.query_timeout;
        let mut outcome =
            self.session
                .execute_statement(ordinal, timeout, sql, syntax_refusal, |_, _, _| Ok(()));
        if let Some(result) = &mut outcome.result {
            align_reference_columns(&mut result.columns);
        }
        outcome
    }
}

// Without the NUMBER capability, Trino 484 ProtocolUtil sends NUMBER as
// varchar with no length argument. Align only this reference spelling with
// the unbounded type in golden files. The target must keep its full signature.
fn align_reference_columns(columns: &mut [novarocks_test_trino_client::Column]) {
    for column in columns {
        if column.type_name == "varchar"
            && column.type_signature.raw_type == "varchar"
            && column.type_signature.arguments.is_empty()
        {
            column.type_signature =
                crate::golden::parse_type("varchar").expect("unbounded varchar");
        }
    }
}

/// Why the reference cannot stand where the target stands.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Gap {
    reason: String,
    /// The step may leave state behind that the reference will not have.
    lasts: bool,
}

/// Preparation only the target has. An author who knows an equivalent writes
/// `@skip_trino` and `@only_trino` steps, which this check respects.
fn target_only_preparation(step: &SqlStep, statements: &[ReplayStatement]) -> Option<Gap> {
    let meta = &step.meta;
    let gap = |reason: &str, lasts| {
        Some(Gap {
            reason: reason.to_owned(),
            lasts,
        })
    };
    let changes_state = statements
        .iter()
        .any(|statement| statement.effect == Effect::ChangesState);
    if crate::shell::is_shell_step(&step.sql) {
        gap("a shell step runs for NovaRocks only", true)
    } else if meta.iceberg_view_fixture.is_some() || meta.iceberg_orphan_fixture.is_some() {
        gap("the step installs a fixture for NovaRocks only", true)
    } else if meta.publication_service_hold.is_some()
        || meta.publication_catalog_fault.is_some()
        || meta.publication_catalog_concurrent_shell.is_some()
    {
        gap("the step controls a NovaRocks publication", true)
    } else if crate::fault_injection::has_fault(meta) {
        gap("the step injects a NovaRocks fault", changes_state)
    } else {
        None
    }
}

/// One step in progress. The target's session consults it after every
/// statement, and it runs the reference's part of that statement.
pub(crate) struct StepReplay {
    step: SqlStep,
    policy: StepPolicy,
    /// The script's own text, with the names the target uses.
    originals: Vec<String>,
    statements: Vec<ReplayStatement>,
    observed: Vec<StatementObservation>,
    /// A repeated step asks the target again. The reference answers once.
    answered: BTreeMap<usize, Side>,
    target_check: ScriptCheck,
    reference_check: ScriptCheck,
    target_absence: Option<String>,
    reference_absence: Option<String>,
    /// The engines no longer hold the same objects, so the reference cleans up
    /// what it has without being compared.
    separate_cleanup: bool,
    runner: Option<Arc<Mutex<dyn StatementRunner>>>,
    next: Next,
}

impl StepReplay {
    fn reference_side(&mut self, ordinal: usize) -> Side {
        if let Some(reason) = &self.reference_absence {
            return Side::NotRun(reason.clone());
        }
        let Some(sql) = &self.statements[ordinal].submit else {
            return Side::Omitted;
        };
        let Some(runner) = &self.runner else {
            return Side::NotRun("Trino takes no part in this run".into());
        };
        let refusal =
            crate::session::syntax_refusal_ordinal(self.step.meta.expect_trino_error.as_ref())
                == Some(ordinal);
        let facts = lock(runner).run(ordinal, sql, refusal);
        if self.separate_cleanup {
            return Side::NotRun(if facts.failures.is_empty() {
                "Trino cleaned up separately".into()
            } else {
                format!("Trino cleaned up separately: {}", facts.failure_text())
            });
        }
        let verdict = self.reference_check.check(&facts);
        Side::Ran(Box::new(facts), verdict)
    }

    /// Records one statement and decides whether the next one may start.
    fn observe(&mut self, ordinal: usize, target: Side) -> bool {
        if ordinal == 0 {
            self.observed.clear();
        }
        let reference = match (self.answered.get(&ordinal), target.ran()) {
            (Some(answered), _) => answered.clone(),
            (None, Some((_, Verdict::Unanswered(reason)))) if !self.separate_cleanup => {
                Side::NotRun(format!(
                    "not sent because NovaRocks did not answer: {reason}"
                ))
            }
            (None, _) => {
                let side = self.reference_side(ordinal);
                self.answered.insert(ordinal, side.clone());
                side
            }
        };
        let statement = &self.statements[ordinal];
        let refusal_declared = self.reference_check.declares_refusal(ordinal);
        let judged = [(Engine::NovaRocks, &target), (Engine::Trino, &reference)]
            .into_iter()
            .filter_map(|(engine, side)| {
                let (facts, verdict) = side.ran()?;
                Some(Judged {
                    engine,
                    facts,
                    verdict,
                    refusal_declared,
                })
            })
            .collect::<Vec<_>>();
        self.next = next_after(statement.effect, &judged);
        self.observed.push(StatementObservation {
            ordinal,
            original: self.originals[ordinal].clone(),
            effect: statement.effect,
            reference_sql: statement
                .submit
                .clone()
                .filter(|sql| *sql != self.originals[ordinal]),
            omissions: statement.omissions.clone(),
            target,
            reference,
        });
        self.next == Next::Continue
    }

    fn observation(&self) -> StepObservation {
        StepObservation {
            statements: self.observed.clone(),
            reference_absence: self.reference_absence.clone(),
            next: self.next.clone(),
        }
    }

    fn run_without_target(&mut self) {
        let absence = self
            .target_absence
            .clone()
            .unwrap_or_else(|| "NovaRocks takes no part in this run".into());
        for ordinal in 0..self.statements.len() {
            if !self.observe(ordinal, Side::NotRun(absence.clone())) {
                break;
            }
        }
    }
}

impl StatementGate for StepReplay {
    fn after_statement(&mut self, facts: &SqlStatementOutcome) -> bool {
        if facts.ordinal == 0 {
            self.target_check =
                ScriptCheck::new(&self.step, Engine::NovaRocks, self.statements.len());
        }
        let verdict = self.target_check.check(facts);
        self.observe(facts.ordinal, Side::Ran(Box::new(facts.clone()), verdict))
    }
}

/// One case on every engine that takes part, from its first step to cleanup.
pub(crate) struct CaseReplay {
    with_target: bool,
    reference: Option<Arc<Mutex<ReferenceCase>>>,
    runner: Option<Arc<Mutex<dyn StatementRunner>>>,
    /// Later answers no longer follow from the script on either engine.
    stopped: Option<String>,
    /// The reference lacks state the target was given.
    gap: Option<String>,
    current: Option<Arc<Mutex<StepReplay>>>,
    outcomes: Vec<StepOutcome>,
    recording: Option<Recording>,
}

impl CaseReplay {
    pub(crate) fn new(with_target: bool, reference: Option<ReferenceCase>) -> Self {
        let reference = reference.map(|reference| Arc::new(Mutex::new(reference)));
        Self {
            with_target,
            runner: reference
                .clone()
                .map(|reference| reference as Arc<Mutex<dyn StatementRunner>>),
            reference,
            stopped: None,
            gap: None,
            current: None,
            outcomes: Vec::new(),
            recording: None,
        }
    }

    /// Hands the rows of every step to the candidate of a result file.
    pub(crate) fn recording(mut self, recording: Option<Recording>) -> Self {
        self.recording = recording;
        self
    }

    pub(crate) fn compares_engines(&self) -> bool {
        self.with_target && self.runner.is_some()
    }

    /// Ends the case for a reason outside the statements themselves.
    pub(crate) fn stop(&mut self, step: &SqlStep, reason: &str) {
        if !step.meta.cleanup && self.stopped.is_none() {
            self.stopped = Some(format!("step {}: {reason}", step.query_number));
        }
    }

    pub(crate) fn stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
    }

    /// Prepares both engines for one step.
    ///
    /// `reference_step` is the same step with the reference's own names. A shell
    /// step has no statements. It is still entered, because it decides whether
    /// later steps of the reference remain comparable.
    pub(crate) fn begin_step(&mut self, step: &SqlStep, reference_step: &SqlStep) -> Result<()> {
        let policy = StepPolicy::from_meta(&step.meta);
        let expected_error = step.meta.expect_trino_error.as_ref();
        let (originals, statements) = if crate::shell::is_shell_step(&step.sql) {
            (Vec::new(), Vec::new())
        } else {
            (
                split_trino_step_sql(&step.sql, expected_error)?,
                prepare_step(Engine::Trino, &reference_step.sql, expected_error)?,
            )
        };
        ensure!(
            originals.len() == statements.len(),
            "the two engines were given {} and {} statements",
            originals.len(),
            statements.len()
        );
        let mut reference_absence = None;
        if !policy.runs_on(Engine::Trino) {
            reference_absence = policy
                .reason
                .as_ref()
                .map(|reason| format!("@skip_trino: {reason}"));
        } else if let Some(gap) = target_only_preparation(step, &statements) {
            if gap.lasts && !step.meta.cleanup && self.gap.is_none() {
                self.gap = Some(format!(
                    "step {} prepared state Trino does not have: {}",
                    step.query_number, gap.reason
                ));
            }
            reference_absence = Some(gap.reason);
        } else if !step.meta.cleanup {
            reference_absence = self.gap.clone();
        }
        if reference_absence.is_none()
            && let Some(runner) = &self.runner
        {
            lock(runner)
                .enter_step(reference_step.meta.db.as_deref())
                .context("select the database of the step on Trino")?;
        }
        let count = statements.len();
        self.current = Some(Arc::new(Mutex::new(StepReplay {
            target_check: ScriptCheck::new(step, Engine::NovaRocks, count),
            reference_check: ScriptCheck::new(step, Engine::Trino, count),
            target_absence: (self.with_target && !policy.runs_on(Engine::NovaRocks))
                .then(|| "@only_trino".to_owned()),
            step: step.clone(),
            policy,
            originals,
            statements,
            observed: Vec::new(),
            answered: BTreeMap::new(),
            separate_cleanup: step.meta.cleanup && (self.stopped.is_some() || self.gap.is_some()),
            reference_absence,
            runner: self.runner.clone(),
            next: Next::Continue,
        })));
        Ok(())
    }

    /// The gate the target's session consults during the current step.
    pub(crate) fn gate(&self) -> Option<Arc<Mutex<dyn StatementGate>>> {
        self.current
            .clone()
            .map(|step| step as Arc<Mutex<dyn StatementGate>>)
    }

    /// Runs the current step where the target has nothing to do.
    pub(crate) fn run_without_target(&mut self) {
        if let Some(step) = &self.current {
            lock(step).run_without_target();
        }
    }

    /// Whether the target's session reported any statement of this step.
    pub(crate) fn observed_target(&self) -> bool {
        self.current.as_ref().is_some_and(|step| {
            lock(step)
                .observed
                .iter()
                .any(|statement| statement.target.ran().is_some())
        })
    }

    /// Whether the target may repeat the current step without changing what
    /// the reference already answered for.
    pub(crate) fn may_repeat(&self) -> bool {
        self.current.as_ref().is_some_and(|step| {
            lock(step)
                .statements
                .iter()
                .all(|statement| statement.effect == Effect::ReadOnly)
        })
    }

    /// Why the target does not repeat its recorded answer yet.
    pub(crate) fn target_mismatch(&self, inputs: &CaseInputs<'_>) -> Option<String> {
        let step = lock(self.current.as_ref()?);
        let observation = step.observation();
        if let Some(recording) = &self.recording {
            return recording.target_mismatch(&step.step, &observation);
        }
        let report = StepReport::new(&self.step_inputs(inputs, &step), &observation);
        report
            .statements
            .iter()
            .find_map(|statement| statement.target_to_expectation.difference())
            .map(str::to_owned)
    }

    fn step_inputs<'a>(&self, inputs: &'a CaseInputs<'_>, step: &'a StepReplay) -> StepInputs<'a> {
        StepInputs {
            step: &step.step,
            policy: &step.policy,
            case: inputs.case,
            compares_engines: self.compares_engines(),
            expectation: inputs.expectation.of_step(&step.step),
            order_sensitive_default: inputs.order_sensitive_default,
            float_epsilon_default: inputs.float_epsilon_default,
            reference_names: inputs.reference_names,
        }
    }

    /// Compares what the current step produced and records it once.
    pub(crate) fn finish_step(
        &mut self,
        inputs: &CaseInputs<'_>,
        evidence: &mut CaseEvidence,
        log: &mut String,
    ) -> Option<StepReport> {
        let current = self.current.take()?;
        let step = lock(&current);
        let observation = step.observation();
        let mut report = StepReport::new(&self.step_inputs(inputs, &step), &observation);
        if let Next::Stop(reason) = &observation.next
            && !step.step.meta.cleanup
            && self.stopped.is_none()
        {
            self.stopped = Some(format!("step {}: {reason}", step.step.query_number));
        }
        let mut lines = report.lines();
        if let Some(recording) = &mut self.recording {
            if report.failed {
                let reason = lines.first().map_or("the step failed", String::as_str);
                recording.discard(format!("step {}: {reason}", report.step));
            } else if let Err(error) = recording.accept(&step.step, &observation) {
                let reason = format!("nothing to record: {error:#}");
                recording.discard(format!("step {}: {reason}", report.step));
                lines.push(reason);
                report.failed = true;
            }
        }
        let failed = report.failed;
        let _ = writeln!(
            log,
            "    {} {}",
            match (failed, report.outcome.failed()) {
                (true, _) => "❌",
                (false, true) => "⚠️",
                (false, false) => "✅",
            },
            report.outcome.label()
        );
        for line in &lines {
            let _ = writeln!(log, "      {line}");
        }
        if crate::results_record::required(&step.step).contains(&"result_set") {
            let rules = report
                .statements
                .iter()
                .map(|statement| statement.rules)
                .collect::<Vec<_>>();
            evidence.record(
                &step.step,
                "result_set",
                !failed,
                serde_json::json!({"rules": rules, "explain_rewritten": false}),
            );
        }
        // The runner has already named the fault that kept this step unanswered.
        let named = report.outcome == StepOutcome::Fault
            && evidence
                .failure
                .as_ref()
                .is_some_and(|failure| failure["statement_index"] == report.step);
        if failed && !named {
            evidence.record_failure(serde_json::json!({
                "class": if report.outcome == StepOutcome::Different { "mismatch" } else { "error" },
                "error": lines.join("\n"),
                "error_code": null,
                "statement_index": report.step,
                "actual_digest": null,
            }));
        }
        evidence.diagnostics.push(serde_json::json!({
            "step": report.step, "kind": "step_comparison", "details": report,
        }));
        self.outcomes.push(report.outcome);
        Some(report)
    }

    /// How many steps ended in each way. A step counts once.
    pub(crate) fn summary(&self) -> String {
        let mut counts = BTreeMap::<StepOutcome, usize>::new();
        for outcome in &self.outcomes {
            *counts.entry(*outcome).or_default() += 1;
        }
        counts
            .iter()
            .map(|(outcome, count)| format!("{}={count}", outcome.label()))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Writes the recorded rows, if this run records any, and says whether
    /// the file now holds the answers of this run.
    ///
    /// The databases of the case still exist. What their cleanup does later
    /// says nothing about answers that were already received.
    pub(crate) fn publish(
        &mut self,
        case_failed: bool,
        evidence: &mut CaseEvidence,
        log: &mut String,
    ) -> bool {
        let Some(mut recording) = self.recording.take() else {
            return true;
        };
        if case_failed {
            recording.discard("the case failed outside its recorded rows");
        }
        match recording.publish() {
            Ok(publication) => {
                let _ = match &publication {
                    Publication::Written { path, steps, .. } => {
                        writeln!(log, "    ✅ recorded steps {steps:?} -> {}", path.display())
                    }
                    Publication::Unchanged { path } => {
                        writeln!(log, "    ✅ recorded no change -> {}", path.display())
                    }
                };
                evidence
                    .diagnostics
                    .push(serde_json::json!({"kind": "recording", "details": publication}));
                let Publication::Written { path, created, .. } = &publication else {
                    return true;
                };
                let reported = crate::resolve_repo_root()
                    .and_then(|root| evidence.record_golden_update(&root, path, *created));
                if let Err(error) = &reported {
                    let _ = writeln!(log, "    ❌ the recorded file was not reported: {error:#}");
                    evidence.record_independent_failure(
                        None,
                        format!("the recorded file was not reported: {error:#}"),
                    );
                }
                reported.is_ok()
            }
            Err(error) => {
                let reason = format!("{error:#}");
                let _ = writeln!(log, "    ❌ nothing recorded: {reason}");
                evidence.diagnostics.push(serde_json::json!({
                    "kind": "recording", "details": {"status": "kept", "reason": reason},
                }));
                if !case_failed {
                    evidence
                        .record_independent_failure(None, format!("nothing recorded: {reason}"));
                }
                false
            }
        }
    }

    /// Moves the reference to its cleanup deadline.
    pub(crate) fn begin_cleanup(&self) -> Result<()> {
        self.reference
            .as_ref()
            .map_or(Ok(()), |reference| lock(reference).begin_cleanup())
    }

    /// Ends the reference's part of the case and returns what failed.
    pub(crate) fn close(self) -> Vec<String> {
        self.reference
            .as_ref()
            .map(|reference| lock(reference).drop_databases())
            .unwrap_or_default()
    }

    pub(crate) fn omitted_defaults(&self) -> Vec<Omission> {
        self.reference
            .as_ref()
            .map(|reference| lock(reference).omitted_defaults().to_vec())
            .unwrap_or_default()
    }
}

/// Runs one case on the reference alone.
pub(crate) fn run_reference_case(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    abort: &AtomicBool,
    evidence: &mut CaseEvidence,
    native: Option<&crate::mysql::NativeCase>,
) -> CaseOutcome {
    let mut log = String::new();
    let started = Instant::now();
    let outcome = |status, elapsed, log| CaseOutcome {
        case_id: case.case_id.clone(),
        status,
        elapsed,
        log,
    };
    if abort.load(Ordering::Relaxed) {
        return outcome(CaseStatus::Skipped, Duration::ZERO, log);
    }
    let _ = writeln!(
        log,
        "\n[{}] {} (steps={}, engine=trino)",
        ctx.suite_name,
        case.case_id,
        case.steps.len()
    );
    // A file this run may not replace is found before anything is created.
    let opened = (|| {
        let recording = (ctx.mode == crate::Mode::Record)
            .then(|| Recording::open(&[(ctx, case)]))
            .transpose()?;
        anyhow::Ok((ReferenceCase::open(ctx, case)?, recording))
    })();
    let failed = match opened {
        Err(error) => {
            let reason = format!("failed to prepare the case on Trino: {error:#}");
            let _ = writeln!(log, "    ❌ {reason}");
            evidence.record_independent_failure(None, reason);
            true
        }
        Ok((reference, recording)) => run_reference_steps(
            CaseReplay::new(false, Some(reference)).recording(recording),
            &CaseInputs::new(ctx, case, None),
            evidence,
            &mut log,
            || native.is_some() && abort.load(Ordering::Relaxed),
            native.map(|case| move |engine, step: &SqlStep| case.execute(engine, step)),
        ),
    };
    if failed {
        match ctx.failure_artifacts.persist_case_diagnostic(
            &ctx.suite_name,
            &case.case_id,
            &case.source_file,
            None,
            &log,
        ) {
            Ok(path) => {
                evidence.artifacts.push(path.clone());
                let _ = writeln!(log, "    case diagnostics retained at {}", path.display());
            }
            Err(error) => {
                let _ = writeln!(log, "    failed to retain case diagnostics: {error:#}");
            }
        }
        if ctx.fail_fast {
            abort.store(true, Ordering::Relaxed);
        }
    }
    outcome(
        if failed {
            CaseStatus::Fail
        } else {
            CaseStatus::Pass
        },
        started.elapsed(),
        log,
    )
}

/// Follows the script without a target and returns whether the case failed.
fn run_reference_steps(
    mut replay: CaseReplay,
    inputs: &CaseInputs<'_>,
    evidence: &mut CaseEvidence,
    log: &mut String,
    cancelled: impl Fn() -> bool,
    mut native: Option<impl FnMut(Engine, &SqlStep) -> Result<()>>,
) -> bool {
    let mut failed = false;
    let mut cleaning = false;
    let mut blocked = Vec::new();
    for step in &inputs.case.steps {
        if !step.meta.cleanup && replay.stopped().is_none() && cancelled() {
            replay.stop(step, "batch cancelled");
            evidence.record_independent_failure(Some(step.query_number), "batch cancelled".into());
            failed = true;
        }
        if !step.meta.cleanup && replay.stopped().is_some() {
            blocked.push(step.query_number);
            continue;
        }
        evidence.begin_step(step.query_number, failed);
        let _ = writeln!(log, "  step {}", step.query_number);
        if step.meta.mysql_native.is_some() {
            let result = native
                .as_mut()
                .context("MySQL step requires a MySQL fixture")
                .and_then(|execute| execute(Engine::Trino, step));
            if let Err(error) = result {
                failed = true;
                let reason = format!("MySQL action for Trino: {error:#}");
                let _ = writeln!(log, "    ❌ {reason}");
                replay.stop(step, &reason);
                evidence.record_independent_failure(Some(step.query_number), reason);
            }
            continue;
        }
        if step.meta.cleanup {
            evidence.mark_cleanup_step();
            if !cleaning {
                cleaning = true;
                if let Err(error) = replay.begin_cleanup() {
                    failed = true;
                    let _ = writeln!(log, "    ❌ prepare cleanup on Trino: {error:#}");
                }
            }
        }
        if let Err(error) = replay.begin_step(step, step) {
            failed = true;
            let reason = format!("prepare the step for Trino: {error:#}");
            let _ = writeln!(log, "    ❌ {reason}");
            evidence.record_independent_failure(Some(step.query_number), reason.clone());
            replay.stop(step, &reason);
            continue;
        }
        replay.run_without_target();
        let step_failed = replay
            .finish_step(inputs, evidence, log)
            .is_none_or(|report| report.failed);
        failed |= step_failed;
        if step_failed
            && native.is_some()
            && !matches!(inputs.expectation, CaseExpectation::Recording)
        {
            replay.stop(step, "MySQL reference verification failed");
        }
    }
    failed |= !conclude(&replay, &blocked, evidence, log);
    evidence.finish_execution(failed);
    failed |= !replay.publish(failed, evidence, log);
    for error in replay.close() {
        failed = true;
        let _ = writeln!(log, "    ❌ {error}");
        evidence.record_case_cleanup_failure(None, error);
    }
    failed
}

/// Reports what the case as a whole shows beyond its single steps, and returns
/// whether every step had its turn. A mark explains a difference, but not the
/// checks that never ran because of it.
pub(crate) fn conclude(
    replay: &CaseReplay,
    blocked: &[usize],
    evidence: &mut CaseEvidence,
    log: &mut String,
) -> bool {
    let omitted = replay.omitted_defaults();
    if !omitted.is_empty() {
        let names = omitted
            .iter()
            .map(|omission| omission.property.as_str())
            .collect::<Vec<_>>();
        let _ = writeln!(
            log,
            "    session defaults not given to Trino: {}",
            names.join(", ")
        );
        evidence.diagnostics.push(serde_json::json!({
            "kind": "omitted_session_defaults", "omissions": omitted,
        }));
    }
    if let (Some(reason), false) = (replay.stopped(), blocked.is_empty()) {
        let _ = writeln!(
            log,
            "    ⏭️ not run after an earlier divergence ({reason}): steps {blocked:?}"
        );
        evidence.diagnostics.push(serde_json::json!({
            "kind": "blocked_steps", "steps": blocked, "reason": reason,
        }));
    }
    let _ = writeln!(log, "    steps: {}", replay.summary());
    blocked.is_empty()
}

fn lock<T: ?Sized>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
