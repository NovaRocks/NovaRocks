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

//! Three independent comparisons for every original statement of one step.
//!
//! Each engine is compared with the recorded expectation, and the engines with
//! each other, from the responses already received. No comparison is derived
//! from the other two: approximate values are not transitively equal.

use super::{Ending, Next, Verdict};
use crate::execution_plan::{Engine, StepPolicy};
use crate::golden::Block;
use crate::golden::comparison::Rules;
use crate::golden::execution::{BlocksDifference, blocks_from_results, compare_result_blocks};
use crate::session::replay::{Effect, Omission};
use crate::types::{ResultSet, SqlCase, SqlStatementOutcome, SqlStep};
use anyhow::{Context, Result, ensure};
use serde::Serialize;

/// One engine's part in one original statement.
#[derive(Debug, Clone)]
pub(crate) enum Side {
    Ran(Box<SqlStatementOutcome>, Verdict),
    /// Only settings this engine does not define were left of the statement.
    Omitted,
    NotRun(String),
}

impl Side {
    pub(crate) fn ran(&self) -> Option<(&SqlStatementOutcome, &Verdict)> {
        match self {
            Self::Ran(facts, verdict) => Some((facts, verdict)),
            Self::Omitted | Self::NotRun(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct StatementObservation {
    pub ordinal: usize,
    pub original: String,
    pub effect: Effect,
    /// The text sent to the reference when it differs from the original.
    pub reference_sql: Option<String>,
    pub omissions: Vec<Omission>,
    pub target: Side,
    pub reference: Side,
}

#[derive(Debug, Clone)]
pub(crate) struct StepObservation {
    pub statements: Vec<StatementObservation>,
    /// Why the reference took no part in the whole step.
    pub reference_absence: Option<String>,
    pub next: Next,
}

/// Where the recorded expectation of a step comes from.
pub(crate) enum Expectation<'a> {
    /// An ad hoc statement comes without a script or a result file.
    None,
    /// A recording replaces the rows and is only held to its script.
    ScriptOnly,
    /// The result file is missing or unreadable.
    Unavailable(&'a str),
    /// The readable result file, with or without a section for this step.
    Recorded(Option<&'a ResultSet>),
}

pub(crate) struct StepInputs<'a> {
    pub step: &'a SqlStep,
    pub policy: &'a StepPolicy,
    pub case: &'a SqlCase,
    /// Both engines take part in this run, so a missing pair is a gap.
    pub compares_engines: bool,
    pub expectation: Expectation<'a>,
    pub order_sensitive_default: bool,
    pub float_epsilon_default: Option<f64>,
    /// Physical name prefixes of the reference and of the target. They differ
    /// only because both engines keep their own objects.
    pub reference_names: Option<(&'a str, &'a str)>,
}

/// What one engine answered, in the form the comparisons use.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case", tag = "kind")]
pub(crate) enum Answer {
    Rows {
        types: Vec<String>,
        names: Vec<String>,
        rows: Vec<Vec<String>>,
    },
    Command {
        update_type: Option<String>,
        update_count: Option<u64>,
    },
    Refused {
        error_name: String,
        error_type: String,
        message: String,
    },
    Unanswered {
        reason: String,
    },
    Omitted,
    NotRun {
        reason: String,
    },
}

impl Answer {
    fn of(side: &Side, step: &SqlStep, names: Option<(&str, &str)>) -> Result<Self> {
        Ok(match side {
            Side::Omitted => Self::Omitted,
            Side::NotRun(reason) => Self::NotRun {
                reason: reason.clone(),
            },
            Side::Ran(facts, _) => match Ending::of(facts) {
                Ending::Unanswered(reason) => Self::Unanswered { reason },
                Ending::Refused(error) => Self::Refused {
                    error_name: error.error_name.clone(),
                    error_type: error.error_type.clone(),
                    message: error.message.clone(),
                },
                Ending::Completed(result) if result.is_result_set() => {
                    let mut blocks = blocks_from_results(std::slice::from_ref(result))?;
                    let Some(Block::Typed {
                        types,
                        names: header,
                        rows,
                    }) = blocks.pop()
                    else {
                        anyhow::bail!("a relation did not render as one typed block");
                    };
                    let local = |text: String| match names {
                        Some((from, to)) if from != to => text.replace(from, to),
                        _ => text,
                    };
                    Self::Rows {
                        types,
                        names: header.into_iter().map(local).collect(),
                        rows: crate::results::normalize_explain_output_rows(step, &rows)
                            .into_iter()
                            .map(|row| row.into_iter().map(local).collect())
                            .collect(),
                    }
                }
                Ending::Completed(result) => Self::Command {
                    update_type: result.update_type.clone(),
                    update_count: result.update_count,
                },
            },
        })
    }

    fn block(&self) -> Option<Block> {
        match self {
            Self::Rows { types, names, rows } => Some(Block::Typed {
                types: types.clone(),
                names: names.clone(),
                rows: rows.clone(),
            }),
            _ => None,
        }
    }

    /// Why no comparison can use this answer.
    fn absence(&self) -> Option<String> {
        match self {
            Self::Unanswered { reason } => Some(format!("no answer: {reason}")),
            Self::Omitted => Some("only NovaRocks settings, not sent to Trino".into()),
            Self::NotRun { reason } => Some(reason.clone()),
            Self::Rows { .. } | Self::Command { .. } | Self::Refused { .. } => None,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Rows { rows, .. } => format!("{} row(s)", rows.len()),
            Self::Command {
                update_type,
                update_count,
            } => format!(
                "{} with {}",
                update_type.as_deref().unwrap_or("a completion"),
                update_count.map_or("no count".into(), |count| format!("count {count}"))
            ),
            Self::Refused {
                error_name,
                error_type,
                ..
            } => format!("{error_name},{error_type}"),
            Self::Unanswered { .. } | Self::Omitted | Self::NotRun { .. } => {
                self.absence().unwrap_or_default()
            }
        }
    }
}

/// The result of one of the three comparisons.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case", tag = "relation")]
pub(crate) enum Relation {
    Equal,
    Different {
        reason: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        difference: Option<BlocksDifference>,
    },
    /// The script asks for no comparison of these rows.
    NoAssertion,
    /// A comparison that should exist cannot be made.
    Missing {
        reason: String,
    },
    NotComparable {
        reason: String,
    },
}

impl Relation {
    fn different(reason: impl Into<String>) -> Self {
        Self::Different {
            reason: reason.into(),
            difference: None,
        }
    }

    fn blocks(expected: Block, actual: Block, rules: Rules) -> Self {
        match compare_result_blocks(&[expected], &[actual], &[rules]) {
            Ok(()) => Self::Equal,
            Err(difference) => Self::Different {
                reason: difference.to_string(),
                difference: Some(difference),
            },
        }
    }

    pub(crate) fn difference(&self) -> Option<&str> {
        match self {
            Self::Different { reason, .. } => Some(reason),
            _ => None,
        }
    }

    fn is_different(&self) -> bool {
        self.difference().is_some()
    }
}

/// What the combination of the comparisons suggests looking at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Finding {
    AllAgree,
    /// The target repeats the file and the reference does not.
    ReferenceDiffersFromBoth,
    /// Both engines agree and the file does not.
    ExpectationDiffersFromBoth,
    /// The reference repeats the file and the target does not.
    TargetDiffersFromBoth,
    NoTwoAgree,
    /// Another combination approximate equality allows.
    Mixed,
    EnginesAgree,
    EnginesDiffer,
    MatchesExpectation,
    DiffersFromExpectation,
    NoAssertion,
    NotComparable,
}

impl Finding {
    fn of(target: &Relation, reference: &Relation, engines: &Relation) -> Self {
        let known = |relation: &Relation| match relation {
            Relation::Equal => Some(true),
            Relation::Different { .. } => Some(false),
            _ => None,
        };
        match (known(target), known(reference), known(engines)) {
            (Some(true), Some(true), Some(true)) => Self::AllAgree,
            (Some(true), Some(false), Some(false)) => Self::ReferenceDiffersFromBoth,
            (Some(false), Some(false), Some(true)) => Self::ExpectationDiffersFromBoth,
            (Some(false), Some(true), Some(false)) => Self::TargetDiffersFromBoth,
            (Some(false), Some(false), Some(false)) => Self::NoTwoAgree,
            (Some(_), Some(_), Some(_)) => Self::Mixed,
            (_, _, Some(true)) => Self::EnginesAgree,
            (_, _, Some(false)) => Self::EnginesDiffer,
            (Some(true), _, None) | (None, Some(true), None) => Self::MatchesExpectation,
            (Some(false), _, None) | (None, Some(false), None) => Self::DiffersFromExpectation,
            (None, None, None)
                if [target, reference, engines].contains(&&Relation::NoAssertion) =>
            {
                Self::NoAssertion
            }
            (None, None, None) => Self::NotComparable,
        }
    }

    fn hint(self) -> Option<&'static str> {
        Some(match self {
            Self::ReferenceDiffersFromBoth => {
                "NovaRocks repeats the recorded answer and Trino does not; check whether the recorded answer fixed a product deviation"
            }
            Self::ExpectationDiffersFromBoth => {
                "both engines agree and the recorded answer does not; check the input and the expectation"
            }
            Self::TargetDiffersFromBoth => {
                "Trino repeats the recorded answer and NovaRocks does not; look for a regression"
            }
            Self::NoTwoAgree | Self::Mixed => {
                "the three answers do not agree pairwise; review the input, the session and the comparison"
            }
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct SideReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub script: Option<Verdict>,
    pub answer: Answer,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct StatementReport {
    pub statement: usize,
    pub effect: Effect,
    pub sql: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_sql: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub omissions: Vec<Omission>,
    pub rules: Rules,
    pub target: SideReport,
    pub reference: SideReport,
    pub target_to_expectation: Relation,
    pub reference_to_expectation: Relation,
    pub target_to_reference: Relation,
    pub finding: Finding,
}

/// One step counts once, by the most serious of its statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum StepOutcome {
    Agrees,
    NoAssertion,
    NotComparable,
    /// A marked step for which Trino gives the same answer after all.
    MarkAgrees,
    MarkedDifference,
    ExpectationMissing,
    Different,
    /// An engine did not answer, or its answer could not be read.
    Fault,
}

impl StepOutcome {
    pub(crate) fn failed(self) -> bool {
        self >= Self::ExpectationMissing
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Agrees => "agrees",
            Self::NoAssertion => "no-result-assertion",
            Self::NotComparable => "not-comparable",
            Self::MarkAgrees => "marked-but-agrees",
            Self::MarkedDifference => "marked-difference",
            Self::ExpectationMissing => "expectation-missing",
            Self::Different => "different",
            Self::Fault => "fault",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct StepReport {
    pub step: usize,
    pub policy: StepPolicy,
    pub outcome: StepOutcome,
    /// Whether the step fails what this run set out to do. A recording goes on
    /// past a difference that leaves its own source and later state intact.
    pub failed: bool,
    /// Why the recorded blocks could not be assigned to statements.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expectation_gap: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_names: Option<(String, String)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_absence: Option<String>,
    pub statements: Vec<StatementReport>,
    pub next: Next,
}

impl StepReport {
    pub(crate) fn new(inputs: &StepInputs<'_>, observation: &StepObservation) -> Self {
        let step = inputs.step;
        let answers = observation
            .statements
            .iter()
            .map(|statement| {
                let read = |side: &Side, names| {
                    Answer::of(side, step, names).unwrap_or_else(|error| Answer::Unanswered {
                        reason: format!("unreadable result: {error:#}"),
                    })
                };
                (
                    read(&statement.target, None),
                    read(&statement.reference, inputs.reference_names),
                )
            })
            .collect::<Vec<_>>();
        let (expected, expectation_gap) = match expected_blocks(inputs, observation, &answers) {
            Ok(expected) => (expected, None),
            Err(error) => (
                vec![None; observation.statements.len()],
                Some(format!("{error:#}")),
            ),
        };
        let statements = observation
            .statements
            .iter()
            .zip(answers)
            .zip(expected)
            .map(|((statement, (target, reference)), expected)| {
                let rules = Rules::resolve(
                    step.meta.order_sensitive,
                    inputs.order_sensitive_default,
                    &statement.original,
                    step.meta.float_epsilon.or(inputs.float_epsilon_default),
                );
                let gap = expectation_gap.as_deref();
                let to_expectation = |side: &Side, answer: &Answer| {
                    against_expectation(inputs, side, answer, expected.as_ref(), gap, rules)
                };
                let target_to_expectation = to_expectation(&statement.target, &target);
                let reference_to_expectation = to_expectation(&statement.reference, &reference);
                let target_to_reference = between_engines(step, &target, &reference, rules);
                StatementReport {
                    statement: statement.ordinal + 1,
                    effect: statement.effect,
                    sql: statement.original.clone(),
                    reference_sql: statement.reference_sql.clone(),
                    omissions: statement.omissions.clone(),
                    rules,
                    finding: Finding::of(
                        &target_to_expectation,
                        &reference_to_expectation,
                        &target_to_reference,
                    ),
                    target: side_report(&statement.target, target),
                    reference: side_report(&statement.reference, reference),
                    target_to_expectation,
                    reference_to_expectation,
                    target_to_reference,
                }
            })
            .collect::<Vec<_>>();
        let outcome = statements
            .iter()
            .map(|statement| statement_outcome(inputs, statement))
            .chain(
                expectation_gap
                    .is_some()
                    .then_some(StepOutcome::ExpectationMissing),
            )
            .max()
            .unwrap_or(StepOutcome::NotComparable);
        let failed = match inputs.expectation {
            Expectation::ScriptOnly => {
                outcome == StepOutcome::Fault
                    || matches!(observation.next, Next::Stop(_))
                    || observation.statements.iter().any(|statement| {
                        let source = match inputs.policy.owner {
                            Engine::NovaRocks => &statement.target,
                            Engine::Trino => &statement.reference,
                        };
                        matches!(source.ran(), Some((_, Verdict::Contradicts(_))))
                    })
            }
            _ => outcome.failed(),
        };
        Self {
            step: step.query_number,
            policy: inputs.policy.clone(),
            outcome,
            failed,
            expectation_gap,
            reference_names: inputs
                .reference_names
                .map(|(from, to)| (from.to_owned(), to.to_owned())),
            reference_absence: observation.reference_absence.clone(),
            statements,
            next: observation.next.clone(),
        }
    }

    /// One readable line per fact worth a look, without repeating full values.
    pub(crate) fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(reason) = &self.reference_absence {
            lines.push(format!("Trino did not run this step: {reason}"));
        }
        for statement in &self.statements {
            let at = format!("statement {}", statement.statement);
            for (label, relation) in [
                ("NovaRocks to expectation", &statement.target_to_expectation),
                ("Trino to expectation", &statement.reference_to_expectation),
                (
                    "NovaRocks to Trino (expected is Trino)",
                    &statement.target_to_reference,
                ),
            ] {
                match relation {
                    Relation::Different { reason, .. } => {
                        let reason = reason.replace('\n', "\n        ");
                        lines.push(format!("{at}: {label}: DIFFERENT: {reason}"));
                    }
                    Relation::Missing { reason } => {
                        lines.push(format!("{at}: {label}: MISSING: {reason}"));
                    }
                    // The step line and a run on one engine already say so.
                    Relation::NotComparable { .. }
                        if self.reference_absence.is_some()
                            || matches!(statement.target.answer, Answer::NotRun { .. })
                            || matches!(statement.reference.answer, Answer::NotRun { .. }) => {}
                    Relation::NotComparable { reason } => {
                        lines.push(format!("{at}: {label}: not comparable: {reason}"));
                    }
                    Relation::Equal | Relation::NoAssertion => {}
                }
            }
            if let Some(hint) = statement.finding.hint() {
                lines.push(format!("{at}: {hint}"));
            }
            // An unexpected refusal is already one of the differences above.
            if matches!(statement.reference.answer, Answer::Refused { .. })
                && !statement.reference_to_expectation.is_different()
            {
                lines.push(format!(
                    "{at}: Trino refused it with {}",
                    statement.reference.answer.describe()
                ));
            }
        }
        if let Some(gap) = &self.expectation_gap {
            lines.push(format!("recorded expectation unusable: {gap}"));
        }
        if let (Some(reason), StepOutcome::MarkAgrees) = (&self.policy.reason, self.outcome) {
            lines.push(format!(
                "Trino gives the answer this mark says it does not; review the mark: {reason}"
            ));
        }
        if let Next::Stop(reason) = &self.next {
            lines.push(format!("stopped: {reason}"));
        }
        lines
    }
}

fn side_report(side: &Side, answer: Answer) -> SideReport {
    let ran = side.ran();
    SideReport {
        query_id: ran.and_then(|(facts, _)| facts.query_id.clone()),
        script: ran.map(|(_, verdict)| verdict.clone()),
        answer,
    }
}

/// Text assertions select or describe rows the author chose not to record.
/// They stay a check of the target alone.
fn asserts_no_rows(step: &SqlStep) -> bool {
    crate::results::step_declares_no_recorded_result(&step.meta)
}

fn against_expectation(
    inputs: &StepInputs<'_>,
    side: &Side,
    answer: &Answer,
    expected: Option<&Block>,
    gap: Option<&str>,
    rules: Rules,
) -> Relation {
    if let Some(reason) = answer.absence() {
        return Relation::NotComparable { reason };
    }
    if matches!(inputs.expectation, Expectation::None) {
        return Relation::NoAssertion;
    }
    if let Some((_, Verdict::Contradicts(reason))) = side.ran() {
        return Relation::different(reason.clone());
    }
    let Some(actual) = answer.block() else {
        return Relation::Equal;
    };
    match (expected, gap, &inputs.expectation) {
        (Some(expected), _, _) => Relation::blocks(expected.clone(), actual, rules),
        (None, Some(reason), _) => Relation::Missing {
            reason: reason.to_owned(),
        },
        (None, None, Expectation::None | Expectation::ScriptOnly) => Relation::NoAssertion,
        (None, None, _) if !crate::results::step_requires_recorded_result(inputs.step) => {
            Relation::NoAssertion
        }
        (None, None, Expectation::Unavailable(reason)) => Relation::Missing {
            reason: (*reason).to_owned(),
        },
        (None, None, Expectation::Recorded(_)) => Relation::Missing {
            reason: "the result file has no block for this statement".into(),
        },
    }
}

fn between_engines(step: &SqlStep, target: &Answer, reference: &Answer, rules: Rules) -> Relation {
    for (engine, answer) in [(Engine::NovaRocks, target), (Engine::Trino, reference)] {
        if let Some(reason) = answer.absence() {
            return Relation::NotComparable {
                reason: format!("{engine}: {reason}"),
            };
        }
    }
    match (target, reference) {
        (Answer::Rows { .. }, Answer::Rows { .. }) if asserts_no_rows(step) => {
            Relation::NoAssertion
        }
        (Answer::Rows { .. }, Answer::Rows { .. }) => match (reference.block(), target.block()) {
            (Some(reference), Some(target)) => Relation::blocks(reference, target, rules),
            _ => unreachable!("rows always render as one block"),
        },
        (
            Answer::Command {
                update_type: target_type,
                update_count: target_count,
            },
            Answer::Command {
                update_type,
                update_count,
            },
        ) if target_type == update_type && target_count == update_count => Relation::Equal,
        (
            Answer::Refused {
                error_name: target_name,
                error_type: target_type,
                ..
            },
            Answer::Refused {
                error_name,
                error_type,
                ..
            },
        ) if (target_name == error_name && target_type == error_type)
            // The script names no Trino error, so refusing is the shared fact.
            || (step.meta.has_error_expectation() && step.meta.expect_trino_error.is_none()) =>
        {
            Relation::Equal
        }
        _ => Relation::different(format!(
            "NovaRocks returned {}, Trino returned {}",
            target.describe(),
            reference.describe()
        )),
    }
}

fn statement_outcome(inputs: &StepInputs<'_>, report: &StatementReport) -> StepOutcome {
    let policy = inputs.policy;
    let sides = [&report.target, &report.reference];
    if sides
        .iter()
        .any(|side| matches!(side.answer, Answer::Unanswered { .. }))
    {
        return StepOutcome::Fault;
    }
    let marked = policy.reason.is_some();
    let (target, reference, engines) = (
        &report.target_to_expectation,
        &report.reference_to_expectation,
        &report.target_to_reference,
    );
    if target.is_different() || (!marked && (reference.is_different() || engines.is_different())) {
        return StepOutcome::Different;
    }
    if [target, reference, engines]
        .iter()
        .any(|relation| matches!(relation, Relation::Missing { .. }))
    {
        return StepOutcome::ExpectationMissing;
    }
    if reference.is_different() || engines.is_different() {
        return StepOutcome::MarkedDifference;
    }
    let omitted = sides
        .iter()
        .any(|side| matches!(side.answer, Answer::Omitted));
    if inputs.compares_engines && !omitted && matches!(engines, Relation::NotComparable { .. }) {
        return StepOutcome::NotComparable;
    }
    let trino_repeats_it =
        *engines == Relation::Equal || (!inputs.compares_engines && *reference == Relation::Equal);
    match report.finding {
        Finding::NoAssertion => StepOutcome::NoAssertion,
        Finding::NotComparable => StepOutcome::NotComparable,
        _ if marked && trino_repeats_it => StepOutcome::MarkAgrees,
        _ => StepOutcome::Agrees,
    }
}

/// Assigns the recorded blocks to the statements that returned a relation.
///
/// Blocks carry no statement number, so the engine that recorded them decides.
/// When it returned another number of relations, the statements for which any
/// engine returned one are tried before giving up.
fn expected_blocks(
    inputs: &StepInputs<'_>,
    observation: &StepObservation,
    answers: &[(Answer, Answer)],
) -> Result<Vec<Option<Block>>> {
    let mut assigned = vec![None; answers.len()];
    let Expectation::Recorded(Some(recorded)) = &inputs.expectation else {
        return Ok(assigned);
    };
    if asserts_no_rows(inputs.step) {
        return Ok(assigned);
    }
    let blocks = &recorded
        .golden
        .as_ref()
        .context("the recorded section has no blocks")?
        .expanded
        .blocks;
    // The author recorded that no statement of the step returns a relation.
    if blocks.is_empty() {
        return Ok(assigned);
    }
    ensure!(
        blocks
            .iter()
            .all(|block| matches!(block, Block::Typed { .. })),
        "the recorded section is not a typed relation"
    );
    let is_rows = |answer: &Answer| matches!(answer, Answer::Rows { .. });
    let owner = |(target, reference): &(Answer, Answer)| match inputs.policy.owner {
        Engine::NovaRocks => is_rows(target),
        Engine::Trino => is_rows(reference),
    };
    let any = |(target, reference): &(Answer, Answer)| is_rows(target) || is_rows(reference);
    let select = |returned: &dyn Fn(&(Answer, Answer)) -> bool| {
        (0..answers.len())
            .filter(|ordinal| returned(&answers[*ordinal]))
            .collect::<Vec<_>>()
    };
    let mut positions = select(&owner);
    if positions.len() != blocks.len() {
        positions = select(&any);
    }
    if positions.is_empty() {
        // A refusal or an early stop already explains the absent rows.
        let explained = observation.next != Next::Continue
            || answers.iter().any(|(target, reference)| {
                [target, reference].iter().any(|answer| {
                    matches!(answer, Answer::Refused { .. } | Answer::Unanswered { .. })
                })
            });
        ensure!(
            explained,
            "{} recorded block(s), but no statement returned rows",
            blocks.len()
        );
        return Ok(assigned);
    }
    ensure!(
        positions.len() == blocks.len(),
        "{} recorded block(s) cannot be assigned to {} statement(s) that returned rows",
        blocks.len(),
        positions.len()
    );
    let statements = positions
        .iter()
        .map(|ordinal| observation.statements[*ordinal].original.clone())
        .collect::<Vec<_>>();
    let mut rendered = (*recorded).clone();
    crate::fixture_context::render_expected_for_execution(
        &inputs.step.sql,
        &mut rendered,
        &inputs.case.expected_variables,
        &inputs.case.namespace_rewrites,
        &statements,
    )
    .context("binding recorded metadata")?;
    let blocks = rendered
        .golden
        .context("the rendered section has no blocks")?
        .expanded
        .blocks;
    for (ordinal, mut block) in positions.into_iter().zip(blocks) {
        if inputs.step.meta.normalize_explain_timing
            && let Block::Typed { rows, .. } = &mut block
        {
            *rows = crate::results::normalize_explain_timing_rows(rows);
        }
        assigned[ordinal] = Some(block);
    }
    Ok(assigned)
}
