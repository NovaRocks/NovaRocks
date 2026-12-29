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

//! Judges each engine against the script and against the other engine.
//!
//! A statement is judged as soon as it ends, because the answer decides
//! whether the next one may be submitted at all.

mod report;

pub(crate) use report::{
    Expectation, Side, StatementObservation, StepInputs, StepObservation, StepOutcome, StepReport,
};

use crate::execution_plan::Engine;
use crate::session::replay::Effect;
use crate::types::{
    SqlExecutionFailure, SqlStatementOutcome, SqlStep, TrinoErrorExpectation,
    UpdateCountExpectation,
};
use novarocks_test_trino_client::{StatementFailure, StatementResult, TrinoError};
use serde::Serialize;

/// How one submitted statement ended.
pub(crate) enum Ending<'a> {
    Completed(&'a StatementResult),
    Refused(&'a TrinoError),
    /// No terminal answer: a timeout, a transport fault or a local failure.
    /// It is never evidence about SQL behavior.
    Unanswered(String),
}

impl<'a> Ending<'a> {
    pub(crate) fn of(facts: &'a SqlStatementOutcome) -> Self {
        match (facts.failures.as_slice(), &facts.result) {
            ([], Some(result)) => Self::Completed(result),
            ([SqlExecutionFailure::Client(StatementFailure::Trino(error))], _) => {
                Self::Refused(error)
            }
            ([], None) => Self::Unanswered("the statement has no terminal response".into()),
            _ => Self::Unanswered(facts.failure_text()),
        }
    }
}

/// Whether one engine did what the script declares at this statement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case", tag = "verdict", content = "reason")]
pub(crate) enum Verdict {
    AsWritten,
    Contradicts(String),
    Unanswered(String),
}

/// Follows one engine through the statements of one step.
pub(crate) struct ScriptCheck {
    step: SqlStep,
    engine: Engine,
    statements: usize,
    refused: bool,
}

impl ScriptCheck {
    pub(crate) fn new(step: &SqlStep, engine: Engine, statements: usize) -> Self {
        Self {
            step: step.clone(),
            engine,
            statements,
            refused: false,
        }
    }

    pub(crate) fn check(&mut self, facts: &SqlStatementOutcome) -> Verdict {
        let last = facts.ordinal + 1 == self.statements;
        let meta = &self.step.meta;
        match Ending::of(facts) {
            Ending::Unanswered(reason) => Verdict::Unanswered(reason),
            Ending::Refused(error) => {
                let verdict = match &meta.expect_trino_error {
                    Some(expected) if last => self.expected_refusal(expected, error),
                    None if meta.has_error_expectation() => self.expected_text(facts),
                    _ => Err(format!(
                        "expected success, got {},{}: {}",
                        error.error_name, error.error_type, error.message
                    )),
                };
                self.refused |= verdict.is_ok();
                verdict.map_or_else(Verdict::Contradicts, |()| Verdict::AsWritten)
            }
            Ending::Completed(_) if last && !self.refused && meta.has_error_expectation() => {
                Verdict::Contradicts(format!(
                    "expected {}, but the statement succeeded",
                    crate::expected_error_expectation_label(meta)
                ))
            }
            Ending::Completed(result) => self
                .declared_count(result)
                .map_or_else(Verdict::Contradicts, |()| Verdict::AsWritten),
        }
    }

    /// Whether the script says that this statement is refused.
    pub(crate) fn declares_refusal(&self, ordinal: usize) -> bool {
        ordinal + 1 == self.statements && self.step.meta.has_error_expectation()
    }

    fn expected_refusal(
        &self,
        expected: &TrinoErrorExpectation,
        error: &TrinoError,
    ) -> Result<(), String> {
        if error.error_name != expected.name || error.error_type != expected.error_type {
            return Err(format!(
                "expected {},{}, got {},{}: {}",
                expected.name,
                expected.error_type,
                error.error_name,
                error.error_type,
                error.message
            ));
        }
        // The message is NovaRocks text, so it says nothing about Trino.
        match &self.step.meta.expect_error {
            Some(prefix)
                if self.engine == Engine::NovaRocks && !error.message.starts_with(prefix) =>
            {
                Err(format!(
                    "expected an error message starting with {prefix:?}, got {:?}",
                    error.message
                ))
            }
            _ => Ok(()),
        }
    }

    /// The script only knows NovaRocks text or internal codes. The reference
    /// can agree that the statement is refused and nothing more.
    fn expected_text(&self, facts: &SqlStatementOutcome) -> Result<(), String> {
        match self.engine {
            Engine::Trino => Ok(()),
            Engine::NovaRocks => {
                crate::evaluate_expected_error_branch(&self.step.meta, false, &facts.failure_text())
                    .unwrap_or(Ok(()))
            }
        }
    }

    fn declared_count(&self, result: &StatementResult) -> Result<(), String> {
        let Some(expected) = self.step.meta.expect_update_count else {
            return Ok(());
        };
        let expected = match expected {
            UpdateCountExpectation::Counted(count) => Some(count),
            UpdateCountExpectation::NoCount => None,
        };
        let display = |count: Option<u64>| count.map_or("NULL".into(), |count| count.to_string());
        if self.statements != 1 {
            Err("@expect_update_count requires exactly one Trino SQL statement".into())
        } else if result.update_type.as_deref().is_none_or(str::is_empty) {
            Err("@expect_update_count requires a command result with updateType".into())
        } else if result.update_count != expected {
            Err(format!(
                "expected update count {}, observed {}",
                display(expected),
                display(result.update_count)
            ))
        } else {
            Ok(())
        }
    }
}

/// What may be submitted after a statement ended on every engine that ran it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case", tag = "next", content = "reason")]
pub(crate) enum Next {
    Continue,
    /// The declared refusal happened; the script ends its step there.
    EndStep,
    /// Later state no longer follows from the script. Only cleanup may run.
    Stop(String),
}

/// One engine's part in a statement both the script and the peer are judged by.
pub(crate) struct Judged<'a> {
    pub engine: Engine,
    pub facts: &'a SqlStatementOutcome,
    pub verdict: &'a Verdict,
    /// The script says that the statement is refused.
    pub refusal_declared: bool,
}

impl Judged<'_> {
    /// A declared refusal leaves the state the script expects, whatever the
    /// error is called.
    fn refused_as_declared(&self) -> bool {
        self.refusal_declared && matches!(Ending::of(self.facts), Ending::Refused(_))
    }
}

/// One engine completed the statement and the other refused it.
pub(crate) fn engines_split(judged: &[Judged<'_>]) -> bool {
    let completed = judged
        .iter()
        .filter(|side| matches!(Ending::of(side.facts), Ending::Completed(_)))
        .count();
    let refused = judged
        .iter()
        .filter(|side| matches!(Ending::of(side.facts), Ending::Refused(_)))
        .count();
    completed > 0 && refused > 0
}

/// A `@non_trino` mark never enters this decision: it explains a difference
/// but cannot make the state behind it trustworthy.
pub(crate) fn next_after(effect: Effect, judged: &[Judged<'_>]) -> Next {
    for side in judged {
        if let Verdict::Unanswered(reason) = side.verdict {
            return Next::Stop(format!("{} did not answer: {reason}", side.engine));
        }
    }
    if effect == Effect::ChangesState {
        for side in judged {
            if let Verdict::Contradicts(reason) = side.verdict
                && !side.refused_as_declared()
            {
                return Next::Stop(format!(
                    "{} contradicts the script on a statement that changes state: {reason}",
                    side.engine
                ));
            }
        }
        if engines_split(judged) {
            return Next::Stop(
                "only one engine completed a statement that changes state".to_owned(),
            );
        }
    }
    if judged.iter().any(|side| {
        *side.verdict == Verdict::AsWritten && matches!(Ending::of(side.facts), Ending::Refused(_))
    }) {
        return Next::EndStep;
    }
    Next::Continue
}

#[cfg(test)]
mod tests;
