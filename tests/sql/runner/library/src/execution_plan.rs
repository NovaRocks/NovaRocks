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

//! Which engines one invocation needs and which expectations it may write.
//!
//! Everything here is decided from the case source before any engine starts,
//! so listing, preflight and execution read the same answer.

use crate::parser::CaseSourceStep;
use crate::types::QueryMeta;
use anyhow::{Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Engine {
    #[value(name = "novarocks")]
    NovaRocks,
    Trino,
}

impl std::fmt::Display for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NovaRocks => "novarocks",
            Self::Trino => "trino",
        })
    }
}

/// The additional NovaRocks configuration a verification compares against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum VerifyProfile {
    GlobalRuntimeFilterOff,
}

/// Who owns one step's expectation, and which engines execute the step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StepPolicy {
    pub owner: Engine,
    /// The author's reason when the owner is NovaRocks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Executing the step on one engine only is a script fact, not a selection.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub only_on: Option<Engine>,
}

impl StepPolicy {
    /// Metadata has passed the parser's directive conflict check.
    pub(crate) fn from_meta(meta: &QueryMeta) -> Self {
        let reason = meta.non_trino.as_ref().or(meta.skip_trino.as_ref());
        Self {
            owner: if reason.is_some() {
                Engine::NovaRocks
            } else {
                Engine::Trino
            },
            reason: reason.cloned(),
            only_on: if meta.skip_trino.is_some() {
                Some(Engine::NovaRocks)
            } else if meta.only_trino == Some(true) {
                Some(Engine::Trino)
            } else {
                None
            },
        }
    }

    pub(crate) fn runs_on(&self, engine: Engine) -> bool {
        self.only_on.is_none_or(|only| only == engine)
    }
}

/// One original step as the plan sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StepPlan {
    pub step: usize,
    pub policy: StepPolicy,
    /// Original statement ordinals that may return a relation worth recording.
    /// The terminal response confirms which of them did.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub candidate_rows: Vec<usize>,
}

/// What one invocation does with one case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CasePlan {
    pub steps: Vec<StepPlan>,
    /// Engines with something to execute in this case.
    pub engines: BTreeSet<Engine>,
    /// Steps whose rows this invocation may write.
    pub writable: Vec<usize>,
}

impl CasePlan {
    pub(crate) fn new(steps: &[CaseSourceStep], mode: crate::Mode, engine: Option<Engine>) -> Self {
        let has_native = steps.iter().any(|step| step.meta.mysql_native.is_some());
        let steps = steps
            .iter()
            .filter(|step| step.meta.mysql_native.is_none() && !step.sql.is_empty())
            .map(|step| StepPlan {
                step: step.query_number,
                policy: StepPolicy::from_meta(&step.meta),
                candidate_rows: candidate_statements(&step.sql, &step.meta)
                    .into_iter()
                    .map(|(ordinal, _)| ordinal)
                    .collect(),
            })
            .collect::<Vec<_>>();
        let executing = |engines: &[Engine]| {
            engines
                .iter()
                .copied()
                .filter(|engine| steps.iter().any(|step| step.policy.runs_on(*engine)))
                .collect()
        };
        let (engines, writable) = match mode {
            // A standalone readback runs on the explicitly selected side.
            // For diff and record only engine SQL selects the participants.
            crate::Mode::Verify if has_native => (
                BTreeSet::from([engine.unwrap_or(Engine::NovaRocks)]),
                Vec::new(),
            ),
            crate::Mode::Verify => (
                executing(&[engine.unwrap_or(Engine::NovaRocks)]),
                Vec::new(),
            ),
            crate::Mode::Diff => (executing(&[Engine::NovaRocks, Engine::Trino]), Vec::new()),
            crate::Mode::Record => {
                let writable = steps.iter().filter(|step| {
                    !step.candidate_rows.is_empty()
                        && engine.is_none_or(|only| only == step.policy.owner)
                });
                (
                    writable.clone().map(|step| step.policy.owner).collect(),
                    writable.map(|step| step.step).collect(),
                )
            }
        };
        Self {
            steps,
            engines,
            writable,
        }
    }

    /// The native listing names engines, write authority and every step that
    /// departs from the ordinary Trino-owned, both-engine policy.
    pub(crate) fn declaration(&self) -> serde_json::Value {
        let exceptions = self
            .steps
            .iter()
            .filter(|step| step.policy.owner != Engine::Trino || step.policy.only_on.is_some())
            .map(|step| serde_json::json!({"step": step.step, "policy": step.policy}))
            .collect::<Vec<_>>();
        serde_json::json!({
            "engines": self.engines,
            "writable_steps": self.writable,
            "exceptions": exceptions,
        })
    }
}

/// The engine whose answer to this step is written into the result file.
pub(crate) fn row_owner(sql: &str, meta: &QueryMeta) -> Option<Engine> {
    (!candidate_statements(sql, meta).is_empty()).then(|| StepPolicy::from_meta(meta).owner)
}

/// Makes script text parse before its names are known. Any identifier has the
/// same effect on framing and on the kind of the statement.
pub(crate) fn bind_placeholders(sql: &str) -> std::borrow::Cow<'_, str> {
    static PLACEHOLDER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\$\{[A-Za-z0-9_]+\}").expect("placeholder regex")
    });
    PLACEHOLDER.replace_all(sql, "placeholder")
}

/// Statements of a step that may produce rows for the result file, with their
/// original ordinals.
///
/// A step may run a SELECT and then a SET, so its last statement cannot speak
/// for the others. A statement the parser rejects stays a candidate: only the
/// real response can say what it returns.
pub(crate) fn candidate_statements(sql: &str, meta: &QueryMeta) -> Vec<(usize, String)> {
    if crate::results::step_declares_no_recorded_result(meta)
        || meta.expect_update_count.is_some()
        || crate::shell::is_shell_step(sql)
    {
        return Vec::new();
    }
    let sql = bind_placeholders(sql);
    let Ok(statements) = crate::session::split_trino_sql_statements(&sql) else {
        return vec![(0, sql.into_owned())];
    };
    statements
        .into_iter()
        .enumerate()
        .filter(|(_, statement)| !crate::results::statement_returns_no_rows(statement))
        .collect()
}

/// Reject option combinations whose result could be mistaken for something it
/// is not, before reading any configuration or starting any engine.
pub(crate) fn validate_invocation(cli: &crate::Cli) -> Result<()> {
    use crate::Mode;
    let trino_only = cli.mode == Mode::Verify && cli.engine == Some(Engine::Trino);
    let uses_trino = match cli.mode {
        Mode::Diff => true,
        Mode::Verify => trino_only,
        Mode::Record => cli.engine != Some(Engine::NovaRocks),
    };
    if cli.mode == Mode::Diff {
        ensure!(
            cli.engine.is_none(),
            "--mode diff always runs both engines; --engine selects one side for verify or record"
        );
    }
    if cli.mode != Mode::Record {
        ensure!(
            !cli.update_expected,
            "--update-expected requires --mode record"
        );
    }
    ensure!(
        cli.sql.is_none() || cli.mode == Mode::Diff,
        "--sql has no recorded expectation and requires --mode diff"
    );
    ensure!(
        cli.reference_url.is_none() || uses_trino,
        "--reference-url requires an invocation that runs Trino"
    );
    if cli.verify_profile.is_some() {
        ensure!(
            cli.mode == Mode::Verify && !trino_only,
            "--verify-profile compares two NovaRocks configurations and requires a NovaRocks verify"
        );
    }
    if cli.mode == Mode::Diff || trino_only || cli.verify_profile.is_some() {
        for (used, option) in [
            (cli.no_verify, "--no-verify"),
            (cli.convert_legacy, "--convert-legacy"),
            (cli.notify_verified_step.is_some(), "--notify-verified-step"),
            (
                cli.prepare_fixture_catalogs.is_some(),
                "--prepare-fixture-catalogs",
            ),
            (
                cli.external_fixture_proof.is_some(),
                "--external-fixture-proof",
            ),
            (!cli.target_session_sql.is_empty(), "--target-session-sql"),
            (
                !cli.rewrite_explain_contains_as_not_contains.is_empty(),
                "--rewrite-explain-contains-as-not-contains",
            ),
        ] {
            ensure!(
                !used,
                "{option} belongs to an ordinary NovaRocks run and cannot be combined with this mode"
            );
        }
    }
    Ok(())
}

/// The engines one case occupies in this invocation. A single-engine request
/// names its engine even when the script leaves it nothing to execute.
pub(crate) fn case_engines(cli: &crate::Cli, plan: Option<&CasePlan>) -> BTreeSet<Engine> {
    match cli.mode {
        crate::Mode::Verify => BTreeSet::from([cli.engine.unwrap_or(Engine::NovaRocks)]),
        crate::Mode::Record | crate::Mode::Diff => {
            plan.map(|plan| plan.engines.clone()).unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests;
