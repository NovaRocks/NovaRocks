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

//! Verifies one set of cases under two NovaRocks configurations.
//!
//! Each side is a complete ordinary verification with its own cluster,
//! sessions, name prefix and results file. Both check the same golden files.
//! The comparison reads the two results files and never merges their runs.
//!
//! Equal rows do not show that the setting did anything. One declared case
//! therefore also reports how many runtime filter channels its query created.

use crate::Cli;
use crate::execution_plan::VerifyProfile;
use crate::fixture_context::SelectedSources;
use crate::parser::CaseSourceStep;
use crate::results_record::{CaseEvidence, ResultsWriter, hash_file, now};
use crate::suite_manifest::SuiteManifest;
use crate::types::{
    QueryLifecycleStructuredAssertion, QueryMeta, RuntimeFilterAvailabilityExpectation, SqlCase,
    SqlExecutionOutcome, SqlStep, SuiteConfig,
};
use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use novarocks_cluster_harness::{
    LaunchProfile, QueryLifecycleStructuredSnapshot, RuntimeFilterTerminalRollup,
    RuntimeFilterTerminalTotalsTelemetry,
};
use novarocks_sql_parser::ast::{ObjectName, TrinoStatement};
use regex::Regex;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const DISABLED_RULES_PROPERTY: &str = "novarocks_disable_optimizer_rules";
const RUNTIME_FILTER_RULE: &str = "RuntimeFilterPushDown";
const SETTING: &str = "session_setting";
const CHANNELS: &str = "runtime_filter_channels";

impl VerifyProfile {
    fn property(self) -> &'static str {
        match self {
            Self::GlobalRuntimeFilterOff => "enable_dynamic_filtering",
        }
    }

    fn value(self) -> &'static str {
        match self {
            Self::GlobalRuntimeFilterOff => "false",
        }
    }

    fn read_setting_sql(self) -> String {
        format!("SHOW SESSION LIKE '{}'", self.property())
    }
}

impl std::fmt::Display for VerifyProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::GlobalRuntimeFilterOff => "global-runtime-filter-off",
        })
    }
}

/// One of the two runs of a comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// The settings an ordinary verification uses.
    Baseline(VerifyProfile),
    Variant(VerifyProfile),
}

impl std::fmt::Display for Side {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Baseline(_) => f.write_str("baseline"),
            Self::Variant(profile) => profile.fmt(f),
        }
    }
}

impl Side {
    fn profile(self) -> VerifyProfile {
        match self {
            Self::Baseline(profile) | Self::Variant(profile) => profile,
        }
    }

    /// Identifies this run as half of a comparison in its own results file.
    pub(crate) fn record(self) -> Value {
        json!({"profile": self.profile(), "side": self.to_string()})
    }

    /// Runs in every case session before the first step. Both sides read the
    /// setting back, so the record shows what the server used.
    fn session_sql(self) -> Vec<String> {
        let profile = self.profile();
        let set = match self {
            Self::Baseline(_) => None,
            Self::Variant(_) => Some(format!(
                "SET SESSION {} = {}",
                profile.property(),
                profile.value()
            )),
        };
        set.into_iter()
            .chain([profile.read_setting_sql()])
            .collect()
    }

    fn invocation(self, cli: &Cli, members: &BTreeSet<String>, results: Option<&Path>) -> Cli {
        let mut cli = cli.clone();
        cli.verify_profile = None;
        cli.profile_side = Some(self);
        cli.suite = None;
        cli.include_explicit = false;
        cli.selection_group = None;
        cli.feature.clear();
        cli.member = members
            .iter()
            .map(|member| format!("sql-case:{member}"))
            .collect();
        cli.only = None;
        cli.skip = None;
        cli.limit = None;
        cli.target_session_sql = self.session_sql();
        cli.results_file = results.map(|path| path.to_string_lossy().into_owned());
        cli.write_actual_dir = cli.write_actual_dir.map(|directory| {
            Path::new(&directory)
                .join(self.to_string())
                .to_string_lossy()
                .into_owned()
        });
        cli
    }
}

/// Asks for the terminal runtime filter facts of the observation case. The
/// script stays an ordinary result check in every other run.
pub(crate) fn request_observation(
    side: Option<Side>,
    manifest: &SuiteManifest,
    case: &mut SqlCase,
) -> Result<()> {
    let Some(declared) = side.and_then(|side| manifest.profiles.get(&side.profile())) else {
        return Ok(());
    };
    if declared.observation != case.case_id {
        return Ok(());
    }
    let mut queries = case
        .steps
        .iter_mut()
        .filter(|step| crate::results::step_requires_recorded_result(step));
    let (Some(query), None) = (queries.next(), queries.next()) else {
        anyhow::bail!(
            "observation case {} must have exactly one step with a recorded result",
            case.case_id
        );
    };
    query.meta.query_lifecycle_structured_assertion = Some(QueryLifecycleStructuredAssertion {
        runtime_filter_availability: Some(RuntimeFilterAvailabilityExpectation::Available),
        runtime_filter_details: Vec::new(),
        runtime_filter_totals_at_least: Vec::new(),
    });
    Ok(())
}

/// Keeps the value the server reported when `statement` reads a profile's
/// setting. Any other statement leaves no record.
pub(crate) fn record_setting(
    statement: &str,
    outcome: &SqlExecutionOutcome,
    evidence: &mut CaseEvidence,
) {
    let Some(profile) = VerifyProfile::value_variants()
        .iter()
        .find(|profile| profile.read_setting_sql() == statement)
    else {
        return;
    };
    let value = outcome
        .1
        .as_ref()
        .and_then(|execution| execution.rows.first())
        .filter(|row| row.first().is_some_and(|name| name == profile.property()))
        .and_then(|row| row.get(1));
    evidence.diagnostics.push(json!({
        "kind": SETTING, "property": profile.property(), "value": value,
    }));
}

/// Keeps the number of channels the observed query created. Channels that
/// completed are a different count and cannot replace it.
pub(crate) fn record_channels(
    step: &SqlStep,
    snapshot: &QueryLifecycleStructuredSnapshot,
    evidence: &mut CaseEvidence,
) {
    let created = match &snapshot.runtime_filter {
        RuntimeFilterTerminalRollup::Available {
            totals: RuntimeFilterTerminalTotalsTelemetry::Available(totals),
            ..
        } => Some(totals.channels.count),
        _ => None,
    };
    evidence.diagnostics.push(json!({
        "kind": CHANNELS, "step": step.query_number,
        "execution_id": snapshot.execution_id, "created": created,
    }));
}

/// Why a script cannot run unchanged under both configurations.
fn conflicts(profile: VerifyProfile, steps: &[CaseSourceStep]) -> Vec<String> {
    steps
        .iter()
        .flat_map(|step| {
            sql_conflicts(profile, &step.sql)
                .into_iter()
                .chain(assertion_conflict(&step.meta))
                .map(|reason| format!("step {}: {reason}", step.query_number))
        })
        .collect()
}

fn sql_conflicts(profile: VerifyProfile, sql: &str) -> Vec<String> {
    let sql = crate::execution_plan::bind_placeholders(sql);
    let statements = if crate::shell::is_shell_step(&sql) {
        vec![sql.into_owned()]
    } else {
        // Text that does not split may be a deliberate syntax error.
        crate::session::split_trino_sql_statements(&sql).unwrap_or_else(|_| vec![sql.into_owned()])
    };
    statements
        .iter()
        .flat_map(|statement| statement_conflicts(profile, statement))
        .collect()
}

fn statement_conflicts(profile: VerifyProfile, statement: &str) -> Vec<String> {
    let forced = |name: &ObjectName, setting: &str| {
        let [name] = name.parts.as_slice() else {
            return None;
        };
        if name.value.eq_ignore_ascii_case(profile.property()) {
            Some(format!("sets {} itself", profile.property()))
        } else {
            (name.value.eq_ignore_ascii_case(DISABLED_RULES_PROPERTY)
                && setting.contains(RUNTIME_FILTER_RULE))
            .then(|| format!("disables {RUNTIME_FILTER_RULE} itself"))
        }
    };
    let parsed = novarocks_sql_parser::parser::parse_statement(statement);
    let mut inner = parsed.as_ref().ok();
    loop {
        match inner {
            Some(TrinoStatement::Explain(value)) => inner = Some(&value.statement),
            Some(TrinoStatement::ExplainAnalyze(value)) => inner = Some(&value.statement),
            Some(TrinoStatement::SetSession(value)) => {
                return forced(&value.name, statement).into_iter().collect();
            }
            Some(TrinoStatement::Query(query)) => {
                return query
                    .session_properties
                    .iter()
                    .filter_map(|property| {
                        let setting = &statement[property.span.start()..property.span.end()];
                        forced(&property.name, setting)
                    })
                    .collect();
            }
            // Dynamic SQL and commands can set or print the switch in forms
            // only the server resolves, so naming it is enough.
            _ => {
                return [profile.property(), RUNTIME_FILTER_RULE]
                    .into_iter()
                    .filter(|name| {
                        statement
                            .to_ascii_lowercase()
                            .contains(&name.to_ascii_lowercase())
                    })
                    .map(|name| format!("names {name} outside a plain query"))
                    .collect();
            }
        }
    }
}

/// A check of the filters themselves holds under one configuration only.
fn assertion_conflict(meta: &QueryMeta) -> Option<String> {
    if meta.query_lifecycle_structured_assertion.is_some() {
        return Some("asserts runtime filter facts".into());
    }
    let mentions_filter = |text: &str| {
        let text = text.to_ascii_lowercase().replace('_', " ");
        [
            "runtimefilter",
            "runtime filter",
            "dynamic filter",
            "ordered bound",
            "producer binding",
            "consumer binding",
        ]
        .iter()
        .any(|word| text.contains(word))
    };
    [
        &meta.explain_contains,
        &meta.explain_not_contains,
        &meta.result_contains,
        &meta.result_contains_any,
        &meta.result_not_contains,
        &meta.be_log_contains,
        &meta.be_log_not_contains,
    ]
    .into_iter()
    .flatten()
    .chain(
        meta.be_log_count_at_least
            .iter()
            .chain(&meta.be_log_be_count_at_least)
            .map(|(text, _)| text),
    )
    .find(|text| mentions_filter(text))
    .map(|text| format!("asserts runtime filter text {text:?}"))
}

/// The members both sides run, and every selected case left out.
#[derive(Debug, Default, PartialEq, Eq)]
struct Applicable {
    members: BTreeSet<String>,
    observations: BTreeSet<String>,
    excluded: BTreeMap<String, Vec<String>>,
}

impl Applicable {
    fn resolve(
        profile: VerifyProfile,
        selected: &SelectedSources,
        suites: &BTreeMap<String, SuiteConfig>,
        meta_re: &Regex,
        marker_re: &Regex,
    ) -> Result<Self> {
        let mut applicable = Self::default();
        for (suite, files) in &selected.files {
            let declared = suites[suite].manifest.profiles.get(&profile);
            for file in files {
                let case = file
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .context("invalid SQL case name")?;
                let conflicts = if declared.is_some_and(|declared| declared.contains(case)) {
                    let source = selected.load_source(file)?;
                    let definition =
                        crate::parser::extract_case_source_definition(&source, meta_re, marker_re)?;
                    conflicts(profile, &definition.steps)
                } else {
                    vec![format!("suite.toml does not declare it for {profile}")]
                };
                applicable.place(suite, case, conflicts);
            }
            // Both sides report a declared case that cannot be read.
            for failure in &selected.load_failures[suite] {
                applicable.place(suite, &failure.case_id, Vec::new());
            }
            if let Some(declared) = declared {
                let member = format!("{suite}/{}", declared.observation);
                if applicable
                    .members
                    .iter()
                    .any(|name| name.starts_with(&format!("{suite}/")))
                {
                    ensure!(
                        applicable.members.contains(&member),
                        "{profile} needs its observation case {member}: {}",
                        applicable.excluded.get(&member).map_or_else(
                            || "it is not selected".to_owned(),
                            |reasons| reasons.join("; ")
                        )
                    );
                    applicable.observations.insert(member);
                }
            }
        }
        ensure!(
            !applicable.members.is_empty(),
            "no selected case can be compared under {profile}{}",
            applicable
                .excluded
                .iter()
                .map(|(member, reasons)| format!("\n  {member}: {}", reasons.join("; ")))
                .collect::<String>()
        );
        Ok(applicable)
    }

    fn place(&mut self, suite: &str, case: &str, conflicts: Vec<String>) {
        let member = format!("{suite}/{case}");
        if conflicts.is_empty() {
            self.members.insert(member);
        } else {
            self.excluded.insert(member, conflicts);
        }
    }
}

/// What one results file says about its cases.
#[derive(Debug, Default)]
struct Material {
    run_id: Value,
    complete: bool,
    cases: BTreeMap<String, Value>,
    repeated: Vec<String>,
}

impl Material {
    fn read(path: &Path) -> Result<Self> {
        Self::parse(
            &std::fs::read_to_string(path)
                .with_context(|| format!("read side results {}", path.display()))?,
        )
    }

    fn parse(text: &str) -> Result<Self> {
        let mut material = Self::default();
        for line in text.lines() {
            let mut record: Value = serde_json::from_str(line).context("invalid results record")?;
            match record["kind"].as_str() {
                Some("run") => material.run_id = record["run_id"].take(),
                Some("end") => material.complete = record["completed"] == true,
                Some("case") => {
                    let member = format!(
                        "{}/{}",
                        record["suite"].as_str().context("case without a suite")?,
                        record["case"].as_str().context("case without a name")?
                    );
                    if material.cases.insert(member.clone(), record).is_some() {
                        material.repeated.push(member);
                    }
                }
                _ => {}
            }
        }
        Ok(material)
    }
}

fn diagnostics<'a>(case: &'a Value, kind: &'static str) -> impl Iterator<Item = &'a Value> {
    case["diagnostics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(move |record| record["kind"] == kind)
}

fn setting(case: &Value) -> Option<&str> {
    diagnostics(case, SETTING).last()?["value"].as_str()
}

/// Every submitted statement in order, including those of failed attempts.
fn query_ids(case: &Value) -> Vec<Value> {
    diagnostics(case, "sql_execution_outcome")
        .flat_map(|record| {
            record["details"]["attempts"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|attempt| attempt["statements"].as_array().into_iter().flatten())
                .filter(|statement| statement["query_id"].is_string())
                .map(|statement| json!({"step": record["step"], "query_id": statement["query_id"]}))
        })
        .collect()
}

/// The observed query and the channels it created.
fn channels(case: &Value) -> Option<Value> {
    let observed = diagnostics(case, CHANNELS).last()?;
    let query = query_ids(case)
        .into_iter()
        .rfind(|query| query["step"] == observed["step"])
        .map(|query| query["query_id"].clone());
    Some(json!({
        "step": observed["step"], "query_id": query,
        "execution_id": observed["execution_id"], "created": observed["created"],
    }))
}

#[derive(Debug)]
enum Exit {
    Code(i32),
    Error(String),
    NotStarted(&'static str),
}

/// One side after its run ended, whatever the outcome.
#[derive(Debug)]
struct Finished {
    side: Side,
    results: PathBuf,
    exit: Exit,
    material: Material,
}

impl Finished {
    fn not_started(side: Side, results: PathBuf, reason: &'static str) -> Self {
        Self {
            side,
            results,
            exit: Exit::NotStarted(reason),
            material: Material::default(),
        }
    }

    fn record(&self) -> Value {
        json!({
            "side": self.side.to_string(),
            "session_sql": self.side.session_sql(),
            "results": self.results,
            "results_sha256": hash_file(&self.results).ok(),
            "run_id": self.material.run_id,
            "exit_code": match &self.exit { Exit::Code(code) => Some(code), _ => None },
            "error": match &self.exit {
                Exit::Code(_) => None,
                Exit::Error(error) => Some(error.as_str()),
                Exit::NotStarted(reason) => Some(*reason),
            },
        })
    }

    fn problems(&self, members: &BTreeSet<String>) -> Vec<String> {
        let side = self.side;
        let mut problems = Vec::new();
        match &self.exit {
            Exit::Code(0) => {}
            Exit::Code(code) => problems.push(format!("{side} exited with code {code}")),
            Exit::Error(error) => problems.push(format!("{side} failed: {error}")),
            Exit::NotStarted(reason) => {
                return vec![format!("{side} did not start: {reason}")];
            }
        }
        if !self.material.complete {
            problems.push(format!("{side} left an incomplete results file"));
        }
        for member in &self.material.repeated {
            problems.push(format!("{side} recorded {member} more than once"));
        }
        for member in members {
            let Some(case) = self.material.cases.get(member) else {
                problems.push(format!("{side} has no result for {member}"));
                continue;
            };
            if case["status"] != "pass" {
                let status = case["status"].as_str().unwrap_or("unknown");
                problems.push(format!("{side} ended {member} with status {status}"));
            }
            let profile = side.profile();
            match setting(case) {
                None => problems.push(format!(
                    "{side} did not record {} for {member}",
                    profile.property()
                )),
                Some(value) => {
                    let applied = value.eq_ignore_ascii_case(profile.value());
                    if applied != matches!(side, Side::Variant(_)) {
                        problems.push(format!(
                            "{side} ran {member} with {} = {value}",
                            profile.property()
                        ));
                    }
                }
            }
        }
        for member in self.material.cases.keys() {
            if !members.contains(member) {
                problems.push(format!("{side} also ran {member}"));
            }
        }
        problems
    }

    fn created_channels(&self, member: &str) -> Option<u64> {
        channels(self.material.cases.get(member)?)?["created"].as_u64()
    }
}

/// The two runs side by side, and everything that keeps them from passing.
struct Comparison {
    members: Vec<Value>,
    problems: Vec<String>,
}

fn compare_sides(applicable: &Applicable, baseline: &Finished, variant: &Finished) -> Comparison {
    let mut problems = baseline.problems(&applicable.members);
    problems.extend(variant.problems(&applicable.members));
    for member in &applicable.observations {
        match baseline.created_channels(member) {
            None => problems.push(format!(
                "{} has no created channel count for {member}",
                baseline.side
            )),
            Some(0) => problems.push(format!(
                "{} created no channel in {member}, so the comparison proves nothing",
                baseline.side
            )),
            Some(_) => {}
        }
        match variant.created_channels(member) {
            None => problems.push(format!(
                "{} has no created channel count for {member}",
                variant.side
            )),
            Some(0) => {}
            Some(count) => problems.push(format!(
                "{} still created {count} channels in {member}",
                variant.side
            )),
        }
    }
    let members = applicable
        .members
        .iter()
        .map(|member| {
            let side = |finished: &Finished| {
                let case = finished.material.cases.get(member)?;
                let mut value = json!({
                    "status": case["status"],
                    "setting": setting(case),
                    "queries": query_ids(case),
                });
                if applicable.observations.contains(member) {
                    value["channels"] = json!(channels(case));
                }
                Some(value)
            };
            json!({
                "kind": "verify_profile_member", "member": member,
                "baseline": side(baseline), "variant": side(variant),
            })
        })
        .collect();
    Comparison { members, problems }
}

fn run_side(cli: &Cli, side: Side, members: &BTreeSet<String>, results: PathBuf) -> Finished {
    println!("\nverify profile side: {side}");
    let mut exit = match crate::run_cli(side.invocation(cli, members, Some(&results))) {
        Ok(code) => Exit::Code(code),
        Err(error) => Exit::Error(format!("{error:#}")),
    };
    let material = Material::read(&results).unwrap_or_else(|error| {
        // An earlier failure already explains why there is nothing to read.
        if let Exit::Code(_) = exit {
            exit = Exit::Error(format!("{error:#}"));
        }
        Material::default()
    });
    Finished {
        side,
        results,
        exit,
        material,
    }
}

/// Runs the declared members under both configurations and compares them.
pub(crate) fn run(
    cli: &Cli,
    profile: VerifyProfile,
    root: &Path,
    selected: &SelectedSources,
    suites: &BTreeMap<String, SuiteConfig>,
    meta_re: &Regex,
    marker_re: &Regex,
) -> Result<i32> {
    ensure!(
        cli.cluster_launch_profile != Some(LaunchProfile::Performance),
        "--verify-profile {profile} observes runtime filters, which the performance launch profile does not expose"
    );
    let applicable = Applicable::resolve(profile, selected, suites, meta_re, marker_re)?;
    println!(
        "verify_profile={profile} members={} excluded={}",
        applicable.members.len(),
        applicable.excluded.len()
    );
    for (member, reasons) in &applicable.excluded {
        println!("  excluded {member}: {}", reasons.join("; "));
    }
    let (baseline, variant) = (Side::Baseline(profile), Side::Variant(profile));
    if cli.check_run_inputs || cli.dry_run {
        // Both sides have the same inputs, and neither executes anything.
        return crate::run_cli(baseline.invocation(
            cli,
            &applicable.members,
            cli.results_file.as_deref().map(Path::new),
        ));
    }
    let mut preflight = baseline.invocation(cli, &applicable.members, None);
    preflight.check_run_inputs = true;
    crate::run_cli(preflight)?;

    let summary = cli.results_file.as_ref().map_or_else(
        || {
            root.join("logs/sql-test-results").join(format!(
                "sql-profile-{}-{}.jsonl",
                now(),
                std::process::id()
            ))
        },
        PathBuf::from,
    );
    let results = |side: Side| summary.with_extension(format!("{side}.jsonl"));
    for side in [baseline, variant] {
        ensure!(
            !results(side).exists(),
            "side results already exist: {}",
            results(side).display()
        );
    }
    let writer = ResultsWriter::create(root, summary.to_str())?;
    writer.write(json!({
        "kind": "verify_profile_run", "profile": profile, "started_at": now(),
        "property": profile.property(), "variant_value": profile.value(),
        "members": applicable.members, "observations": applicable.observations,
        "excluded": applicable.excluded,
    }))?;

    let baseline = run_side(cli, baseline, &applicable.members, results(baseline));
    let skipped = match baseline.exit {
        // The next cluster may start only after this one is known to be gone.
        Exit::Error(_) => Some("the baseline run did not finish"),
        Exit::Code(code) if code != 0 && cli.fail_fast => Some("fail fast"),
        _ => None,
    };
    let variant = match skipped {
        Some(reason) => Finished::not_started(variant, results(variant), reason),
        None => run_side(cli, variant, &applicable.members, results(variant)),
    };
    let comparison = compare_sides(&applicable, &baseline, &variant);
    for finished in [&baseline, &variant] {
        let mut record = finished.record();
        record["kind"] = json!("verify_profile_side");
        writer.write(record)?;
    }
    for member in &comparison.members {
        writer.write(member.clone())?;
    }
    let exit_code = i32::from(!comparison.problems.is_empty());
    writer.write(json!({
        "kind": "end", "completed": true, "exit_code": exit_code,
        "problems": comparison.problems, "ended_at": now(),
    }))?;

    println!("\nverify profile {profile}");
    for member in &applicable.members {
        let status = |finished: &Finished| {
            finished
                .material
                .cases
                .get(member)
                .and_then(|case| case["status"].as_str())
                .unwrap_or("missing")
                .to_owned()
        };
        println!(
            "  {member}: baseline={} variant={}",
            status(&baseline),
            status(&variant)
        );
    }
    for member in &applicable.observations {
        let count = |finished: &Finished| {
            finished
                .created_channels(member)
                .map_or_else(|| "missing".to_owned(), |count| count.to_string())
        };
        println!(
            "  created channels in {member}: baseline={} variant={}",
            count(&baseline),
            count(&variant)
        );
    }
    for problem in &comparison.problems {
        println!("  ❌ {problem}");
    }
    println!("  exit_code={exit_code} summary={}", summary.display());
    Ok(exit_code)
}

#[cfg(test)]
mod tests;
