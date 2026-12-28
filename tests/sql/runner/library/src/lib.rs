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

mod ad_hoc;
mod be_log_directive;
pub mod build_information;
mod case_binding;
mod case_conditions;
mod case_schedule;
mod catalog_symbol;
mod cluster;
mod config;
mod control_plan;
mod dataset_fixture;
mod difference;
mod execution_plan;
mod extension_manifest;
mod failure_artifacts;
mod fault_injection;
mod fixture_context;
mod fixture_object_store;
pub mod golden;
mod golden_commands;
mod golden_conversion;
mod hms_case_input;
#[cfg(all(test, unix))]
mod hms_selection_tests;
mod iceberg_orphan_fixture;
mod iceberg_view_fixture;
mod mv_rest_document_graph;
mod namespace_guard;
mod native_fault;
mod parser;
mod preconfigured_catalogs;
mod publication_catalog;
mod publication_service;
#[expect(
    dead_code,
    reason = "the execution loop does not run a reference engine yet"
)]
mod reference_run;
mod replay;
mod results;
mod results_record;
mod run_inputs;
mod run_variant;
mod runner;
mod session;
mod shell;
mod source_map;
mod sql_error_codes;
mod statement_controls;
mod statement_detail;
mod statement_detail_directive;
mod statement_stats;
pub mod statement_stats_directive;
mod suite_manifest;
mod types;
mod verified_step;

pub use parser::{CaseSourceDefinition, CaseSourceStep, extract_case_source_definition};
pub use types::QueryMeta;

pub use session::split_trino_sql_statements;

#[path = "../../../../../novarocks/query/statements/src/engine_error_codes.rs"]
mod engine_error_codes;

use crate::cluster::{ClusterMode, TestClusterOwner, launch_server, validate_cluster_args};
use crate::config::{
    FixtureEndpoints, build_suite_configs, env_optional, load_runner_config, placeholder_variables,
    project_fixture_value, resolve_config_path, resolve_path, resolve_repo_root,
    resolve_target_port,
};
use crate::failure_artifacts::{FailureArtifactContext, FailureArtifactRecorder};
use crate::parser::load_suite_hook;
use crate::results::{
    MismatchArtifacts, case_result_path, find_legacy_result_paths, normalize_explain_timing_rows,
    step_allows_missing_expected_result, step_has_implicit_skip_result,
    step_requires_recorded_result, step_retry_count, step_retry_interval, verify_text_assertions,
    write_mismatch_artifacts, write_result_file,
};
use crate::run_variant::RunVariant;
use crate::runner::{
    error_message_matches, extract_engine_error_code, extract_sql_error_code,
    extract_sql_error_location, summarize_connection,
};
use crate::session::TrinoCaseSession;
use crate::sql_error_codes::{
    SqlErrorDescriptor, SqlErrorPhase, is_sql_error_identity, lookup_sql_error_descriptor,
};
use crate::suite_manifest::{
    SuiteManifest, functional_members, requested_suite_names, select_features,
};
use crate::types::*;
use anyhow::{Context, Result, bail, ensure};
use clap::{ArgAction, Parser, ValueEnum};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as FmtWrite;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::sleep;
use std::time::{Duration, Instant};

const SQL_ERROR_MANIFEST: &str =
    include_str!("../../../../../tools/error-manifest/error-manifest-v1.tsv");

static PRODUCTION_SQL_ERROR_DESCRIPTORS: LazyLock<Vec<SqlErrorDescriptor>> = LazyLock::new(|| {
    parse_sql_error_manifest(SQL_ERROR_MANIFEST)
        .expect("checked-in SQL error manifest must be valid")
});

pub(crate) fn production_sql_error_descriptors() -> &'static [SqlErrorDescriptor] {
    PRODUCTION_SQL_ERROR_DESCRIPTORS.as_slice()
}

fn parse_sql_error_manifest(source: &'static str) -> Result<Vec<SqlErrorDescriptor>, String> {
    let mut lines = source.lines().filter(|line| !line.starts_with('#'));
    if lines.next() != Some("schema_version=1") {
        return Err("SQL error manifest has unsupported schema".to_owned());
    }
    if lines.next() != Some("code\tphase") {
        return Err("SQL error manifest has invalid header".to_owned());
    }

    let mut descriptors = Vec::new();
    let mut codes = HashSet::new();
    for line in lines.filter(|line| !line.is_empty()) {
        let mut fields = line.split('\t');
        let code = fields.next().unwrap_or_default();
        let phase = fields.next().unwrap_or_default();
        if fields.next().is_some() {
            return Err(format!("invalid SQL error manifest entry: {line}"));
        }
        let phase = SqlErrorPhase::parse(phase)
            .ok_or_else(|| format!("invalid SQL error manifest phase: {phase}"))?;
        let descriptor = SqlErrorDescriptor { code, phase };
        if !is_sql_error_identity(code, std::slice::from_ref(&descriptor)) {
            return Err(format!("invalid SQL error manifest entry: {line}"));
        }
        if !codes.insert(code) {
            return Err(format!("duplicate SQL error manifest code: {code}"));
        }
        descriptors.push(descriptor);
    }
    Ok(descriptors)
}

fn resolve_effective_target_port(
    server_port: Option<u16>,
    cli_port: Option<&str>,
    runner_config: &RunnerConfig,
) -> Result<String> {
    match server_port {
        Some(port) => Ok(port.to_string()),
        None => resolve_target_port(cli_port, runner_config),
    }
}

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Mode {
    /// Check one engine against the recorded expectations.
    Verify,
    /// Write recorded rows from the engine that owns each step.
    Record,
    /// Compare NovaRocks, Trino and the recorded expectations with each other.
    Diff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaseStatus {
    Pass,
    Fail,
    Skipped,
}

fn expected_engine_error_code_result(err_msg: &str, expected_code: &str) -> Result<(), String> {
    let actual_code = extract_engine_error_code(err_msg);
    if actual_code.as_deref() == Some(expected_code) {
        Ok(())
    } else {
        Err(format!(
            "expected engine error code {:?}, got {:?}: {}",
            expected_code, actual_code, err_msg
        ))
    }
}

fn expected_sql_error_code_result(err_msg: &str, expected_code: &str) -> Result<(), String> {
    let actual_code = extract_sql_error_code(err_msg);
    if actual_code.as_deref() == Some(expected_code) {
        Ok(())
    } else {
        Err(format!(
            "expected SQL error code {:?}, got {:?}: {}",
            expected_code, actual_code, err_msg
        ))
    }
}

fn expected_sql_error_phase_result(
    err_msg: &str,
    expected_phase: SqlErrorPhase,
    sql_error_descriptors: &[SqlErrorDescriptor],
) -> Result<(), String> {
    let actual_code = extract_sql_error_code(err_msg);
    let actual_descriptor = actual_code
        .as_deref()
        .and_then(|code| lookup_sql_error_descriptor(sql_error_descriptors, code));
    if actual_descriptor.is_some_and(|descriptor| descriptor.phase == expected_phase) {
        Ok(())
    } else {
        Err(format!(
            "expected SQL error phase {}, got code {:?} with phase {:?}: {}",
            expected_phase.as_str(),
            actual_code,
            actual_descriptor.map(|descriptor| descriptor.phase),
            err_msg
        ))
    }
}

fn expected_error_location_result(
    err_msg: &str,
    expected_location: SqlErrorLocation,
) -> Result<(), String> {
    let actual_location = extract_sql_error_location(err_msg);
    if actual_location == Some(expected_location) {
        Ok(())
    } else {
        Err(format!(
            "expected error at {}:{}, got {:?}: {}",
            expected_location.line, expected_location.column, actual_location, err_msg
        ))
    }
}

fn expected_error_expectation_label(meta: &QueryMeta) -> String {
    let mut labels = Vec::new();
    if let Some(expected) = &meta.expect_trino_error {
        let mut label = format!("trino_error={},{}", expected.name, expected.error_type);
        if let Some(ordinal) = expected.statement_ordinal {
            label.push_str(&format!(",{ordinal}"));
        }
        labels.push(label);
    }
    if let Some(code) = meta.expect_error_code.as_deref() {
        labels.push(format!("engine_error_code={code}"));
    }
    if let Some(code) = meta.expect_sql_code.as_deref() {
        labels.push(format!("sql_error_code={code}"));
    }
    if let Some(phase) = meta.expect_sql_phase {
        labels.push(format!("sql_error_phase={}", phase.as_str()));
    }
    if let Some(location) = meta.expect_error_at {
        labels.push(format!("error_at={}:{}", location.line, location.column));
    }
    if let Some(expected) = meta.expect_error.as_deref()
        && meta.expect_error_code.is_none()
    {
        labels.push(format!("error_contains={expected:?}"));
    }
    labels.join(", ")
}

fn evaluate_expected_error_outcome(
    meta: &QueryMeta,
    ok: bool,
    err_msg: &str,
    outcome: Option<&SqlExecutionOutcome>,
) -> Option<Result<(), String>> {
    if let Some(expected) = &meta.expect_trino_error {
        let count = expected.statement_count();
        let actual = outcome.and_then(|outcome| {
            if ok || outcome.0 || outcome.3.len() != 1 {
                return None;
            }
            let attempt = &outcome.3[0];
            if attempt.statement_count != count
                || attempt.statements.len() != count
                || !attempt.local_failures.is_empty()
            {
                return None;
            }
            let (statement, prior) = attempt.statements.split_last()?;
            if prior.iter().enumerate().any(|(index, statement)| {
                statement.ordinal != index
                    || !statement.submission_started
                    || !statement.completed
                    || !statement.failures.is_empty()
            }) {
                return None;
            }
            if statement.ordinal != prior.len()
                || !statement.submission_started
                || !statement.completed
            {
                return None;
            }
            match statement.failures.as_slice() {
                [
                    SqlExecutionFailure::Client(
                        novarocks_test_trino_client::StatementFailure::Trino(error),
                    ),
                ] => Some(error),
                _ => None,
            }
        });
        return Some(match actual {
            Some(error)
                if error.error_name == expected.name && error.error_type == expected.error_type =>
            {
                if let Some(prefix) = &meta.expect_error
                    && !error.message.starts_with(prefix)
                {
                    Err(format!(
                        "expected Trino error message starting with {prefix:?} at statement {count}, got {:?}",
                        error.message
                    ))
                } else {
                    Ok(())
                }
            }
            Some(error) => Err(format!(
                "expected Trino error {},{} at statement {count}, got {},{}: {}",
                expected.name, expected.error_type, error.error_name, error.error_type, err_msg
            )),
            None => Err(format!(
                "expected Trino error {},{} at statement {count} after successful preceding statements: {}",
                expected.name, expected.error_type, err_msg
            )),
        });
    }
    if meta.has_error_expectation()
        && outcome.is_some_and(|outcome| outcome.final_failures().len() > 1)
    {
        return Some(Err(format!(
            "one expected error cannot accept multiple statement failures: {err_msg}"
        )));
    }
    evaluate_expected_error_branch(meta, ok, err_msg)
}

fn evaluate_expected_error_branch(
    meta: &QueryMeta,
    ok: bool,
    err_msg: &str,
) -> Option<Result<(), String>> {
    evaluate_expected_error_branch_with_sql_error_descriptors(
        meta,
        ok,
        err_msg,
        production_sql_error_descriptors(),
    )
}

fn evaluate_expected_error_branch_with_sql_error_descriptors(
    meta: &QueryMeta,
    ok: bool,
    err_msg: &str,
    sql_error_descriptors: &[SqlErrorDescriptor],
) -> Option<Result<(), String>> {
    if !meta.has_error_expectation() {
        return None;
    }

    if ok {
        if let Some(expected_code) = meta.expect_error_code.as_deref() {
            return Some(Err(format!(
                "expected engine error code {:?}, but query succeeded",
                expected_code
            )));
        }
        if let Some(expected_code) = meta.expect_sql_code.as_deref() {
            return Some(Err(format!(
                "expected SQL error code {:?}, but query succeeded",
                expected_code
            )));
        }
        if let Some(expected_phase) = meta.expect_sql_phase {
            return Some(Err(format!(
                "expected SQL error phase {}, but query succeeded",
                expected_phase.as_str()
            )));
        }
        if let Some(expected_location) = meta.expect_error_at {
            return Some(Err(format!(
                "expected error at {}:{}, but query succeeded",
                expected_location.line, expected_location.column
            )));
        }
        let expected_error = meta
            .expect_error
            .as_deref()
            .expect("error expectation checked");
        return Some(Err(format!(
            "expected error containing {:?}, but query succeeded",
            expected_error
        )));
    }

    if let Some(expected_code) = meta.expect_error_code.as_deref()
        && let Err(error) = expected_engine_error_code_result(err_msg, expected_code)
    {
        return Some(Err(error));
    }
    if let Some(expected_code) = meta.expect_sql_code.as_deref()
        && let Err(error) = expected_sql_error_code_result(err_msg, expected_code)
    {
        return Some(Err(error));
    }
    if let Some(expected_phase) = meta.expect_sql_phase
        && let Err(error) =
            expected_sql_error_phase_result(err_msg, expected_phase, sql_error_descriptors)
    {
        return Some(Err(error));
    }
    if let Some(expected_location) = meta.expect_error_at
        && let Err(error) = expected_error_location_result(err_msg, expected_location)
    {
        return Some(Err(error));
    }
    if meta.expect_error_code.is_some() {
        // Preserve the old precedence rule when both legacy directives exist.
        return Some(Ok(()));
    }
    let Some(expected_error) = meta.expect_error.as_deref() else {
        return Some(Ok(()));
    };
    Some(if error_message_matches(err_msg, expected_error) {
        Ok(())
    } else {
        Err(format!(
            "expected error containing {:?}, got: {}",
            expected_error, err_msg
        ))
    })
}

fn annotate_failure_with_engine_error_code(message: &str, source: &str) -> String {
    let mut labels = Vec::new();
    if !message.contains("engine_error_code=")
        && let Some(code) = extract_engine_error_code(source)
            .or_else(|| extract_engine_error_code(message))
            .or_else(|| {
                message
                    .strip_prefix("target execute failed: ")
                    .and_then(extract_engine_error_code)
            })
    {
        labels.push(format!("engine_error_code={code}"));
    }
    if !message.contains("sql_error_code=")
        && let Some(code) = extract_sql_error_code(source)
            .or_else(|| extract_sql_error_code(message))
            .or_else(|| {
                message
                    .strip_prefix("target execute failed: ")
                    .and_then(extract_sql_error_code)
            })
    {
        labels.push(format!("sql_error_code={code}"));
    }
    if labels.is_empty() {
        message.to_string()
    } else {
        format!("{} {}", labels.join(" "), message)
    }
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, Parser)]
#[command(
    name = "novarocks-sql-test",
    about = "Run SQL correctness tests for suite directories under tests/sql/correctness/"
)]
pub(crate) struct Cli {
    /// Suite name(s), comma-separated. Use "all" for all active suite containers.
    #[arg(long, required_unless_present_any = ["list_extensions", "list_suites", "list_declarations", "list_legacy_goldens", "feature", "member", "sql"])]
    suite: Option<String>,

    /// Include explicitly enabled members in this suite selection.
    #[arg(long, requires = "suite")]
    include_explicit: bool,

    /// Restrict the suite selection to members of this named CI group.
    #[arg(long, value_enum, requires = "suite", conflicts_with_all = [
        "feature", "member", "list_extensions", "list_legacy_goldens"
    ])]
    selection_group: Option<suite_manifest::SelectionGroup>,

    /// Run cases asserting this feature. Repeat to select the union.
    #[arg(long, value_name = "ID", conflicts_with_all = [
        "suite", "include_explicit", "only", "skip", "limit", "sql_dir", "sql_glob",
        "list_extensions", "list_suites", "list_legacy_goldens"
    ])]
    feature: Vec<String>,

    /// Run the exact native case ID, in union with any features.
    #[arg(long, value_name = "ID", conflicts_with_all = [
        "suite", "include_explicit", "only", "skip", "limit", "sql_dir", "sql_glob",
        "list_extensions", "list_suites", "list_legacy_goldens"
    ])]
    member: Vec<String>,

    /// Check the selected execution inputs without starting any fixture or cluster.
    #[arg(long, conflicts_with_all = [
        "list_declarations", "list_extensions", "list_suites", "list_legacy_goldens",
        "prepare_fixture_catalogs", "external_fixture_proof", "notify_verified_step"
    ])]
    check_run_inputs: bool,

    /// Print the deterministic manifest derived from @nova_extension annotations and exit.
    #[arg(long, action = ArgAction::SetTrue)]
    list_extensions: bool,

    /// Print the deterministic correctness suite names and exit.
    #[arg(long, action = ArgAction::SetTrue, conflicts_with = "list_extensions")]
    list_suites: bool,

    /// Print native membership and input ownership as JSON without starting resources.
    #[arg(long, conflicts_with_all = ["list_extensions", "list_suites"])]
    list_declarations: bool,

    /// List remaining old golden blocks without starting resources.
    #[arg(long, conflicts_with_all = ["list_extensions", "list_suites", "list_declarations"])]
    list_legacy_goldens: bool,

    /// Convert legacy blocks only after proving old-render equivalence.
    #[arg(
        long,
        requires = "legacy_variant_offset_seconds",
        conflicts_with = "no_verify"
    )]
    convert_legacy: bool,

    /// UTC offset of the original baseline host, explicitly recorded for migration.
    #[arg(long, requires = "convert_legacy", allow_hyphen_values = true)]
    legacy_variant_offset_seconds: Option<i32>,

    /// Append structured execution facts to a new JSON Lines file.
    #[arg(long)]
    results_file: Option<String>,

    /// Report one completed SQL statement immediately after its typed golden matches.
    #[arg(long, value_name = "SUITE/CASE/STEP", requires = "verified_step_output",
          conflicts_with_all = ["no_verify", "dry_run", "prepare_fixture_catalogs", "list_suites", "list_extensions", "list_declarations", "list_legacy_goldens"])]
    notify_verified_step: Option<verified_step::StepSelector>,

    /// New JSON Lines file for the selected statement's query ID and actual result preview.
    #[arg(long, value_name = "FILE", requires = "notify_verified_step")]
    verified_step_output: Option<PathBuf>,

    /// Freeze the external invocation and write each role directory.
    #[arg(long, requires_all = ["external_coordinator_etc_dir", "external_worker_etc_dir"], conflicts_with_all = ["external_fixture_proof", "dry_run"])]
    prepare_fixture_catalogs: Option<PathBuf>,

    /// Launcher-owned base FE role directory for --prepare-fixture-catalogs.
    #[arg(long, requires = "prepare_fixture_catalogs")]
    external_coordinator_etc_dir: Option<PathBuf>,
    /// Base BE role directories, one option per backend in index order.
    #[arg(long, requires = "prepare_fixture_catalogs")]
    external_worker_etc_dir: Vec<PathBuf>,

    /// Launcher receipt binding this invocation to its live FE coordinator.
    #[arg(long, conflicts_with = "dry_run")]
    external_fixture_proof: Option<PathBuf>,

    #[arg(long)]
    config: Option<String>,

    #[arg(long, value_enum, default_value_t = Mode::Verify)]
    mode: Mode,

    /// Run one engine only. Verify defaults to NovaRocks; record defaults to
    /// every engine that owns a selected result.
    #[arg(long, value_enum)]
    engine: Option<execution_plan::Engine>,

    /// Compare one SQL statement on both engines without a case file.
    #[arg(long, value_name = "SQL", conflicts_with_all = [
        "suite", "include_explicit", "selection_group", "feature", "member", "only", "skip",
        "limit", "sql_dir", "result_dir", "sql_glob", "list_extensions", "list_suites",
        "list_declarations", "list_legacy_goldens"
    ])]
    sql: Option<String>,

    /// Use a running Trino at this URL instead of starting one.
    #[arg(long, value_name = "URL")]
    reference_url: Option<String>,

    /// Also verify the declared members under this NovaRocks configuration.
    #[arg(long, value_enum)]
    verify_profile: Option<execution_plan::VerifyProfile>,

    #[arg(long)]
    sql_dir: Option<String>,

    #[arg(long)]
    result_dir: Option<String>,

    #[arg(long)]
    sql_glob: Option<String>,

    #[arg(long)]
    host: Option<String>,

    #[arg(long)]
    trino_port: Option<String>,

    #[arg(long)]
    user: Option<String>,

    #[arg(long)]
    query_timeout: Option<u64>,

    #[arg(long, action = ArgAction::SetTrue, conflicts_with = "no_verify")]
    verify: bool,

    #[arg(long = "no-verify", action = ArgAction::SetTrue, conflicts_with = "verify")]
    no_verify: bool,

    #[arg(long, action = ArgAction::SetTrue)]
    update_expected: bool,

    #[arg(long)]
    write_actual_dir: Option<String>,

    /// Directory for failure-only cross-process FE/BE log snapshots.
    ///
    /// Defaults to `logs/sql-test-failures`; the environment fallback is
    /// `NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR`.
    #[arg(long)]
    failure_artifact_dir: Option<String>,

    #[arg(long)]
    only: Option<String>,

    #[arg(long)]
    skip: Option<String>,

    #[arg(long)]
    limit: Option<usize>,

    #[arg(long, action = ArgAction::SetTrue)]
    order_sensitive_default: bool,

    #[arg(long)]
    float_epsilon: Option<f64>,

    /// Maximum number of actual rows shown in console and verified-step previews.
    #[arg(long, default_value_t = 3)]
    preview_lines: usize,

    #[arg(long, value_enum, default_value_t = ClusterMode::AllInOne)]
    cluster_mode: ClusterMode,

    /// Number of BE processes to launch in cross-process cluster mode (>= 1).
    /// All-in-one mode requires cluster_size = 1.
    #[arg(long)]
    cluster_size: Option<usize>,

    /// Cross-process launch profile: fault-scenario or performance.
    /// Performance supports release binaries and refuses fault directives.
    #[arg(long)]
    cluster_launch_profile: Option<novarocks_cluster_harness::LaunchProfile>,

    /// SQL statements applied, in order, to each target case session before its first step.
    #[arg(long = "target-session-sql", value_name = "SQL", action = ArgAction::Append)]
    target_session_sql: Vec<String>,

    /// Treat matching @explain_contains values as @explain_not_contains values.
    #[arg(
        long = "rewrite-explain-contains-as-not-contains",
        value_name = "SUBSTRING",
        action = ArgAction::Append
    )]
    rewrite_explain_contains_as_not_contains: Vec<String>,

    #[arg(long, action = ArgAction::SetTrue)]
    dry_run: bool,

    #[arg(long, action = ArgAction::SetTrue)]
    fail_fast: bool,

    /// Number of parallel test workers.  0 = auto-detect (number of logical CPUs).
    /// 1 = serial execution (legacy behaviour).
    #[arg(short = 'j', long, default_value_t = 0)]
    jobs: usize,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn verify_override(cli: &Cli) -> Option<bool> {
    if cli.verify {
        Some(true)
    } else if cli.no_verify {
        Some(false)
    } else {
        None
    }
}

fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Verify => "verify",
        Mode::Record => "record",
        Mode::Diff => "diff",
    }
}

fn query_order_sensitive(step: &SqlStep, default: bool) -> bool {
    step.meta.order_sensitive.unwrap_or(default)
}

fn query_float_epsilon(step: &SqlStep, default: Option<f64>) -> Option<f64> {
    step.meta.float_epsilon.or(default)
}

fn execute_target_session_sql_with<S>(
    session: &mut S,
    statements: &[String],
    mut execute: impl FnMut(&mut S, &str) -> Result<(), String>,
) -> Result<(), String> {
    for statement in statements {
        execute(session, statement)
            .map_err(|error| format!("target session SQL failed for {statement:?}: {error}"))?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Parallel execution types
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PublicationServiceFixture {
    control: publication_service::Control,
    rest_uri: String,
}

/// Shared, read-only context for running cases within a suite.
#[derive(Clone)]
struct SuiteRunContext {
    /// The engine this context connects to.
    engine: execution_plan::Engine,
    /// The only case is a statement from the command line.
    ad_hoc: bool,
    run_id: String,
    ready_schema: Option<String>,
    shell_environment: HashMap<String, String>,
    fixture_writers_settled: Arc<AtomicBool>,
    namespace_catalogs: namespace_guard::CatalogFacts,
    fixture_manifest: SuiteManifest,
    suite_name: String,
    controls: Option<Arc<control_plan::SqlControlExecution>>,
    mode: Mode,
    convert_legacy: bool,
    legacy_variant_offset_seconds: Option<i32>,
    target_conn_base: ConnectionConfig,
    target_admin_conn: ConnectionConfig,
    result_dir: Option<PathBuf>,
    actual_artifact_dir: Option<PathBuf>,
    verify_enabled: bool,
    query_timeout: u64,
    auto_case_db: bool,
    order_sensitive_default: bool,
    float_epsilon: Option<f64>,
    preview_lines: usize,
    verified_step_output: Option<Arc<verified_step::VerifiedStepOutput>>,
    update_expected: bool,
    session_defaults: suite_manifest::SuiteSessionDefaults,
    case_input: Option<suite_manifest::CaseInputRecipe>,
    reference: novarocks_cluster_harness::reference_inputs::ResolvedReference,
    target_session_sql: Vec<String>,
    rewrite_explain_contains_as_not_contains: Vec<String>,
    fail_fast: bool,
    cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    failure_artifacts: Arc<FailureArtifactRecorder>,
    publication_catalog_control: Option<publication_catalog::FixtureControl>,
    private_mv_rest: Option<(String, config::FixtureStorageKind)>,
    publication_service_control: Option<PublicationServiceFixture>,
    results: Option<Arc<results_record::SuiteRecorder>>,
}

impl SuiteRunContext {
    fn for_case(
        &self,
        options: &CaseExecutionDefaults,
        reference: Option<&novarocks_cluster_harness::reference_inputs::ResolvedReference>,
    ) -> Self {
        let mut ctx = self.clone();
        ctx.target_conn_base.catalog = options.catalog.clone();
        ctx.target_conn_base.db = self
            .ready_schema
            .clone()
            .or_else(|| (!options.db.is_empty()).then(|| options.db.clone()));
        ctx.query_timeout = options.query_timeout;
        ctx.auto_case_db = options.auto_case_db;
        ctx.session_defaults = options.session.clone();
        ctx.case_input = options.case_input;
        ctx.reference = reference.cloned().unwrap_or_default();
        if self.engine == execution_plan::Engine::Trino {
            ctx.target_conn_base.catalog =
                reference_run::reference_catalog(ctx.target_conn_base.catalog.as_deref())
                    .map(str::to_owned);
        }
        ctx
    }

    fn control_deadline(&self) -> Option<Instant> {
        self.controls.as_ref().map(|controls| controls.deadline)
    }

    fn work_deadline(&self) -> Instant {
        let operation = Instant::now() + Duration::from_secs(self.query_timeout);
        self.control_deadline()
            .map_or(operation, |deadline| deadline.min(operation))
    }

    fn cleanup_deadline(&self) -> Instant {
        Instant::now() + Duration::from_secs(self.query_timeout)
    }

    fn namespace_guard(
        &self,
        conn: &ConnectionConfig,
        cleanup: bool,
    ) -> namespace_guard::NamespaceGuard {
        let guard = namespace_guard::NamespaceGuard::new(
            &self.run_id,
            self.namespace_catalogs.clone(),
            conn,
        );
        match self.control_deadline().filter(|_| !cleanup) {
            Some(deadline) => guard.for_cleanup(deadline),
            None => guard,
        }
    }

    fn execute_shell(&self, sql: &str, deadline: Option<Instant>, cleanup: bool) -> SqlStepOutcome {
        let limit = if cleanup {
            self.cleanup_deadline()
        } else {
            self.work_deadline()
        };
        let deadline = deadline.map_or(limit, |deadline| deadline.min(limit));
        SqlStepOutcome::from_shell(shell::execute_shell_step_observed_with_inputs(
            sql,
            Some(deadline),
            &self.shell_environment,
            Some(&self.reference),
        ))
    }
}

struct CaseOutcome {
    case_id: String,
    status: CaseStatus,
    elapsed: Duration,
    log: String,
}

struct SuiteOutcome {
    suite_name: String,
    total: usize,
    outcomes: Vec<CaseOutcome>,
    cleanup_errors: Vec<String>,
    wall_time: Duration,
    work_deadline_before_start: bool,
}

/// A case file the runner could not turn into executable steps.  It is carried
/// alongside the loadable cases so one unparseable file fails as itself instead
/// of aborting the whole suite and hiding every other case.
struct CaseLoadFailure {
    case_id: String,
    source_file: PathBuf,
    error: String,
}

#[derive(Clone)]
struct CaseTiming {
    suite_name: String,
    case_id: String,
    status: CaseStatus,
    elapsed: Duration,
}

/// Once-resolved inputs shared by prelaunch authorization and actual execution.
struct PreparedSqlInputs {
    suite_name: String,
    sql_dir: PathBuf,
    result_dir: Option<PathBuf>,
    sql_glob: String,
    suite_catalog_override: Option<String>,
    target_db_default: String,
    verify_enabled: bool,
    query_timeout: u64,
    case_defaults: BTreeMap<String, CaseExecutionDefaults>,
    cases: Vec<SqlCase>,
    load_failures: Vec<CaseLoadFailure>,
    suite_init_hook: Option<SuiteHook>,
    suite_cleanup_hook: Option<SuiteHook>,
    peer: Option<PeerSqlInputs>,
}

/// The same suite with the names of the reference in a two-engine run.
struct PeerSqlInputs {
    cases: Vec<SqlCase>,
    case_defaults: BTreeMap<String, CaseExecutionDefaults>,
    init_hook: Option<SuiteHook>,
    cleanup_hook: Option<SuiteHook>,
}

#[derive(Clone)]
struct CaseExecutionDefaults {
    catalog: Option<String>,
    db: String,
    query_timeout: u64,
    auto_case_db: bool,
    session: suite_manifest::SuiteSessionDefaults,
    case_input: Option<suite_manifest::CaseInputRecipe>,
}

fn effective_case_defaults(
    requirements: &case_conditions::CaseRequirements,
    init_hook: Option<&SuiteHook>,
    timeout_override: Option<u64>,
) -> CaseExecutionDefaults {
    let conditions = &requirements.conditions;
    let catalog = init_hook
        .and_then(|hook| hook.catalog.clone())
        .or_else(|| conditions.default_catalog.clone());
    let db = init_hook
        .and_then(|hook| hook.db.clone())
        .or_else(|| conditions.default_db.clone())
        .unwrap_or_default();
    CaseExecutionDefaults {
        catalog,
        db,
        query_timeout: timeout_override
            .or(conditions.query_timeout_secs)
            .unwrap_or(case_conditions::DEFAULT_QUERY_TIMEOUT_SECS),
        auto_case_db: conditions.auto_case_db.unwrap_or(false),
        session: conditions.session.clone().unwrap_or_default(),
        case_input: conditions.case_input,
    }
}

/// Everything needed to run a suite: context + prepared cases + hooks.
struct PreparedSuite {
    ctx: SuiteRunContext,
    case_defaults: BTreeMap<String, CaseExecutionDefaults>,
    case_references:
        BTreeMap<String, novarocks_cluster_harness::reference_inputs::ResolvedReference>,
    cases: Vec<SqlCase>,
    load_failures: Vec<CaseLoadFailure>,
    init_hook: Option<SuiteHook>,
    cleanup_hook: Option<SuiteHook>,
    plans: BTreeMap<String, execution_plan::CasePlan>,
    /// The same suite prepared for the reference, with its own names.
    reference: Option<Box<PreparedSuite>>,
}

impl PreparedSuite {
    /// This suite and, in a two-engine run, the reference's copy of it.
    fn sides(&self) -> Vec<&PreparedSuite> {
        std::iter::once(self)
            .chain(self.reference.as_deref())
            .collect()
    }

    fn role(&self) -> &'static str {
        match self.ctx.engine {
            execution_plan::Engine::NovaRocks => "target",
            execution_plan::Engine::Trino => "reference",
        }
    }

    /// A case with the values it resolved for itself instead of its suite's.
    fn bound_case(&self, stem: &str) -> Option<(SuiteRunContext, &SqlCase)> {
        let case = self.cases.iter().find(|case| case.case_id == stem)?;
        let context = self.case_defaults.get(stem).map_or_else(
            || self.ctx.clone(),
            |options| self.ctx.for_case(options, self.case_references.get(stem)),
        );
        Some((context, case))
    }
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// @imv_equivalence_check helpers
// ---------------------------------------------------------------------------

/// Pure multiset comparison of an MV's incremental contents vs a full recompute.
/// Returns `None` when equal, or `Some(reason)` describing the mismatch.
fn imv_equivalence_failure(
    mv: &str,
    inc: &crate::types::QueryExecution,
    full: &crate::types::QueryExecution,
    epsilon: Option<f64>,
) -> Option<String> {
    results::view_reads_difference(inc, full, epsilon).map(|reason| {
        format!("@imv_equivalence_check: incremental result != full recompute for `{mv}`\n{reason}")
    })
}

// Query failure provenance is captured before a later oracle can use the
// session. Assertion/metadata errors retain their original display text.
#[derive(Debug)]
struct DomainOracleFailure {
    message: String,
    failure_origin: Option<ExecutionFailureOrigin>,
    execution: Option<Box<QueryExecution>>,
    sql: Option<String>,
    sql_outcome: Option<Box<SqlExecutionOutcome>>,
}

impl DomainOracleFailure {
    fn from_execution(
        message: String,
        execution: Option<QueryExecution>,
        sql: &str,
        outcome: SqlExecutionOutcome,
    ) -> Self {
        let failure_origin = SqlStepOutcome::failure_origin(&outcome);
        Self {
            message,
            failure_origin,
            execution: execution.map(Box::new),
            sql: Some(sql.to_string()),
            sql_outcome: Some(Box::new(outcome)),
        }
    }
}

impl From<String> for DomainOracleFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            failure_origin: None,
            execution: None,
            sql: None,
            sql_outcome: None,
        }
    }
}

impl std::fmt::Display for DomainOracleFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.message.fmt(f)
    }
}

fn execute_required_oracle_query(
    session: &mut TrinoCaseSession,
    query_timeout: u64,
    sql: &str,
) -> Result<QueryExecution, DomainOracleFailure> {
    let outcome = session.execute_query(query_timeout, sql, None);
    let (ok, execution, msg) = outcome.summary();
    if !ok {
        return Err(DomainOracleFailure::from_execution(
            format!("query failed: {sql}\n{msg}"),
            execution,
            sql,
            outcome,
        ));
    }
    execution.ok_or_else(|| format!("query returned no result: {sql}").into())
}

/// Capture the MV's current (incremental) contents, derive a full recompute by
/// running the persisted definition from `system.metadata.materialized_views`
/// directly against the base tables, and assert multiset equality of results.
/// MV is qualified by `db`. No side effects on the MV.
fn run_imv_equivalence_check(
    mv: &str,
    session: &mut crate::session::TrinoCaseSession,
    query_timeout: u64,
    db: Option<&str>,
    epsilon: Option<f64>,
    log: &mut String,
) -> Result<(), DomainOracleFailure> {
    let fqn = match db {
        Some(d) if !d.is_empty() => format!("{d}.{mv}"),
        _ => mv.to_string(),
    };
    let select = format!("SELECT * FROM {fqn}");
    let _ = writeln!(
        log,
        "    @imv_equivalence_check: capturing incremental contents of {fqn}"
    );
    let outcome = session.execute_query(query_timeout, &select, None);
    let (ok, inc, msg) = outcome.summary();
    if !ok {
        return Err(DomainOracleFailure::from_execution(
            format!("@imv_equivalence_check: incremental SELECT failed: {msg}"),
            inc,
            &select,
            outcome,
        ));
    }
    let inc = inc.ok_or_else(|| {
        "@imv_equivalence_check: incremental SELECT returned no result".to_string()
    })?;

    // Use the same catalog as the target SELECT; the standard metadata table
    // lists every catalog and cannot inherit SHOW's former session filtering.
    let catalog = session.state.catalog.as_deref().ok_or_else(|| {
        "@imv_equivalence_check: current catalog is required to read the persisted definition"
            .to_string()
    })?;
    let catalog = format!("'{}'", catalog.replace('\'', "''"));
    let metadata_sql = format!(
        "SELECT name, schema_name, definition FROM system.metadata.materialized_views WHERE catalog_name = {catalog}"
    );
    let _ = writeln!(
        log,
        "    @imv_equivalence_check: deriving full recompute via persisted definition"
    );
    let outcome = session.execute_query(query_timeout, &metadata_sql, None);
    let (ok, show_result, msg) = outcome.summary();
    if !ok {
        return Err(DomainOracleFailure::from_execution(
            format!("@imv_equivalence_check: materialized view metadata failed: {msg}"),
            show_result,
            &metadata_sql,
            outcome,
        ));
    }
    let show_result = show_result.ok_or_else(|| {
        "@imv_equivalence_check: materialized view metadata returned no result".to_string()
    })?;
    let column = |name: &str| {
        show_result
            .header
            .iter()
            .position(|h| h.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                format!("@imv_equivalence_check: materialized view metadata has no '{name}' column")
            })
    };
    let name_col = column("name")?;
    let select_text_col = column("definition")?;
    let db_col = column("schema_name")?;
    let schema = db
        .filter(|value| !value.is_empty())
        .map(|value| {
            let statement = novarocks_sql_parser::parser::parse_statement(&format!("USE {value}"))
                .map_err(|error| {
                    format!("@imv_equivalence_check: invalid database context: {error}")
                })?;
            let novarocks_sql_parser::ast::TrinoStatement::Use(context) = statement else {
                return Err(
                    "@imv_equivalence_check: database context must be one USE namespace"
                        .to_string(),
                );
            };
            Ok(context.schema.value)
        })
        .transpose()?;
    let matched: Vec<&Vec<String>> = show_result
        .rows
        .iter()
        .filter(|row| {
            let name_matches = row
                .get(name_col)
                .map(|n| n.eq_ignore_ascii_case(mv))
                .unwrap_or(false);
            if !name_matches {
                return false;
            }
            if let Some(d) = schema.as_deref() {
                row.get(db_col)
                    .map(|dbname| dbname.eq_ignore_ascii_case(d))
                    .unwrap_or(false)
            } else {
                true
            }
        })
        .collect();

    let select_sql = match matched.len() {
        0 => {
            return Err(format!(
                "@imv_equivalence_check: MV `{mv}` not found in materialized view metadata"
            )
            .into());
        }
        1 => matched[0]
            .get(select_text_col)
            .ok_or_else(|| {
                format!("@imv_equivalence_check: MV `{mv}` row has no definition value")
            })?
            .clone(),
        n => {
            return Err(format!(
                "@imv_equivalence_check: MV `{mv}` is ambiguous in materialized view metadata \
                 (qualify with a unique db); matched {n} rows"
            )
            .into());
        }
    };

    // The persisted definition is the re-parseable CREATE-MV query body.
    // The native parser re-admits it on every refresh, so it is safe to re-run.
    let outcome = session.execute_query(query_timeout, &select_sql, None);
    let (ok, full, msg) = outcome.summary();
    if !ok {
        return Err(DomainOracleFailure::from_execution(
            format!("@imv_equivalence_check: full-recompute SELECT failed: {msg}"),
            full,
            &select_sql,
            outcome,
        ));
    }
    let full = full.ok_or_else(|| {
        "@imv_equivalence_check: full-recompute SELECT returned no result".to_string()
    })?;
    match imv_equivalence_failure(&fqn, &inc, &full, epsilon) {
        Some(reason) => Err(reason.into()),
        None => {
            let _ = writeln!(log, "    @imv_equivalence_check: incremental == full ✅");
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// @imv_stateless_rebuild helpers
// ---------------------------------------------------------------------------

/// A server that can rebuild at `available` can also serve any weaker
/// (lower-fidelity) requirement, since `ImvStatelessLevel`'s derived `Ord`
/// is defined in increasing fidelity order (Baseline < Package < Provenance).
fn stateless_level_satisfies(available: ImvStatelessLevel, required: ImvStatelessLevel) -> bool {
    available >= required
}

/// Parse the `AvailableLevel` value out of the first row/column of the
/// `CALL <catalog>.system.novarocks_imv_stateless_rebuild(...)` result.
/// Matching is case-insensitive since the value crosses a wire boundary from
/// the server.
fn parse_available_stateless_level(
    exec: &crate::types::QueryExecution,
) -> Result<ImvStatelessLevel, String> {
    let raw = exec
        .rows
        .first()
        .and_then(|row| row.first())
        .ok_or_else(|| {
            "novarocks_imv_stateless_rebuild returned no AvailableLevel row".to_string()
        })?;
    match raw.to_ascii_lowercase().as_str() {
        "baseline" => Ok(ImvStatelessLevel::Baseline),
        "package" => Ok(ImvStatelessLevel::Package),
        "provenance" => Ok(ImvStatelessLevel::Provenance),
        other => Err(format!(
            "novarocks_imv_stateless_rebuild returned unknown AvailableLevel `{other}`"
        )),
    }
}

/// Trigger a stateless rebuild of `directive.mv` via the server-side
/// `novarocks_imv_stateless_rebuild` procedure and assert that (a) the
/// server's reported available fidelity level covers the requested level,
/// and (b) the MV's read face (`SELECT * FROM <fqn>`) is unchanged by the
/// rebuild — the trigger must not alter what the MV returns, only how it is
/// physically backed. MV is qualified by `db`.
fn run_imv_stateless_rebuild_check(
    directive: &ImvStatelessDirective,
    session: &mut crate::session::TrinoCaseSession,
    query_timeout: u64,
    db: Option<&str>,
    epsilon: Option<f64>,
    log: &mut String,
) -> Result<(), DomainOracleFailure> {
    // When no case db is active, `fqn` is the bare MV name and both the SELECT
    // and the `table => '<mv>'` procedure argument resolve their namespace from
    // the session's current database. A case mounting this directive must have
    // established the catalog/db (e.g. via SET CATALOG / USE) on the shared
    // session before this step, as the iceberg-ivm cases do.
    let fqn = match db {
        Some(d) if !d.is_empty() => format!("{d}.{}", directive.mv),
        _ => directive.mv.clone(),
    };
    let select = format!("SELECT * FROM {fqn}");
    let _ = writeln!(
        log,
        "    @imv_stateless_rebuild: capturing read face of {fqn} before rebuild"
    );
    let before = execute_required_oracle_query(session, query_timeout, &select)?;

    let catalog = directive.catalog.as_deref().unwrap_or("ice");
    let call = format!(
        "CALL {catalog}.system.novarocks_imv_stateless_rebuild(\"table\" => '{fqn}', level => '{}')",
        directive.level.as_sql()
    );
    let _ = writeln!(log, "    @imv_stateless_rebuild: {call}");
    let procedure_rows = execute_required_oracle_query(session, query_timeout, &call)?;
    let available = parse_available_stateless_level(&procedure_rows)?;
    if !stateless_level_satisfies(available, directive.level) {
        return Err(format!(
            "@imv_stateless_rebuild: server only supports level {:?}, required {:?}",
            available, directive.level
        )
        .into());
    }

    let after = execute_required_oracle_query(session, query_timeout, &select)?;
    if let Some(reason) = results::view_reads_difference(&before, &after, epsilon) {
        return Err(format!(
            "@imv_stateless_rebuild: SELECT result changed after lake rebuild for `{fqn}`\n{reason}"
        )
        .into());
    }
    let _ = writeln!(
        log,
        "    @imv_stateless_rebuild: {fqn} level {:?} passed ✅",
        directive.level
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// @explain_* helpers
// ---------------------------------------------------------------------------

/// Resolve the actual source child of a query or refresh EXPLAIN.
fn explain_contains_target_body(sql: &str) -> String {
    use novarocks_sql_parser::ast::TrinoStatement;
    let Ok(frames) = novarocks_sql_parser::parser::frame_statements(sql) else {
        return String::new();
    };
    let [frame] = frames.as_slice() else {
        return String::new();
    };
    let source = &sql[frame.source.start()..frame.source.end()];
    let Ok(statement) = novarocks_sql_parser::parser::parse_statement(source) else {
        return String::new();
    };
    let target = match &statement {
        TrinoStatement::Explain(value) => value.statement.as_ref(),
        TrinoStatement::ExplainAnalyze(value) => value.statement.as_ref(),
        _ => &statement,
    };
    let span = target.span();
    let mut body = source[span.start()..span.end()].to_owned();
    if let TrinoStatement::Query(query) = target {
        // A query-local detail wins over the temporary request header.
        // Retain all other local overrides and their exact source spans.
        for property in query.session_properties.iter().rev() {
            if matches!(property.name.parts.as_slice(), [name] if name.value.eq_ignore_ascii_case("novarocks_explain_detail"))
            {
                let value = property.value.span();
                body.replace_range(
                    value.start() - span.start()..value.end() - span.start(),
                    "'VERBOSE'",
                );
            }
        }
    }
    body
}

fn is_select_or_with(body: &str) -> bool {
    use novarocks_sql_parser::ast::TrinoStatement;
    matches!(
        novarocks_sql_parser::parser::parse_statement(body),
        Ok(TrinoStatement::Query(_) | TrinoStatement::RefreshMaterializedView(_))
    )
}

fn explain_matching_lines(explain_text: &str, needle: &str) -> Vec<String> {
    explain_text
        .lines()
        .filter(|line| line.contains(needle))
        .map(ToString::to_string)
        .collect()
}

/// Run the `@explain_contains` and `@explain_not_contains` assertions for a
/// step: issue EXPLAIN in VERBOSE mode on the step's SQL body and assert each
/// required/forbidden substring.
/// Returns `Ok(())` if all assertions pass, or `Err(message)` on the first failure.
fn run_explain_directive_checks(
    step: &SqlStep,
    session: &mut crate::session::TrinoCaseSession,
    query_timeout: u64,
    rewrite_contains_as_not_contains: &[String],
    log: &mut String,
) -> Result<(), String> {
    let body = explain_contains_target_body(&step.sql);
    if !is_select_or_with(&body) {
        return Err(format!(
            "@explain_contains/@explain_not_contains is only valid on SELECT / WITH statements (got: {})",
            body.split_whitespace().next().unwrap_or("(empty)")
        ));
    }
    let explain_sql = format!("EXPLAIN {body}");
    let _ = writeln!(log, "    @explain directives: running EXPLAIN VERBOSE");
    let outcome = session.execute_verbose_explain(query_timeout, &explain_sql);
    let (ok, exec, msg) = outcome.into_summary();
    if !ok {
        return Err(format!(
            "@explain directives: EXPLAIN VERBOSE failed.\n  error: {}",
            msg
        ));
    }
    let explain_text = exec.map(|e| e.text_output).unwrap_or_default();
    for needle in &step.meta.explain_contains {
        if rewrite_contains_as_not_contains
            .iter()
            .any(|value| value == needle)
        {
            if explain_text.contains(needle.as_str()) {
                return Err(format!(
                    "@explain_contains rewrite assertion failed.\\n  expected substring to be absent: {}\\n  EXPLAIN VERBOSE output:\\n{}",
                    needle, explain_text
                ));
            }
            continue;
        }
        if !explain_text.contains(needle.as_str()) {
            return Err(format!(
                "@explain_contains assertion failed.\n  expected substring: {}\n  EXPLAIN VERBOSE output:\n{}",
                needle, explain_text
            ));
        }
    }
    for needle in &step.meta.explain_not_contains {
        if explain_text.contains(needle.as_str()) {
            let matching_lines = explain_matching_lines(&explain_text, needle);
            if matching_lines.is_empty() {
                return Err(format!(
                    "@explain_not_contains assertion failed.\n  forbidden substring: {}\n  EXPLAIN VERBOSE output:\n{}",
                    needle, explain_text
                ));
            } else {
                return Err(format!(
                    "@explain_not_contains assertion failed.\n  forbidden substring: {}\n  matching line(s):\n{}",
                    needle,
                    matching_lines.join("\n")
                ));
            }
        }
    }
    Ok(())
}

fn run_be_log_directives_for_successful_step(
    step: &SqlStep,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    snapshot: &be_log_directive::BeLogSnapshot,
    log: &mut String,
) -> Result<(), String> {
    match cluster_owner.lock() {
        Ok(cluster_owner) => be_log_directive::run(step, cluster_owner.as_ref(), snapshot, log)
            .map_err(|error| format!("BE log directive failed: {error:#}")),
        Err(_) => Err("server handle mutex is poisoned".to_string()),
    }
}

struct LifecycleStatementObservationGuard {
    cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    observation: novarocks_cluster_harness::QueryLifecycleStatementObservation,
    drained: bool,
}

impl LifecycleStatementObservationGuard {
    fn drain(&mut self) -> Result<()> {
        self.cluster_owner
            .lock()
            .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?
            .drain_query_lifecycle_statement_observation(&self.observation)?;
        self.drained = true;
        Ok(())
    }
}

impl Drop for LifecycleStatementObservationGuard {
    fn drop(&mut self) {
        if self.drained {
            return;
        }
        match self.cluster_owner.lock() {
            Ok(mut server) => {
                if let Err(error) =
                    server.drain_query_lifecycle_statement_observation(&self.observation)
                {
                    eprintln!("failed to drain statement lifecycle observation: {error:#}");
                }
            }
            Err(_) => eprintln!(
                "server handle mutex is poisoned while draining statement lifecycle observation"
            ),
        }
    }
}

fn await_lifecycle_statement_observation(
    guard: &LifecycleStatementObservationGuard,
    deadline: Instant,
) -> Result<novarocks_cluster_harness::QueryLifecycleStructuredSnapshot> {
    guard
        .cluster_owner
        .lock()
        .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?
        .await_query_lifecycle_statement_observation(&guard.observation, true, deadline)
}

fn runtime_filter_details(
    rollup: &novarocks_cluster_harness::RuntimeFilterTerminalRollup,
) -> Result<Vec<&novarocks_cluster_harness::RuntimeFilterParticipantTerminalDetails>> {
    let novarocks_cluster_harness::RuntimeFilterTerminalRollup::Available { participants, .. } =
        rollup
    else {
        bail!("runtime-filter terminal facts are unavailable: {rollup:?}");
    };
    participants
        .iter()
        .map(|participant| {
            match &participant.telemetry {
            novarocks_cluster_harness::RuntimeFilterParticipantTerminalTelemetryValue::Available(
                details,
            ) => Ok(details),
            novarocks_cluster_harness::RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(
                unavailable,
            ) => bail!(
                "runtime-filter participant telemetry is unavailable for {:?}: {unavailable:?}",
                participant.participant
            ),
        }
        })
        .collect()
}

fn runtime_filter_total_value(
    totals: &novarocks_cluster_harness::RuntimeFilterTerminalTotals,
    metric: RuntimeFilterTotalMetric,
) -> u64 {
    match metric {
        RuntimeFilterTotalMetric::ChannelCount => totals.channels.count,
        RuntimeFilterTotalMetric::ChannelCompletedCount => totals.channels.completed_count,
        RuntimeFilterTotalMetric::ProducerStreamCount => totals.producer_streams.count,
        RuntimeFilterTotalMetric::ProducerAcceptedCount => totals.producer_streams.accepted_count,
        RuntimeFilterTotalMetric::TransportRouteCount => totals.transport_routes.count,
        RuntimeFilterTotalMetric::TransportSentCount => totals.transport_routes.sent_count,
        RuntimeFilterTotalMetric::TransportAckedCount => totals.transport_routes.acked_count,
        RuntimeFilterTotalMetric::ConsumerCount => totals.consumers.count,
        RuntimeFilterTotalMetric::ConsumerRowEvaluations => totals.consumers.row_evaluations,
        RuntimeFilterTotalMetric::ConsumerInputRows => totals.consumers.input_rows,
        RuntimeFilterTotalMetric::ConsumerOutputRows => totals.consumers.output_rows,
    }
}

fn verify_runtime_filter_structured_assertion(
    assertion: &QueryLifecycleStructuredAssertion,
    after: &novarocks_cluster_harness::QueryLifecycleStructuredSnapshot,
) -> Result<()> {
    let has_runtime_filter_assertion = assertion.runtime_filter_availability.is_some()
        || !assertion.runtime_filter_details.is_empty()
        || !assertion.runtime_filter_totals_at_least.is_empty();
    if !has_runtime_filter_assertion {
        return Ok(());
    }

    if let Some(expected_availability) = assertion.runtime_filter_availability.as_ref()
        && !matches!(
            after.runtime_filter,
            novarocks_cluster_harness::RuntimeFilterTerminalRollup::Available { .. }
        )
    {
        bail!(
            "runtime-filter availability mismatch: expected {}, actual {:?}, execution_id={:?}",
            expected_availability.as_str(),
            after.runtime_filter,
            after.execution_id
        );
    }

    let details = runtime_filter_details(&after.runtime_filter)?;
    for expected in &assertion.runtime_filter_details {
        let present = match expected {
            RuntimeFilterDetailExpectation::CompletedChannel => details.iter().any(|details| {
                details.channels.iter().any(|channel| {
                    channel.terminal_state
                        == novarocks_cluster_harness::RuntimeFilterChannelTerminalState::Completed
                })
            }),
            RuntimeFilterDetailExpectation::AcceptedProducer => details.iter().any(|details| {
                details
                    .producer_streams
                    .iter()
                    .any(|producer| producer.accepted_count > 0)
            }),
            RuntimeFilterDetailExpectation::SentAckedTransport => details.iter().any(|details| {
                details
                    .transport_routes
                    .iter()
                    .any(|transport| transport.sent_count > 0 && transport.acked_count > 0)
            }),
            RuntimeFilterDetailExpectation::DeliveredConsumer => details.iter().any(|details| {
                details
                    .consumers
                    .iter()
                    .any(|consumer| consumer.latest_delivered_logical_version.is_some())
            }),
            RuntimeFilterDetailExpectation::DeliveredAppliedConsumer => {
                details.iter().any(|details| {
                    details.consumers.iter().any(|consumer| {
                        consumer.latest_delivered_logical_version.is_some()
                            && consumer.latest_applied_logical_version.is_some()
                    })
                })
            }
        };
        if !present {
            bail!(
                "runtime-filter detail assertion failed: expected {} in execution_id={:?}, actual {:?}",
                expected.as_str(),
                after.execution_id,
                after.runtime_filter
            );
        }
    }

    if !assertion.runtime_filter_totals_at_least.is_empty() {
        let novarocks_cluster_harness::RuntimeFilterTerminalRollup::Available { totals, .. } =
            &after.runtime_filter
        else {
            bail!(
                "runtime-filter totals are unavailable: {:?}",
                after.runtime_filter
            );
        };
        let novarocks_cluster_harness::RuntimeFilterTerminalTotalsTelemetry::Available(totals) =
            totals
        else {
            bail!("runtime-filter totals are unavailable: {totals:?}");
        };
        for expected in &assertion.runtime_filter_totals_at_least {
            let actual = runtime_filter_total_value(totals, expected.metric);
            if actual < expected.value {
                bail!(
                    "runtime-filter total assertion failed: expected {} >= {}, actual {} (execution_id={:?})",
                    expected.metric.as_str(),
                    expected.value,
                    actual,
                    after.execution_id
                );
            }
        }
    }
    Ok(())
}

fn verify_lifecycle_structured_assertion(
    meta: &QueryMeta,
    after: &novarocks_cluster_harness::QueryLifecycleStructuredSnapshot,
) -> Result<()> {
    let Some(assertion) = meta.query_lifecycle_structured_assertion.as_ref() else {
        return Ok(());
    };
    verify_runtime_filter_structured_assertion(assertion, after)?;
    Ok(())
}

// The failure author travels with this exact invocation, including across
// temporary sessions and joined actors. Diagnostic text grants no provenance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExecutionFailureOrigin {
    Statement,
    // A single typed transport failure from this exact session invocation.
    // It remains infrastructure until a specific completed control owner accepts it.
    Transport,
    Infrastructure,
    InjectedCoordinatorDisconnect,
    ShellCommand,
}

fn execution_failure_is_infrastructure(origin: Option<ExecutionFailureOrigin>) -> bool {
    matches!(
        origin,
        Some(ExecutionFailureOrigin::Infrastructure | ExecutionFailureOrigin::Transport)
    )
}

type RawExecution = (bool, Option<QueryExecution>, String);

struct SqlStepOutcome(
    bool,
    Option<QueryExecution>,
    String,
    Option<ExecutionFailureOrigin>,
    Option<SqlExecutionOutcome>,
);

impl SqlStepOutcome {
    fn failure_origin(raw: &SqlExecutionOutcome) -> Option<ExecutionFailureOrigin> {
        (!raw.0).then_some(if raw.failure_is_statement() {
            ExecutionFailureOrigin::Statement
        } else if raw.failure_is_only_transport() {
            ExecutionFailureOrigin::Transport
        } else {
            ExecutionFailureOrigin::Infrastructure
        })
    }

    fn from_session(raw: SqlExecutionOutcome) -> Self {
        let origin = Self::failure_origin(&raw);
        let (ok, execution, message) = raw.summary();
        Self(ok, execution, message, origin, Some(raw))
    }

    fn infrastructure(raw: RawExecution) -> Self {
        debug_assert!(!raw.0);
        Self(
            raw.0,
            raw.1,
            raw.2,
            Some(ExecutionFailureOrigin::Infrastructure),
            None,
        )
    }

    fn control_success(raw: RawExecution) -> Self {
        debug_assert!(raw.0);
        Self(raw.0, raw.1, raw.2, None, None)
    }

    fn from_shell(raw: RawExecution) -> Self {
        let origin = (!raw.0).then_some(if raw.1.as_ref().is_some_and(|execution| {
            matches!(execution.shell_result.as_ref(), Some(golden::Block::Shell { exit, .. }) if exit != "0")
        }) {
            ExecutionFailureOrigin::ShellCommand
        } else {
            ExecutionFailureOrigin::Infrastructure
        });
        // A real command failure is not a remote-writer exit proof. The shell
        // owner keeps its existing fixture_writers_settled policy independently.
        Self(raw.0, raw.1, raw.2, origin, None)
    }
}

fn execute_target_query_with_fault(
    meta: &QueryMeta,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    session: &mut TrinoCaseSession,
    query_timeout: u64,
    sql: &str,
    db: Option<&str>,
    fault_deadline: Option<Instant>,
) -> SqlStepOutcome {
    execute_target_query_with_selected_control(
        meta,
        cluster_owner,
        session,
        query_timeout,
        sql,
        db,
        fault_deadline,
        None,
        &mut native_fault::StepLifecycle::default(),
    )
}

fn execute_target_query_with_selected_control(
    meta: &QueryMeta,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    session: &mut TrinoCaseSession,
    query_timeout: u64,
    sql: &str,
    db: Option<&str>,
    fault_deadline: Option<Instant>,
    selected: Option<(&control_plan::StepControl, usize, Instant)>,
    lifecycle: &mut native_fault::StepLifecycle,
) -> SqlStepOutcome {
    session.set_operation_deadline(fault_deadline);
    let cancel_slot = session.cancel_slot();
    let query_timeout = bounded_fault_query_timeout(query_timeout, fault_deadline);
    let mut transport_failure = false;
    let mut original_outcome = None;
    let fault_result = fault_injection::execute_with_post_fragment_start_fault(
        meta,
        cluster_owner,
        Some(cancel_slot.clone()),
        fault_deadline,
        || {
            let result = session.execute_query_with_before_execute(
                query_timeout,
                sql,
                db,
                meta.expect_trino_error.as_ref(),
                !fault_injection::has_client_query_cancellation(meta)
                    && meta.expect_trino_error.is_none(),
                |transient, statement_index, client_query_id, submitted, _cancel| {
                    let Some((control, outer, deadline)) = selected else {
                        return Ok(());
                    };
                    let target = control
                        .submissions
                        .iter()
                        .find(|target| {
                            target.outer_attempt == outer
                                && target.transient_attempt == transient
                                && target.statement_index == statement_index
                        })
                        .context("actual SQL submission has no frozen control target")?;
                    target.validate_sql(submitted)?;
                    lifecycle.before_submission(target)?;
                    if control.needs_nomination {
                        let observation = cluster_owner
                            .lock()
                            .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?
                            .arm_selected_statement_observation_for_client_query(
                                &target.run_token,
                                client_query_id,
                                submitted,
                                deadline,
                            )?;
                        lifecycle.observation = Some(LifecycleStatementObservationGuard {
                            cluster_owner: Arc::clone(cluster_owner),
                            observation,
                            drained: false,
                        });
                    }
                    Ok(())
                },
            );
            original_outcome = Some(result.clone());
            let result = SqlStepOutcome::from_session(result);
            transport_failure = !result.0 && result.3 == Some(ExecutionFailureOrigin::Transport);
            if fault_injection::has_fault(meta) && !result.0 {
                eprintln!(
                    "target query before fault verification failed: {}",
                    result.2
                );
            }
            result
        },
    );
    let fault_completed = fault_result.is_ok();
    let mut result = fault_result.unwrap_or_else(|error| {
        let mut failed = SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner fault injection): {error:#}"),
        ));
        failed.4 = original_outcome;
        failed
    });
    session.set_operation_deadline(None);
    if meta.kill_fe_after_mv_known_committed || meta.kill_fe_after_be_log_contains.is_some() {
        if fault_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                fault_timeout_diagnostics(
                    cluster_owner,
                    "runner FE restart reconnect: shared lifecycle deadline expired",
                ),
            ));
        }
        if let Err(error) = session.reconnect() {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                fault_timeout_diagnostics(
                    cluster_owner,
                    &format!("runner FE restart reconnect failed: {error:#}"),
                ),
            ));
        }
        if fault_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                fault_timeout_diagnostics(
                    cluster_owner,
                    "runner FE restart reconnect exceeded shared lifecycle deadline",
                ),
            ));
        }
    }
    if fault_completed
        && transport_failure
        && (meta.kill_fe_after_mv_known_committed || meta.kill_fe_after_be_log_contains.is_some())
    {
        // Only this invocation's completed fault owner and typed transport
        // failure authorize the injected disconnect. Neither a configured
        // directive nor a diagnostic string can grant this provenance.
        result.3 = Some(ExecutionFailureOrigin::InjectedCoordinatorDisconnect);
    }
    result
}

// These borrows preserve the original case/session and joined actor owners.
// Ordinary recording retains its generic execution path; migration uses the
// same acceptance dispatch as verification without changing authoring mode.
struct CaseStepDispatch<'a> {
    ctx: &'a SuiteRunContext,
    case: &'a SqlCase,
    evidence: &'a mut results_record::CaseEvidence,
    step: &'a SqlStep,
    case_target_conn: &'a ConnectionConfig,
    target_session: &'a mut TrinoCaseSession,
    publication_service_hold: &'a mut Option<publication_service::Hold>,
    publication_catalog_fault_guard: &'a mut Option<publication_catalog::FixtureFaultGuard>,
    step_deadline: Instant,
    fault_deadline: Option<Instant>,
    selected_control: Option<(&'a control_plan::StepControl, usize, Instant)>,
    lifecycle: &'a mut native_fault::StepLifecycle,
    log: &'a mut String,
}

// This exact helper's original joined query is diagnostic data only. A
// completed FE control returns its original empty execution, never this partial.
fn retain_publication_kill_query(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    step: &SqlStep,
    query: Option<&SqlStepOutcome>,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> Result<(), String> {
    let mut artifact = None;
    let mut artifact_error = None;
    if let Some(SqlStepOutcome(ok, Some(execution), _, _, _)) = query {
        let retained = if *ok {
            ctx.failure_artifacts.persist_case_actual_result(
                &ctx.suite_name,
                &case.case_id,
                step.query_number,
                execution,
            )
        } else {
            ctx.failure_artifacts.persist_case_partial_result(
                &ctx.suite_name,
                &case.case_id,
                step.query_number,
                execution,
            )
        };
        match retained {
            Ok(path) => {
                evidence.artifacts.push(path.clone());
                artifact = Some(path);
            }
            Err(error) => {
                let reason = format!("retain original publication-kill query: {error:#}");
                let _ = writeln!(log, "    {reason}");
                artifact_error = Some(reason);
            }
        }
    }
    evidence.diagnostics.push(serde_json::json!({
        "step":step.query_number,
        "kind":"publication_kill_query_diagnostic",
        "retained":artifact_error.is_none(),
        "details":{
        "original_query_observed":query.is_some(),
        "original_query_ok":query.map(|q| q.0),
        "original_sql_outcome":query.and_then(|q| q.4.as_ref()).map(SqlExecutionOutcome::evidence),
        "original_failure_origin":query.and_then(|q| q.3).map(|origin| match origin {
            ExecutionFailureOrigin::Transport => "transport",
            ExecutionFailureOrigin::Infrastructure => "infrastructure",
            ExecutionFailureOrigin::Statement => "statement",
            ExecutionFailureOrigin::InjectedCoordinatorDisconnect => "injected_coordinator_disconnect",
            ExecutionFailureOrigin::ShellCommand => "shell_command",
        }),
        "original_transport_only":query.is_some_and(|q| q.3 == Some(ExecutionFailureOrigin::Transport)),
        "original_error":query.map(|q| q.2.as_str()),
        "has_original_execution":query.is_some_and(|q| q.1.is_some()),
        "execution_artifact":artifact,
        "artifact_error":artifact_error,
        "diagnostic_only":true,
        "authorized_as_complete_R_old_input":false,
        },
    }));
    artifact_error.map_or(Ok(()), Err)
}

fn publication_execution_mode(mode: Mode, convert_legacy: bool) -> bool {
    mode == Mode::Verify || (mode == Mode::Record && convert_legacy)
}

fn execute_case_step(request: CaseStepDispatch<'_>) -> SqlStepOutcome {
    let CaseStepDispatch {
        ctx,
        case,
        evidence,
        step,
        case_target_conn,
        target_session,
        publication_service_hold,
        publication_catalog_fault_guard,
        step_deadline,
        fault_deadline,
        selected_control,
        lifecycle,
        log,
    } = request;
    let publication_execution = publication_execution_mode(ctx.mode, ctx.convert_legacy);
    let step_guard = || {
        target_session
            .namespace_guard()
            .map(|guard| guard.for_cleanup(step_deadline))
            .unwrap_or_else(|| ctx.namespace_guard(case_target_conn, step.meta.cleanup))
    };
    if shell::is_shell_step(&step.sql) {
        ctx.execute_shell(&step.sql, Some(step_deadline), step.meta.cleanup)
    } else if publication_execution && let Some(hold) = publication_service_hold.as_mut() {
        let Some(concurrent_shell) = step.meta.publication_catalog_concurrent_shell.as_deref()
        else {
            unreachable!("validated service hold requires a companion shell");
        };
        let request = InflightPublicationServiceShell {
            writer_exit: Arc::clone(&ctx.fixture_writers_settled),
            namespace_guard: step_guard(),
            shell_environment: ctx.shell_environment.clone(),
            meta: &step.meta,
            cluster_owner: &ctx.cluster_owner,
            session_config: case_target_conn.clone(),
            session_defaults: ctx.session_defaults.clone(),
            convert_legacy: ctx.convert_legacy,
            original_deadline: Some(step_deadline),
            complete_deadline: step_deadline + Duration::from_secs(10),
            query_timeout: ctx.query_timeout,
            sql: step.sql.clone(),
            db: step.meta.db.clone(),
            hold,
            shell: concurrent_shell,
            log,
        };
        match step.meta.publication_service_hold.as_ref().unwrap().actor {
            PublicationServiceActor::Sql => {
                execute_target_query_with_inflight_publication_service_shell(request)
            }
            PublicationServiceActor::Shell => {
                execute_target_query_while_publication_service_holds_shell(request)
            }
        }
    } else if publication_execution
        && step
            .meta
            .publication_catalog_fault
            .is_some_and(|directive| directive.fault.requires_concurrent_shell())
    {
        let Some(fault_guard) = publication_catalog_fault_guard.as_mut() else {
            unreachable!("concurrent shell requires an armed fixture guard");
        };
        let Some(concurrent_shell) = step.meta.publication_catalog_concurrent_shell.as_deref()
        else {
            unreachable!("validated concurrent shell directive is missing");
        };
        execute_target_query_with_inflight_publication_concurrent_shell(
            InflightPublicationConcurrentShell {
                writer_exit: Arc::clone(&ctx.fixture_writers_settled),
                namespace_guard: step_guard(),
                shell_environment: ctx.shell_environment.clone(),
                meta: &step.meta,
                cluster_owner: &ctx.cluster_owner,
                session_config: case_target_conn.clone(),
                session_defaults: ctx.session_defaults.clone(),
                convert_legacy: ctx.convert_legacy,
                original_deadline: Some(step_deadline),
                query_timeout: ctx.query_timeout,
                sql: step.sql.clone(),
                db: step.meta.db.clone(),
                fault_guard,
                fault_deadline,
                shell: concurrent_shell,
                log,
            },
        )
    } else if publication_execution
        && step
            .meta
            .publication_catalog_fault
            .is_some_and(|directive| directive.fault.requires_inflight_coordinator_kill())
    {
        let Some(fault_guard) = publication_catalog_fault_guard.as_mut() else {
            unreachable!("in-flight publication kill requires an armed fixture guard");
        };
        let mut original_query = None;
        let outcome = execute_target_query_with_inflight_publication_coordinator_kill(
            InflightPublicationCoordinatorKill {
                namespace_guard: step_guard(),
                meta: &step.meta,
                cluster_owner: &ctx.cluster_owner,
                session_config: case_target_conn.clone(),
                session_defaults: ctx.session_defaults.clone(),
                convert_legacy: ctx.convert_legacy,
                original_deadline: Some(step_deadline),
                session_to_reconnect: target_session,
                original_query: &mut original_query,
                query_timeout: ctx.query_timeout,
                sql: step.sql.clone(),
                db: step.meta.db.clone(),
                fault_guard,
                fault_deadline,
                log,
            },
        );
        if let Err(error) =
            retain_publication_kill_query(ctx, case, step, original_query.as_ref(), evidence, log)
        {
            return SqlStepOutcome::infrastructure((
                false,
                original_query.and_then(|query| query.1),
                format!(
                    "FAIL (runner publication query diagnostics): {error}; control: {}",
                    outcome.2
                ),
            ));
        }
        outcome
    } else {
        execute_target_query_with_selected_control(
            &step.meta,
            &ctx.cluster_owner,
            target_session,
            ctx.query_timeout,
            &step.sql,
            step.meta.db.as_deref(),
            fault_deadline,
            selected_control,
            lifecycle,
        )
    }
}

struct InflightPublicationCoordinatorKill<'a> {
    namespace_guard: namespace_guard::NamespaceGuard,
    meta: &'a QueryMeta,
    cluster_owner: &'a Arc<Mutex<Box<dyn TestClusterOwner>>>,
    session_config: ConnectionConfig,
    session_defaults: suite_manifest::SuiteSessionDefaults,
    convert_legacy: bool,
    original_deadline: Option<Instant>,
    session_to_reconnect: &'a mut TrinoCaseSession,
    query_timeout: u64,
    sql: String,
    db: Option<String>,
    fault_guard: &'a mut publication_catalog::FixtureFaultGuard,
    fault_deadline: Option<Instant>,
    log: &'a mut String,
    original_query: &'a mut Option<SqlStepOutcome>,
}

struct InflightPublicationConcurrentShell<'a> {
    namespace_guard: namespace_guard::NamespaceGuard,
    shell_environment: HashMap<String, String>,
    writer_exit: Arc<AtomicBool>,
    meta: &'a QueryMeta,
    cluster_owner: &'a Arc<Mutex<Box<dyn TestClusterOwner>>>,
    session_config: ConnectionConfig,
    session_defaults: suite_manifest::SuiteSessionDefaults,
    convert_legacy: bool,
    original_deadline: Option<Instant>,
    query_timeout: u64,
    sql: String,
    db: Option<String>,
    fault_guard: &'a mut publication_catalog::FixtureFaultGuard,
    fault_deadline: Option<Instant>,
    shell: &'a str,
    log: &'a mut String,
}

struct InflightPublicationServiceShell<'a> {
    namespace_guard: namespace_guard::NamespaceGuard,
    shell_environment: HashMap<String, String>,
    writer_exit: Arc<AtomicBool>,
    meta: &'a QueryMeta,
    cluster_owner: &'a Arc<Mutex<Box<dyn TestClusterOwner>>>,
    session_config: ConnectionConfig,
    session_defaults: suite_manifest::SuiteSessionDefaults,
    convert_legacy: bool,
    original_deadline: Option<Instant>,
    complete_deadline: Instant,
    query_timeout: u64,
    sql: String,
    db: Option<String>,
    hold: &'a mut publication_service::Hold,
    shell: &'a str,
    log: &'a mut String,
}

fn execute_target_query_with_inflight_publication_service_shell(
    request: InflightPublicationServiceShell<'_>,
) -> SqlStepOutcome {
    let InflightPublicationServiceShell {
        namespace_guard,
        shell_environment,
        writer_exit,
        meta,
        cluster_owner,
        session_config,
        session_defaults,
        convert_legacy,
        original_deadline,
        complete_deadline: _,
        query_timeout,
        sql,
        db,
        hold,
        shell,
        log,
    } = request;
    let action_deadline = Instant::now() + Duration::from_secs(query_timeout.saturating_add(10));
    let deadline =
        original_deadline.map_or(action_deadline, |original| original.min(action_deadline));
    let thread_meta = meta.clone();
    let thread_server = Arc::clone(cluster_owner);
    let query_thread =
        std::thread::spawn(move || {
            match TrinoCaseSession::new_with_session_defaults(
                &session_config,
                Some(deadline),
                &session_defaults,
            ) {
                Ok(mut session) => {
                    session.set_conversion_mode(convert_legacy);
                    session.set_namespace_guard(namespace_guard);
                    execute_target_query_with_fault(
                        &thread_meta,
                        &thread_server,
                        &mut session,
                        query_timeout,
                        &sql,
                        db.as_deref(),
                        Some(deadline),
                    )
                }
                Err(error) => SqlStepOutcome::infrastructure((
                    false,
                    None,
                    format!("FAIL (runner service hold): open query session: {error:#}"),
                )),
            }
        });
    if let Err(error) = hold.wait_until_held(deadline) {
        let _ = hold.release();
        let primary = match query_thread.join() {
            Ok(SqlStepOutcome(_, _, message, _, _)) => message,
            Err(_) => "query thread panicked".to_string(),
        };
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner service hold): {error:#}; primary query: {primary}"),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_service_hold post-requirements boundary reached"
    );
    let ((companion_ok, _, companion_error), exited) =
        shell::execute_shell_step_with_inputs_and_group_observation(
            &format!("shell: {shell}"),
            deadline,
            deadline + Duration::from_secs(10),
            &shell_environment,
            None,
        );
    if !exited {
        writer_exit.store(false, Ordering::Release);
    }
    if !companion_ok {
        let _ = hold.release();
        let _ = query_thread.join();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner service hold companion): {companion_error}"),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_concurrent_shell completed before release"
    );
    if let Err(error) = hold.release() {
        let retry = hold.release();
        let actual_exit = query_thread.join().is_ok();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner service hold release): {error:#}; release_retry={retry:?}; query_actor_joined={actual_exit}"
            ),
        ));
    }
    let result = match query_thread.join() {
        Ok(result) => result,
        Err(_) => {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                "FAIL (runner service hold): query thread panicked".into(),
            ));
        }
    };
    match hold.verify_original_commit_conflicted() {
        Ok(evidence) => {
            let _ = writeln!(
                log,
                "    @publication_service_hold original commit conflict PASS {evidence}"
            );
            result
        }
        Err(error) => SqlStepOutcome::infrastructure((
            false,
            result.1,
            format!("FAIL (runner service hold trace): {error:#}"),
        )),
    }
}

fn execute_target_query_while_publication_service_holds_shell(
    request: InflightPublicationServiceShell<'_>,
) -> SqlStepOutcome {
    let InflightPublicationServiceShell {
        namespace_guard,
        shell_environment,
        writer_exit,
        meta,
        cluster_owner,
        session_config,
        session_defaults,
        convert_legacy,
        original_deadline,
        complete_deadline,
        query_timeout,
        sql,
        db,
        hold,
        shell,
        log,
    } = request;
    let action_deadline = Instant::now() + Duration::from_secs(query_timeout.saturating_add(10));
    let deadline =
        original_deadline.map_or(action_deadline, |original| original.min(action_deadline));
    let shell = format!("shell: {shell}");
    let shell_thread = std::thread::spawn(move || {
        shell::execute_shell_step_with_inputs_and_group_observation(
            &shell,
            deadline,
            complete_deadline,
            &shell_environment,
            None,
        )
    });
    if let Err(error) = hold.wait_until_held(deadline) {
        writer_exit.store(false, Ordering::Release);
        let _ = hold.release();
        let _ = shell_thread.join();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner service hold): external request did not reach hold: {error:#}"),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_service_hold external request reached post-requirements boundary"
    );
    let query_result = match TrinoCaseSession::new_with_session_defaults(
        &session_config,
        Some(deadline),
        &session_defaults,
    ) {
        Ok(mut session) => {
            session.set_conversion_mode(convert_legacy);
            session.set_namespace_guard(namespace_guard);
            execute_target_query_with_fault(
                meta,
                cluster_owner,
                &mut session,
                query_timeout,
                &sql,
                db.as_deref(),
                Some(deadline),
            )
        }
        Err(error) => SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner service hold): open query session: {error:#}"),
        )),
    };
    if let Err(error) = hold.release() {
        writer_exit.store(false, Ordering::Release);
        let retry = hold.release();
        let actual_exit = shell_thread.join().is_ok();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner service hold release): {error:#}; release_retry={retry:?}; shell_actor_joined={actual_exit}"
            ),
        ));
    }
    let shell_result = shell_thread.join();
    // This exact Hold owns the companion request. Always observe its delegate
    // outcome and actual method exit, even if the shell's 409 assertion failed.
    let remote_exit = hold.wait_for_original_exit(deadline);
    let ((shell_ok, _, shell_error), local_group_exit) = match shell_result {
        Ok(result) => result,
        Err(_) => {
            writer_exit.store(false, Ordering::Release);
            return SqlStepOutcome::infrastructure((
                false,
                None,
                "FAIL (runner service hold): external request thread panicked".into(),
            ));
        }
    };
    if !local_group_exit || remote_exit.is_err() {
        writer_exit.store(false, Ordering::Release);
    }
    let _ = writeln!(
        log,
        "    @publication_service_hold original local_group_exit={local_group_exit} remote_exit={remote_exit:?}"
    );
    if !shell_ok {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner service hold companion): {shell_error}; primary query: {}",
                query_result.2
            ),
        ));
    }
    if !local_group_exit || remote_exit.is_err() {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner service hold actual exit): local_group_exit={local_group_exit}; remote_exit={remote_exit:?}"
            ),
        ));
    }
    match hold.verify_original_commit_conflicted() {
        Ok(evidence) => {
            let _ = writeln!(
                log,
                "    @publication_service_hold frozen external conflict PASS {evidence}"
            );
            query_result
        }
        Err(error) => SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner service hold trace): {error:#}"),
        )),
    }
}

fn execute_target_query_with_inflight_publication_concurrent_shell(
    request: InflightPublicationConcurrentShell<'_>,
) -> SqlStepOutcome {
    let InflightPublicationConcurrentShell {
        namespace_guard,
        shell_environment,
        writer_exit,
        meta,
        cluster_owner,
        session_config,
        session_defaults,
        convert_legacy,
        original_deadline,
        query_timeout,
        sql,
        db,
        fault_guard,
        fault_deadline,
        shell,
        log,
    } = request;
    let action_deadline = fault_deadline
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(query_timeout.saturating_add(10)));
    let deadline =
        original_deadline.map_or(action_deadline, |original| original.min(action_deadline));
    let thread_meta = meta.clone();
    let thread_server = Arc::clone(cluster_owner);
    let query_timeout = bounded_fault_query_timeout(query_timeout, Some(deadline));
    let query_thread =
        std::thread::spawn(move || {
            match TrinoCaseSession::new_with_session_defaults(
                &session_config,
                Some(deadline),
                &session_defaults,
            ) {
                Ok(mut session) => {
                    session.set_conversion_mode(convert_legacy);
                    session.set_namespace_guard(namespace_guard);
                    execute_target_query_with_fault(
                        &thread_meta,
                        &thread_server,
                        &mut session,
                        query_timeout,
                        &sql,
                        db.as_deref(),
                        Some(deadline),
                    )
                }
                Err(error) => SqlStepOutcome::infrastructure((
                    false,
                    None,
                    format!("FAIL (runner publication hold): open query session: {error:#}"),
                )),
            }
        });

    if let Err(error) = fault_guard.wait_until_entered(deadline) {
        let _ = fault_guard.release();
        let primary = match query_thread.join() {
            Ok(SqlStepOutcome(_, _, message, _, _)) => format!("; primary query: {message}"),
            Err(_) => "; primary query thread panicked".to_string(),
        };
        return SqlStepOutcome::infrastructure((
            false,
            None,
            fault_timeout_diagnostics(
                cluster_owner,
                &format!("publication before-dispatch hold was not observed: {error:#}{primary}"),
            ),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_fault before-dispatch hold reached"
    );

    let ((companion_ok, _, companion_error), exited) =
        shell::execute_shell_step_with_inputs_and_group_observation(
            &format!("shell: {shell}"),
            deadline,
            deadline + Duration::from_secs(10),
            &shell_environment,
            None,
        );
    if !exited {
        writer_exit.store(false, Ordering::Release);
    }
    if !companion_ok {
        let _ = fault_guard.release();
        let _ = query_thread.join();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!("FAIL (runner concurrent publication shell): {companion_error}"),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_concurrent_shell completed before release"
    );
    if let Err(error) = fault_guard.release() {
        // The query socket retains its original deadline. Keep ownership and
        // join its actual exit even if the control acknowledgement was lost.
        let retry = fault_guard.release();
        let actual_exit = query_thread.join().is_ok();
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner publication hold): release before-dispatch hold: {error:#}; release_retry={retry:?}; query_actor_joined={actual_exit}"
            ),
        ));
    }
    match query_thread.join() {
        Ok(result) => result,
        Err(_) => SqlStepOutcome::infrastructure((
            false,
            None,
            "FAIL (runner publication hold): query thread panicked".to_string(),
        )),
    }
}

fn execute_target_query_with_inflight_publication_coordinator_kill(
    request: InflightPublicationCoordinatorKill<'_>,
) -> SqlStepOutcome {
    let InflightPublicationCoordinatorKill {
        namespace_guard,
        meta,
        cluster_owner,
        session_config,
        session_defaults,
        convert_legacy,
        original_deadline,
        session_to_reconnect,
        query_timeout,
        sql,
        db,
        fault_guard,
        fault_deadline,
        log,
        original_query,
    } = request;
    let action_deadline = fault_deadline
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(query_timeout.saturating_add(10)));
    let deadline =
        original_deadline.map_or(action_deadline, |original| original.min(action_deadline));
    let be_count = match cluster_owner.lock() {
        Ok(server) => server.be_count(),
        Err(_) => {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                "FAIL (runner publication hold): server handle mutex is poisoned".to_string(),
            ));
        }
    };
    if be_count == 0 {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            "FAIL (runner publication hold): requires a runner-owned cross-process coordinator"
                .to_string(),
        ));
    }

    let thread_meta = meta.clone();
    let thread_server = Arc::clone(cluster_owner);
    let query_timeout = bounded_fault_query_timeout(query_timeout, Some(deadline));
    let query_thread =
        std::thread::spawn(move || {
            match TrinoCaseSession::new_with_session_defaults(
                &session_config,
                Some(deadline),
                &session_defaults,
            ) {
                Ok(mut session) => {
                    session.set_conversion_mode(convert_legacy);
                    session.set_namespace_guard(namespace_guard);
                    execute_target_query_with_fault(
                        &thread_meta,
                        &thread_server,
                        &mut session,
                        query_timeout,
                        &sql,
                        db.as_deref(),
                        Some(deadline),
                    )
                }
                Err(error) => SqlStepOutcome::infrastructure((
                    false,
                    None,
                    format!("FAIL (runner publication hold): open query session: {error:#}"),
                )),
            }
        });

    if let Err(error) = fault_guard.wait_until_downstream_successful_hold(deadline) {
        let _ = fault_guard.release();
        if let Ok(result) = query_thread.join() {
            *original_query = Some(result);
        }
        return SqlStepOutcome::infrastructure((
            false,
            None,
            fault_timeout_diagnostics(
                cluster_owner,
                &format!("publication downstream-successful hold was not observed: {error:#}"),
            ),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_fault downstream-successful hold reached"
    );

    let restart_result = cluster_owner
        .lock()
        .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))
        .and_then(|mut server| {
            server
                .kill_fe()
                .context("kill coordinator during publication response hold")?;
            server
                .restart_fe_until(deadline)
                .context("restart coordinator after in-flight publication kill")
        });
    if let Err(error) = restart_result {
        let _ = fault_guard.release();
        if let Ok(result) = query_thread.join() {
            *original_query = Some(result);
        }
        return SqlStepOutcome::infrastructure((
            false,
            None,
            fault_timeout_diagnostics(
                cluster_owner,
                &format!("publication in-flight coordinator kill failed: {error:#}"),
            ),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_fault in-flight FE kill/restart PASS"
    );

    let query = match query_thread.join() {
        Ok(result) => result,
        Err(_) => {
            return SqlStepOutcome::infrastructure((
                false,
                None,
                "FAIL (runner publication hold): query thread panicked".to_string(),
            ));
        }
    };
    let query_ok = query.0;
    let query_has_execution = query.1.is_some();
    let query_error = query.2.clone();
    let transport_only = query.3 == Some(ExecutionFailureOrigin::Transport);
    *original_query = Some(query);
    if query_ok || (!convert_legacy && query_has_execution) {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            "FAIL (runner publication hold): statement unexpectedly survived coordinator kill"
                .to_string(),
        ));
    }
    if convert_legacy && !transport_only {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner publication hold): conversion requires the original transport-only query failure after coordinator kill; original query: {query_error}"
            ),
        ));
    }
    if let Err(error) = session_to_reconnect.reconnect() {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            fault_timeout_diagnostics(
                cluster_owner,
                &format!("reconnect runner session after in-flight coordinator kill: {error:#}"),
            ),
        ));
    }
    let _ = writeln!(
        log,
        "    @publication_catalog_fault client disconnect observed and runner session reconnected"
    );
    SqlStepOutcome::control_success((
        true,
        Some(QueryExecution {
            shell_result: None,
            result_statements: Vec::new(),
            typed_results: Vec::new(),
            text_output: String::new(),
            header: Vec::new(),
            rows: Vec::new(),
            elapsed: Duration::ZERO,
        }),
        query_error,
    ))
}

fn fault_timeout_diagnostics(
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    message: &str,
) -> String {
    let Ok(server) = cluster_owner.lock() else {
        return format!("FAIL ({message}); server handle mutex is poisoned");
    };
    let tail = |contents: String| {
        contents
            .lines()
            .rev()
            .take(20)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n")
    };
    let fe_tail = server
        .fe_log_contents()
        .map(tail)
        .unwrap_or_else(|error| format!("<read failed: {error:#}>"));
    let be_tails = (0..server.be_count())
        .map(|index| {
            server
                .be_log_contents(index)
                .map(tail)
                .unwrap_or_else(|error| format!("<read failed: {error:#}>"))
        })
        .collect::<Vec<_>>();
    format!("FAIL ({message}); fe_tail={fe_tail:?}; be_tails={be_tails:?}")
}

fn bounded_fault_query_timeout(query_timeout: u64, fault_deadline: Option<Instant>) -> u64 {
    const TERMINAL_EVIDENCE_RESERVE: Duration = Duration::from_secs(2);
    let Some(deadline) = fault_deadline else {
        return query_timeout;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    let bounded = remaining
        .saturating_sub(TERMINAL_EVIDENCE_RESERVE)
        .as_secs()
        .max(1);
    query_timeout.min(bounded)
}

fn finish_expected_error_step(
    step: &SqlStep,
    matched_expected_error: bool,
    last_failure: &str,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    snapshot: &be_log_directive::BeLogSnapshot,
    log: &mut String,
) -> bool {
    if !matched_expected_error {
        let _ = writeln!(
            log,
            "    ❌ {}",
            annotate_failure_with_engine_error_code(last_failure, last_failure)
        );
        return false;
    }
    if let Err(reason) =
        run_be_log_directives_for_successful_step(step, cluster_owner, snapshot, log)
    {
        let _ = writeln!(log, "    ❌ FAIL: {reason}");
        return false;
    }
    let _ = writeln!(
        log,
        "    ✅ PASS (expected error matched): {} {}",
        expected_error_expectation_label(&step.meta),
        last_failure
    );
    true
}

// Per-case execution
// ---------------------------------------------------------------------------

fn retain_domain_oracle_failure(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    step: &SqlStep,
    failure: &DomainOracleFailure,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) {
    let mut artifact = None;
    if let Some(partial) = failure.execution.as_ref() {
        match ctx.failure_artifacts.persist_case_partial_result(
            &ctx.suite_name,
            &case.case_id,
            step.query_number,
            partial,
        ) {
            Ok(path) => {
                evidence.artifacts.push(path.clone());
                artifact = Some(path);
            }
            Err(error) => {
                let _ = writeln!(
                    log,
                    "    failed to retain original domain-oracle partial: {error:#}"
                );
            }
        }
    }
    evidence.record(step, "domain_oracle_execution", false, serde_json::json!({
        "failure_origin":match failure.failure_origin {
            Some(ExecutionFailureOrigin::Infrastructure | ExecutionFailureOrigin::Transport) => "infrastructure",
            Some(ExecutionFailureOrigin::Statement) => "statement",
            _ => "assertion",
        },
        "authoring_stopped":execution_failure_is_infrastructure(failure.failure_origin),
        "original_error":failure.to_string(),
        "original_sql":failure.sql,
        "sql_outcome":failure.sql_outcome.as_deref().map(SqlExecutionOutcome::evidence),
        "has_original_partial":failure.execution.is_some(),
        "partial_artifact":artifact,
    }));
}

fn verify_statement_observations(
    step: &SqlStep,
    outcome: Option<&SqlExecutionOutcome>,
    outer_attempt: usize,
    deadline: Instant,
    session: &TrinoCaseSession,
    abort: &AtomicBool,
    evidence: &mut results_record::CaseEvidence,
) -> Result<(), String> {
    // Preserve the independently declared assertion results even if one
    // family has already reported a mismatch for this exact attempt.
    let stats = statement_stats::verify(step, outcome, outer_attempt, evidence);
    let details = statement_detail::verify(
        step,
        outcome,
        outer_attempt,
        deadline,
        || {
            if !step.meta.cleanup && abort.load(Ordering::Relaxed) {
                return Err("statement detail observation canceled by the suite".into());
            }
            session
                .before_operation()
                .map_err(|error| error.to_string())
        },
        evidence,
    );
    stats.and(details)
}

fn verify_update_count(
    step: &SqlStep,
    outcome: Option<&SqlExecutionOutcome>,
    evidence: &mut results_record::CaseEvidence,
) -> Result<(), String> {
    let Some(expectation) = step.meta.expect_update_count else {
        return Ok(());
    };
    let expected = match expectation {
        UpdateCountExpectation::Counted(count) => Some(count),
        UpdateCountExpectation::NoCount => None,
    };
    let statement = outcome
        .filter(|outcome| outcome.0)
        .and_then(|outcome| outcome.3.last())
        .and_then(|attempt| match attempt.statements.as_slice() {
            [statement]
                if attempt.succeeded
                    && attempt.statement_count == 1
                    && statement.completed
                    && statement.failures.is_empty() =>
            {
                Some(statement)
            }
            _ => None,
        });
    let actual = statement.and_then(|statement| statement.result.as_ref());
    let update_type = actual.and_then(|actual| actual.update_type.as_deref());
    let observed = actual.and_then(|actual| actual.update_count);
    let display =
        |count: Option<u64>| count.map_or_else(|| "NULL".to_owned(), |count| count.to_string());
    let result = if actual.is_none() {
        Err("@expect_update_count requires exactly one completed Trino SQL statement".into())
    } else if update_type.is_none_or(str::is_empty) {
        Err("@expect_update_count requires a command result with updateType".into())
    } else if observed != expected {
        Err(format!(
            "@expect_update_count expected {}, observed {}",
            display(expected),
            display(observed)
        ))
    } else if let Some((statement, actual)) = statement.zip(actual)
        && matches!(
            novarocks_sql_parser::parser::parse_statement(&statement.sql),
            Ok(novarocks_sql_parser::ast::TrinoStatement::RefreshMaterializedView(_))
        )
    {
        verify_refresh_completion(actual, expected)
    } else {
        Ok(())
    };
    evidence.record(
        step,
        "update_count",
        result.is_ok(),
        serde_json::json!({
            "query_id": actual.map(|actual| actual.query_id.as_str()),
            "update_type": update_type,
            "expected_update_count": expected,
            "actual_update_count": observed,
        }),
    );
    if let Err(reason) = &result {
        evidence.record_failure(serde_json::json!({
            "class": "error",
            "error": reason,
            "statement_index": step.query_number,
        }));
    }
    result
}

fn verify_refresh_completion(
    actual: &novarocks_test_trino_client::StatementResult,
    expected: Option<u64>,
) -> Result<(), String> {
    use novarocks_test_trino_client::{TrinoValue, TypeSignature};

    if actual.update_type.as_deref() != Some("REFRESH MATERIALIZED VIEW") {
        return Err(
            "@expect_update_count requires REFRESH MATERIALIZED VIEW updateType for REFRESH".into(),
        );
    }

    // A command completion is absent from the generic rowset projection.
    // Check the original typed Trino data paired with updateCount instead.
    let ([column], [row]) = (actual.columns.as_slice(), actual.rows.as_slice()) else {
        return Err(
            "@expect_update_count requires exactly one REFRESH rows BIGINT data row".into(),
        );
    };
    if column.name != "rows"
        || column.type_name != "bigint"
        || column.type_signature != TypeSignature::simple("bigint")
        || row.len() != 1
    {
        return Err(
            "@expect_update_count requires exactly one REFRESH rows BIGINT data row".into(),
        );
    }

    let expected_value = expected
        .map(i64::try_from)
        .transpose()
        .map_err(|_| "@expect_update_count expected REFRESH rows outside BIGINT".to_owned())?
        .map_or(TrinoValue::Null, TrinoValue::Integer);
    if row[0] != expected_value {
        return Err(format!(
            "@expect_update_count expected REFRESH rows {expected_value:?}, observed {:?}",
            row[0]
        ));
    }
    Ok(())
}

/// Check the documents a statement left in the lake. A refused statement must
/// leave the graph it declares, so this runs after an expected error as well.
/// Returns whether the check held and whether strict migration must stop.
fn check_mv_rest_document_graph(
    step: &SqlStep,
    ctx: &SuiteRunContext,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> (bool, bool) {
    let mut failed = false;
    if let Some(directive) = step.meta.mv_rest_document_graph.as_deref() {
        let graph_result = (|| -> anyhow::Result<_> {
            let (rest_uri, storage) = ctx.private_mv_rest.as_ref().context(
                "MV REST document oracle requires the runner-owned private MV REST fixture",
            )?;
            let control = ctx.publication_catalog_control.as_ref().context(
                "MV REST mutation oracle requires the runner-owned publication catalog proxy",
            )?;
            let report = mv_rest_document_graph::assert_graph(
                rest_uri,
                directive,
                *storage,
                &ctx.shell_environment,
                ctx.work_deadline(),
            )?;
            Ok((report, control))
        })();
        if graph_result.is_err() {
            evidence.record(step, "mv_rest_document_graph", false, serde_json::json!({}));
        }
        match graph_result {
            Ok((report, control)) => {
                let _ = writeln!(log, "    @mv_rest_document_graph PASS {}", report.summary);
                let mutations = (|| -> anyhow::Result<String> {
                    let expectation = mv_rest_document_graph::parse_expectation(directive)?;
                    let (namespace, table, publications) = (
                        &report.storage_namespace,
                        &report.storage_table,
                        expectation.publications,
                    );
                    let counts = control.mutation_counts(namespace, table);
                    let expected_commits = expectation.table_commits.unwrap_or(
                        publications
                            + expectation.slot_changes
                            + expectation.storage_resets
                            + 1
                            + usize::from(expectation.view),
                    );
                    anyhow::ensure!(
                        counts.stage_create_forwarded == 1
                            && counts.stage_create_succeeded == 1
                            && counts.table_commit_forwarded
                                == expected_commits + expectation.failed_table_commits
                            && counts.table_commit_succeeded == expected_commits
                            && counts.other_forwarded == 0
                            && counts.other_succeeded == 0,
                        "MV REST mutation count for {namespace}.{table}: observed {counts:?}, expected one successful stage-create, {expected_commits} successful table commits, and {} failed table commits",
                        expectation.failed_table_commits
                    );
                    Ok(format!(
                        "stage-create=1/1 table-commit={}/{} other=0/0",
                        expected_commits + expectation.failed_table_commits,
                        expected_commits
                    ))
                })();
                evidence.record(
                    step,
                    "mv_rest_document_graph",
                    mutations.is_ok(),
                    serde_json::json!({}),
                );
                match mutations {
                    Ok(summary) => {
                        let _ = writeln!(log, "    @mv_rest_mutations PASS {summary}");
                    }
                    Err(reason) => {
                        let _ = writeln!(log, "    ❌ FAIL: {reason:#}");
                        failed = true;
                    }
                }
            }
            Err(reason) => {
                let _ = writeln!(log, "    ❌ FAIL: {reason:#}");
                failed = true;
                if ctx.convert_legacy {
                    evidence.record(
                        step,
                        "mv_rest_document_graph",
                        false,
                        serde_json::json!({
                            "failure_origin":"unclassified",
                            "authoring_stopped":true,
                            "original_error":format!("{reason:#}"),
                        }),
                    );
                    return (false, true);
                }
            }
        }
    }
    (!failed, false)
}

fn run_successful_step_domain_oracles(
    step: &SqlStep,
    context_and_case: (&SuiteRunContext, &SqlCase),
    session: &mut TrinoCaseSession,
    primary_case_db: Option<&str>,
    epsilon: Option<f64>,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> (bool, bool) {
    let (ctx, case) = context_and_case;
    let mut failed = false;
    // @imv_stateless_rebuild: trigger the lake-native stateless
    // rebuild procedure for the named MV and assert its read
    // face is unchanged. Runs before @imv_equivalence_check so
    // that, when both directives are present on a step, the
    // equivalence oracle below validates the rebuilt MV.
    if let Some(directive) = step.meta.imv_stateless_rebuild.as_ref() {
        let oracle_result = run_imv_stateless_rebuild_check(
            directive,
            session,
            ctx.query_timeout,
            step.meta.db.as_deref().or(primary_case_db),
            epsilon,
            log,
        );
        evidence.record(
            step,
            "imv_stateless_rebuild",
            oracle_result.is_ok(),
            serde_json::json!({}),
        );
        if let Err(reason) = oracle_result {
            let _ = writeln!(log, "    ❌ FAIL: {reason}");
            failed = true;
            if ctx.convert_legacy {
                retain_domain_oracle_failure(ctx, case, step, &reason, evidence, log);
            }
            evidence.observe_origin(reason.failure_origin);
            if execution_failure_is_infrastructure(reason.failure_origin) {
                evidence.record_independent_failure(
                    Some(step.query_number),
                    "target infrastructure failure during the original domain oracle".into(),
                );
                if ctx.convert_legacy {
                    return (false, true);
                }
            }
        }
    }
    let (graph_ok, stop_conversion) = check_mv_rest_document_graph(step, ctx, evidence, log);
    failed |= !graph_ok;
    if stop_conversion {
        return (false, true);
    }
    // @imv_equivalence_check: assert MV incremental contents
    // == a full recompute derived by running the MV's persisted definition
    // directly against the base tables (no MV side effects).
    // Verification and strict migration share this original oracle; ordinary
    // recording does not run it. Diff mode compares against a
    // reference engine (no full-recompute oracle here), and the
    // check retains the MV's original definition.
    if let Some(mv) = step.meta.imv_equivalence_check.as_deref() {
        let oracle_result = run_imv_equivalence_check(
            mv,
            session,
            ctx.query_timeout,
            step.meta.db.as_deref().or(primary_case_db),
            epsilon,
            log,
        );
        evidence.record(
            step,
            "imv_equivalence",
            oracle_result.is_ok(),
            serde_json::json!({}),
        );
        if let Err(reason) = oracle_result {
            let _ = writeln!(log, "    ❌ FAIL: {reason}");
            failed = true;
            if ctx.convert_legacy {
                retain_domain_oracle_failure(ctx, case, step, &reason, evidence, log);
            }
            evidence.observe_origin(reason.failure_origin);
            if execution_failure_is_infrastructure(reason.failure_origin) {
                evidence.record_independent_failure(
                    Some(step.query_number),
                    "target infrastructure failure during the original domain oracle".into(),
                );
                if ctx.convert_legacy {
                    return (false, true);
                }
            }
        }
    }
    (!failed, false)
}

fn mismatch_artifact_root(ctx: &SuiteRunContext, log: &mut String) -> Option<PathBuf> {
    match ctx
        .actual_artifact_dir
        .clone()
        .map(Ok)
        .unwrap_or_else(|| ctx.failure_artifacts.case_artifact_root())
    {
        Ok(root) => Some(root),
        Err(error) => {
            let _ = writeln!(log, "    failed to allocate mismatch artifacts: {error:#}");
            None
        }
    }
}

fn preserve_case_failure_snapshot(
    ctx: &SuiteRunContext,
    case_id: &str,
    step_number: Option<usize>,
    log: &mut String,
) {
    let result = ctx.failure_artifacts.persist_case_failure(
        ctx.cluster_owner.as_ref(),
        &ctx.suite_name,
        case_id,
        step_number,
    );
    match result {
        Ok(Some(path)) => {
            let _ = writeln!(log, "    failure artifacts captured at {}", path.display());
        }
        Ok(None) => {}
        Err(error) => {
            let _ = writeln!(
                log,
                "    ⚠️ failed to preserve case failure artifacts: {error:#}"
            );
        }
    }
}

fn preserve_suite_failure_snapshot(ctx: &SuiteRunContext, phase: &str, stdout_lock: &Mutex<()>) {
    let result = ctx.failure_artifacts.persist_suite_failure(
        ctx.cluster_owner.as_ref(),
        &ctx.suite_name,
        phase,
    );
    let message = match result {
        Ok(Some(path)) => Some(format!(
            "[{}] failure artifacts captured at {}",
            ctx.suite_name,
            path.display()
        )),
        Ok(None) => None,
        Err(error) => Some(format!(
            "[{}] ⚠️ failed to preserve suite failure artifacts: {error:#}",
            ctx.suite_name
        )),
    };
    if let Some(message) = message {
        let _guard = stdout_lock.lock().unwrap();
        println!("{message}");
    }
}

fn arm_publication_catalog_fault(
    step: &SqlStep,
    ctx: &SuiteRunContext,
    step_deadline: Instant,
    guard: Option<&namespace_guard::NamespaceGuard>,
) -> Result<publication_catalog::FixtureFaultGuard> {
    let directive = step
        .meta
        .publication_catalog_fault
        .context("publication fault arm requires its original directive")?;
    let control = ctx
        .publication_catalog_control
        .as_ref()
        .context("publication fault arm requires its original fixture")?;
    match &step.meta.publication_catalog_fault_target {
        Some(PublicationCatalogFaultTarget::Table { namespace, table }) => control
            .arm_next_for_table(
                directive.action.as_str(),
                directive.fault.as_str(),
                namespace,
                table,
            ),
        Some(PublicationCatalogFaultTarget::MaterializedViewStorage(view)) => {
            let storage = iceberg_view_fixture::publication_fault_storage(
                view,
                guard.context("publication MV storage fault requires the original case guard")?,
                control.uri(),
                step_deadline,
            )?;
            control.arm_next_for_table(
                directive.action.as_str(),
                directive.fault.as_str(),
                &view.namespace,
                &storage,
            )
        }
        None => control.arm_next(directive.action.as_str(), directive.fault.as_str()),
    }
}

fn finish_publication_catalog_fault(
    guard: &mut Option<publication_catalog::FixtureFaultGuard>,
    query: usize,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> bool {
    let Some(guard) = guard.take() else {
        return true;
    };
    let trace_before_finish = guard.trace();
    match guard.finish() {
        Ok(evidence) => {
            let _ = writeln!(
                log,
                "    @publication_catalog_fault consumed and cleared trace={} details={}",
                evidence.summary(),
                evidence.trace()
            );
            true
        }
        Err(error) => {
            evidence.record_case_cleanup_failure(
                Some(query),
                format!("publication catalog fault cleanup: {error:#}"),
            );
            let _ = writeln!(
                log,
                "    ❌ publication catalog fault cleanup: {error:#}; trace_before_finish={trace_before_finish}"
            );
            false
        }
    }
}

/// Retire only this step's original frozen launch slots that this case did not issue.
/// This neither stops a role nor transfers an unused grant to another launch.
fn retire_unissued_case_role_launches(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    query: Option<usize>,
    log: &mut String,
) -> Result<()> {
    let Some(controls) = &ctx.controls else {
        return Ok(());
    };
    for ((suite, case_id, step), launches) in &controls.step_role_launches {
        if suite != &ctx.suite_name
            || case_id != &case.case_id
            || query.is_some_and(|query| query != *step)
        {
            continue;
        }
        for (role, reference) in launches {
            let mut server = ctx
                .cluster_owner
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
            if server.retire_unissued_role_launch_if_reserved(*role, reference)? {
                let _ = writeln!(
                    log,
                    "    retired unissued step {role:?} launch for step {step}: {}",
                    reference.session_id
                );
            }
        }
    }
    Ok(())
}

/// Complete one step's unused exact launches before another step can restart a role.
fn retire_unissued_step_role_launches(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    query: usize,
    abort: &AtomicBool,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> bool {
    if let Err(error) = retire_unissued_case_role_launches(ctx, case, Some(query), log) {
        abort.store(true, Ordering::Relaxed);
        evidence.record_independent_failure(
            Some(query),
            format!("retire unissued role launch: {error:#}"),
        );
        let _ = writeln!(log, "    ❌ retire unissued role launch: {error:#}");
        return false;
    }
    true
}

// A pure proof over the original paired expectation. Retry eligibility and
// final authoring use the same complete rendering/comparison owner.
fn conversion_record_for_execution(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    step: &SqlStep,
    execution: &QueryExecution,
    expected: &ResultSet,
) -> Result<ResultSet> {
    let mut expected = expected.clone();
    fixture_context::render_expected_for_execution(
        &step.sql,
        &mut expected,
        &case.expected_variables,
        &case.namespace_rewrites,
        &execution.result_statements,
    )?;
    golden_conversion::record_result(
        step,
        execution,
        &expected,
        &golden::legacy::OldRenderContext {
            variant_offset_seconds: ctx
                .legacy_variant_offset_seconds
                .expect("validated conversion offset"),
        },
        &golden::legacy::OldComparePolicy {
            order_sensitive: step
                .meta
                .order_sensitive
                .unwrap_or(ctx.order_sensitive_default),
            float_epsilon: query_float_epsilon(step, ctx.float_epsilon),
        },
    )
}

/// `ctx` and `case` belong to the engine that owns the case loop. A peer runs
/// the same statements on the reference after each statement of the target.
fn run_case(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    peer: Option<replay::Peer<'_>>,
    abort: &AtomicBool,
    dispatch: case_schedule::Dispatch,
) -> CaseOutcome {
    let mut evidence = results_record::CaseEvidence::default();
    let work_expired = ctx
        .control_deadline()
        .is_some_and(|deadline| Instant::now() >= deadline);
    let mut outcome = if work_expired || dispatch.started.is_none() {
        CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Skipped,
            elapsed: Duration::ZERO,
            log: format!(
                "[{}] {} {} before case start\n",
                ctx.suite_name,
                case.case_id,
                if work_expired {
                    "work deadline exhausted"
                } else {
                    "aborted"
                },
            ),
        }
    } else {
        let observe = || -> Result<_> {
            ctx.cluster_owner
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?
                .observe_detached_work()
        };
        let on_target = ctx.engine == execution_plan::Engine::NovaRocks;
        let audit = on_target && audits_detached_work(&ctx.suite_name);
        let before = audit.then(observe);
        let mut outcome = if on_target {
            run_case_observed(ctx, case, peer, abort, &mut evidence)
        } else {
            replay::run_reference_case(ctx, case, abort, &mut evidence)
        };
        if let Some(before) = before {
            let after = observe();
            evidence.diagnostics.push(serde_json::json!({"detached_work_before":before.as_ref().ok(),"detached_work_after":after.as_ref().ok()}));
            let checked = (|| -> Result<()> {
                match (before?, after?) {
                    (Some(start), Some(end)) => start.assert_unchanged(&end),
                    (None, None) => Ok(()),
                    _ => bail!("missing detached work evidence for one case boundary"),
                }
            })();
            if let Err(error) = checked {
                outcome.status = CaseStatus::Fail;
                abort.store(true, Ordering::Relaxed);
                evidence.record_independent_failure(None, format!("detached work: {error:#}"));
                let _ = writeln!(outcome.log, "    detached work: {error:#}");
            }
        }
        outcome
    };
    let finished = dispatch.started.map(|_| Instant::now());
    // Covers setup failures and early breaks, as well as the ordinary cleanup
    // path. Issued and already retired originals are observed, never retired again.
    if let Err(error) = retire_unissued_case_role_launches(ctx, case, None, &mut outcome.log) {
        outcome.status = CaseStatus::Fail;
        abort.store(true, Ordering::Relaxed);
        evidence
            .record_independent_failure(None, format!("retire unissued role launch: {error:#}"));
        let _ = writeln!(outcome.log, "    ❌ retire unissued role launch: {error:#}");
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut outcome.log);
    }
    evidence.finish_case(outcome.status == CaseStatus::Fail);
    evidence.schedule = Some(dispatch.complete(finished));
    if let Some(recorder) = &ctx.results {
        recorder.case(
            case,
            &outcome,
            &evidence,
            work_expired.then_some("fixture_work_deadline"),
        );
    }
    outcome
}

fn cleanup_case_view_fixtures(
    fixtures: &mut iceberg_view_fixture::CaseViewFixtures,
    deadline: Instant,
    evidence: &mut results_record::CaseEvidence,
    log: &mut String,
) -> bool {
    let mut all_deleted = true;
    for (target, result) in fixtures.cleanup(deadline) {
        match result {
            Ok(()) => {
                let _ = writeln!(log, "    @iceberg_view_fixture cleanup PASS {target}");
            }
            Err(error) => {
                all_deleted = false;
                let reason = format!("Iceberg view fixture cleanup {target}: {error:#}");
                evidence.record_case_cleanup_failure(None, reason.clone());
                let _ = writeln!(log, "    ❌ {reason}");
            }
        }
    }
    all_deleted
}

/// The recorded sections of one case, bound to its physical names.
fn load_case_expectation(path: &Path, case: &SqlCase) -> Result<BTreeMap<usize, ResultSet>> {
    let mut sections =
        results::load_expected_results_with_variables(path, &case.expected_variables)
            .with_context(|| format!("failed to load expected result {}", path.display()))?;
    for (query, section) in &mut sections {
        if let Some(step) = case.steps.iter().find(|step| step.query_number == *query) {
            fixture_context::render_expected_result(
                &step.sql,
                section,
                &case.expected_variables,
                &case.namespace_rewrites,
            )
            .context("expected catalog metadata binding failed")?;
        }
    }
    Ok(sections)
}

fn run_case_observed(
    ctx: &SuiteRunContext,
    case: &SqlCase,
    peer: Option<replay::Peer<'_>>,
    abort: &AtomicBool,
    evidence: &mut results_record::CaseEvidence,
) -> CaseOutcome {
    let mut log = String::with_capacity(2048);

    // Check global abort (fail-fast from another case)
    if abort.load(Ordering::Relaxed) {
        return CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Skipped,
            elapsed: Duration::ZERO,
            log,
        };
    }

    // multi_step here controls the recorded-result format, not step execution.
    // Count only steps that need a recorded result set — DDL/DML and REFRESH
    // MV steps are implicit-skip and do not contribute to the expected-result
    // file structure.
    let result_bearing_steps: Vec<&SqlStep> = case
        .steps
        .iter()
        .filter(|step| step_requires_recorded_result(step))
        .collect();
    let multi_step = result_bearing_steps.len() > 1;
    let case_path = ctx
        .result_dir
        .as_ref()
        .map(|dir| case_result_path(dir, &case.case_id));
    let case_requires_result_file = case.steps.iter().any(step_requires_recorded_result);
    let mut case_elapsed = Duration::from_secs(0);
    let mut case_failed = false;
    let mut conversion_infrastructure_failed = false;

    let _ = writeln!(
        log,
        "\n[{}] {} (steps={})",
        ctx.suite_name,
        case.case_id,
        case.steps.len()
    );

    // --- result_dir checks (verify / record) ---
    if matches!(ctx.mode, Mode::Verify | Mode::Record) {
        let Some(dir) = &ctx.result_dir else {
            let _ = writeln!(log, "    ❌ missing result_dir in {:?} mode", ctx.mode);
            if ctx.fail_fast {
                abort.store(true, Ordering::Relaxed);
            }
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            return CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Fail,
                elapsed: case_elapsed,
                log,
            };
        };

        match find_legacy_result_paths(dir, &case.case_id) {
            Ok(paths) if !paths.is_empty() => {
                let _ = writeln!(
                    log,
                    "    ❌ legacy split result files are no longer supported: {}",
                    paths
                        .iter()
                        .map(|p| p.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                if ctx.fail_fast {
                    abort.store(true, Ordering::Relaxed);
                }
                preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
                return CaseOutcome {
                    case_id: case.case_id.clone(),
                    status: CaseStatus::Fail,
                    elapsed: case_elapsed,
                    log,
                };
            }
            Ok(_) => {}
            Err(exc) => {
                let _ = writeln!(log, "    ❌ failed to inspect result_dir: {}", exc);
                if ctx.fail_fast {
                    abort.store(true, Ordering::Relaxed);
                }
                preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
                return CaseOutcome {
                    case_id: case.case_id.clone(),
                    status: CaseStatus::Fail,
                    elapsed: case_elapsed,
                    log,
                };
            }
        }
    }

    // --- load expected results ---
    let expected_results = if (ctx.mode == Mode::Verify && ctx.verify_enabled) || ctx.convert_legacy
    {
        if let Some(path) = case_path.as_ref().filter(|p| p.exists()) {
            match load_case_expectation(path, case) {
                Ok(results) => Some(results),
                Err(error) => {
                    let _ = writeln!(log, "    ❌ {error:#}");
                    if ctx.fail_fast {
                        abort.store(true, Ordering::Relaxed);
                    }
                    preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
                    return CaseOutcome {
                        case_id: case.case_id.clone(),
                        status: CaseStatus::Fail,
                        elapsed: case_elapsed,
                        log,
                    };
                }
            }
        } else {
            None
        }
    } else {
        None
    };

    if ctx.convert_legacy && case_requires_result_file && expected_results.is_none() {
        let _ = writeln!(
            log,
            "    ❌ conversion requires an existing paired golden file"
        );
        if ctx.fail_fast {
            abort.store(true, Ordering::Relaxed);
        }
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
        return CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Fail,
            elapsed: case_elapsed,
            log,
        };
    }

    // --- record mode pre-check ---
    if ctx.mode == Mode::Record
        && case_requires_result_file
        && case_path.as_ref().is_some_and(|p| p.exists())
        && !ctx.update_expected
        && !ctx.convert_legacy
    {
        let _ = writeln!(
            log,
            "    ❌ expected file exists ({}); rerun with --update-expected",
            case_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default()
        );
        if ctx.fail_fast {
            abort.store(true, Ordering::Relaxed);
        }
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
        return CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Fail,
            elapsed: case_elapsed,
            log,
        };
    }

    // --- per-case database isolation ---
    let binding = case_binding::CaseBinding::new(ctx, case);
    let case_dbs = &binding.databases;
    let primary_case_db = case_dbs.first().map(String::as_str);

    // Helper closure: drop all case databases (best-effort).
    let drop_all_case_dbs = |ctx: &SuiteRunContext, dbs: &[String], log: &mut String| {
        for db in dbs {
            if let Err(error) = binding.drop_database(ctx, db, "target") {
                let _ = writeln!(
                    log,
                    "    case cleanup failure target database={db}: {error:#}"
                );
            }
        }
    };

    for db_name in case_dbs {
        if let Err(exc) = binding.reset_database(ctx, db_name, "target") {
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            drop_all_case_dbs(ctx, case_dbs, &mut log);
            let _ = writeln!(
                log,
                "    ❌ failed to prepare target case database {}: {:#}",
                db_name, exc
            );
            if ctx.fail_fast {
                abort.store(true, Ordering::Relaxed);
            }
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            return CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Fail,
                elapsed: case_elapsed,
                log,
            };
        }
    }

    // --- Trino session ---
    let case_target_conn = binding.session.clone();

    let mut target_session = match TrinoCaseSession::new_with_session_defaults(
        &case_target_conn,
        ctx.control_deadline(),
        &ctx.session_defaults,
    ) {
        Ok(s) => s,
        Err(exc) => {
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            drop_all_case_dbs(ctx, case_dbs, &mut log);
            let _ = writeln!(
                log,
                "    ❌ failed to create target Trino session: {:#}",
                exc
            );
            if ctx.fail_fast {
                abort.store(true, Ordering::Relaxed);
            }
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            return CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Fail,
                elapsed: case_elapsed,
                log,
            };
        }
    };

    target_session.set_conversion_mode(ctx.convert_legacy);
    target_session.set_namespace_guard(binding.guard(ctx, &case_target_conn, false));

    if let Err(error) = execute_target_session_sql_with(
        &mut target_session,
        &ctx.target_session_sql,
        |session, statement| {
            let outcome = session.execute_query(ctx.query_timeout, statement, None);
            let (ok, _, message) = outcome.into_summary();
            if ok { Ok(()) } else { Err(message) }
        },
    ) {
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
        drop_all_case_dbs(ctx, case_dbs, &mut log);
        let _ = writeln!(log, "    ❌ {error}");
        if ctx.fail_fast {
            abort.store(true, Ordering::Relaxed);
        }
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
        return CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Fail,
            elapsed: case_elapsed,
            log,
        };
    }

    // --- reference side ---
    // A comparison also judges a case that only NovaRocks runs.
    let inputs = (ctx.mode == Mode::Diff).then(|| replay::CaseInputs::new(ctx, case, peer));
    let mut replay = match peer.map(|peer| replay::ReferenceCase::open(peer.ctx, peer.case)) {
        None => inputs
            .is_some()
            .then(|| replay::CaseReplay::new(true, None)),
        Some(Ok(reference)) => Some(replay::CaseReplay::new(true, Some(reference))),
        Some(Err(error)) => {
            let reason = format!("failed to prepare the case on Trino: {error:#}");
            evidence.record_independent_failure(None, reason.clone());
            let _ = writeln!(log, "    ❌ {reason}");
            drop_all_case_dbs(ctx, case_dbs, &mut log);
            if ctx.fail_fast {
                abort.store(true, Ordering::Relaxed);
            }
            return CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Fail,
                elapsed: case_elapsed,
                log,
            };
        }
    };
    let peer_steps = &peer.map_or(case, |peer| peer.case).steps;
    let mut blocked_steps = Vec::new();

    // --- step execution loop ---
    let mut recorded_results: BTreeMap<usize, ResultSet> = if ctx.convert_legacy {
        expected_results.clone().unwrap_or_default()
    } else {
        BTreeMap::new()
    };
    // Set once a step fails. The loop then runs only the steps the case marked
    // as its teardown: what a half-finished case leaves behind is adopted by
    // the next case that attaches a catalog onto the same warehouse, so a case
    // that skipped its own cleanup fails the ones after it.
    let mut cleanup_only = false;
    let fault_cleanup_errors = fault_injection::FaultStepCleanupErrors::default();
    let mut view_fixtures = iceberg_view_fixture::CaseViewFixtures::default();

    let mut index_windows = ctx.controls.as_ref().map(|execution| {
        execution
            .index_windows
            .enter(&ctx.suite_name, &case.case_id)
    });
    let mut cleanup_transport = false;
    for (position, step) in case.steps.iter().enumerate() {
        if cleanup_only && !step.meta.cleanup {
            blocked_steps.push(step.query_number);
            if let Err(error) =
                retire_unissued_case_role_launches(ctx, case, Some(step.query_number), &mut log)
            {
                case_failed = true;
                abort.store(true, Ordering::Relaxed);
                evidence.record_independent_failure(
                    Some(step.query_number),
                    format!("retire skipped role launch: {error:#}"),
                );
                let _ = writeln!(log, "    ❌ retire skipped role launch: {error:#}");
                break;
            }
            continue;
        }
        let step_deadline = if step.meta.cleanup {
            ctx.cleanup_deadline()
        } else {
            ctx.work_deadline()
        };
        if let Some(windows) = &mut index_windows
            && let Err(error) = if cleanup_only {
                windows.release_before(None)
            } else {
                windows.before_step(step.query_number, step_deadline)
            }
        {
            case_failed = true;
            evidence.record_independent_failure(
                Some(step.query_number),
                format!("MV first scan control: {error:#}"),
            );
            break;
        }
        if step.meta.cleanup && !cleanup_transport {
            cleanup_transport = true;
            for (role, result) in [
                (
                    "target",
                    target_session.begin_cleanup(ctx.cleanup_deadline()),
                ),
                (
                    "reference",
                    replay
                        .as_ref()
                        .map_or(Ok(()), replay::CaseReplay::begin_cleanup),
                ),
            ] {
                if let Err(error) = result {
                    case_failed = true;
                    let _ = writeln!(
                        log,
                        "    prior {role} socket settlement before cleanup: {error:#}"
                    );
                }
            }
        }
        if step.meta.cleanup {
            case_failed |=
                !cleanup_case_view_fixtures(&mut view_fixtures, step_deadline, evidence, &mut log);
        }
        if !step.meta.cleanup && Instant::now() >= step_deadline {
            case_failed = true;
            cleanup_only = true;
            let _ = writeln!(
                log,
                "    original fixture work deadline expired before step {}",
                step.query_number
            );
            if let Err(error) =
                retire_unissued_case_role_launches(ctx, case, Some(step.query_number), &mut log)
            {
                abort.store(true, Ordering::Relaxed);
                evidence.record_independent_failure(
                    Some(step.query_number),
                    format!("retire skipped role launch: {error:#}"),
                );
                let _ = writeln!(log, "    ❌ retire skipped role launch: {error:#}");
                break;
            }
            continue;
        }
        evidence.begin_step(step.query_number, case_failed);
        if step.meta.cleanup {
            evidence.mark_cleanup_step();
        }
        let on_target = execution_plan::StepPolicy::from_meta(&step.meta)
            .runs_on(execution_plan::Engine::NovaRocks);
        if let (Some(replay), Some(inputs)) = (&mut replay, &inputs) {
            let begun = replay.begin_step(step, &peer_steps[position]);
            if let Err(error) = begun {
                case_failed = true;
                cleanup_only = true;
                let reason = format!("prepare the step for Trino: {error:#}");
                let _ = writeln!(log, "    ❌ step {}: {reason}", step.query_number);
                evidence.record_independent_failure(Some(step.query_number), reason.clone());
                replay.stop(step, &reason);
            } else if !on_target {
                let _ = writeln!(log, "  step {} (trino only)", step.query_number);
                replay.run_without_target();
                case_failed |= replay
                    .finish_step(inputs, evidence, &mut log)
                    .is_none_or(|report| report.outcome.failed());
                cleanup_only |= replay.stopped().is_some();
            }
            if !on_target || (cleanup_only && !step.meta.cleanup) {
                if !retire_unissued_step_role_launches(
                    ctx,
                    case,
                    step.query_number,
                    abort,
                    evidence,
                    &mut log,
                ) {
                    break;
                }
                continue;
            }
        } else if !on_target {
            let _ = writeln!(
                log,
                "  step {} (trino only, not run by NovaRocks)",
                step.query_number
            );
            continue;
        }
        let epsilon = query_float_epsilon(step, ctx.float_epsilon);

        let _ = writeln!(
            log,
            "  step {} (order_sensitive={:?}, epsilon={:?})",
            step.query_number, step.meta.order_sensitive, epsilon
        );

        if let Some(directive) = &step.meta.iceberg_view_fixture {
            let installed = target_session
                .namespace_guard()
                .context("Iceberg view fixture requires a scoped case session")
                .and_then(|guard| {
                    view_fixtures.install(
                        directive,
                        &ctx.shell_environment,
                        guard,
                        |namespace| {
                            case_dbs.iter().any(|name| name == namespace)
                                || case
                                    .namespace_rewrites
                                    .values()
                                    .any(|name| name == namespace)
                        },
                        step_deadline,
                    )
                });
            evidence.record(
                step,
                "iceberg_view_fixture",
                installed.is_ok(),
                serde_json::json!({}),
            );
            match installed {
                Ok(target) => {
                    let _ = writeln!(log, "    @iceberg_view_fixture installed {target}");
                }
                Err(error) => {
                    case_failed = true;
                    cleanup_only = true;
                    let reason = format!("install Iceberg view fixture: {error:#}");
                    evidence.record_independent_failure(Some(step.query_number), reason.clone());
                    let _ = writeln!(log, "    ❌ {reason}");
                    preserve_case_failure_snapshot(
                        ctx,
                        &case.case_id,
                        Some(step.query_number),
                        &mut log,
                    );
                    if !retire_unissued_step_role_launches(
                        ctx,
                        case,
                        step.query_number,
                        abort,
                        evidence,
                        &mut log,
                    ) {
                        break;
                    }
                    continue;
                }
            }
        }

        let be_log_deadline =
            be_log_directive::step_evidence_deadline(&step.meta).map(|end| end.min(step_deadline));
        let resource_baseline = if fault_injection::has_fault(&step.meta) {
            match ctx.cluster_owner.lock() {
                Ok(mut cluster_owner)
                    if cluster_owner.supports_query_execution_resource_oracle() =>
                {
                    match cluster_owner.query_execution_resource_snapshot() {
                        Ok(Some(snapshot)) => Some(snapshot),
                        Ok(None) => {
                            case_failed = true;
                            evidence.record_independent_failure(
                                Some(step.query_number),
                                "query-execution resource oracle was advertised but returned no baseline".into(),
                            );
                            let _ = writeln!(
                                log,
                                "    ❌ query-execution resource oracle was advertised but returned no baseline"
                            );
                            break;
                        }
                        Err(error) => {
                            case_failed = true;
                            evidence.record_independent_failure(
                                Some(step.query_number),
                                format!("failed to capture pre-fault query-execution resource baseline: {error:#}"),
                            );
                            let _ = writeln!(
                                log,
                                "    ❌ failed to capture pre-fault query-execution resource baseline: {error:#}"
                            );
                            break;
                        }
                    }
                }
                Ok(_) => None,
                Err(_) => {
                    case_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        "server handle mutex is poisoned before resource baseline capture".into(),
                    );
                    let _ = writeln!(log, "    ❌ server handle mutex is poisoned");
                    break;
                }
            }
        } else {
            None
        };
        let selected_control = ctx
            .controls
            .as_ref()
            .and_then(|controls| controls.step(&ctx.suite_name, &case.case_id, step.query_number));
        let query_lifecycle_fault_guard = fault_injection::query_lifecycle_fault_step_guard(
            &step.meta,
            Arc::clone(&ctx.cluster_owner),
            step.query_number,
            fault_cleanup_errors.clone(),
        );
        let mut lifecycle = native_fault::StepLifecycle::new(
            step,
            selected_control,
            query_lifecycle_fault_guard,
            &ctx.cluster_owner,
            be_log_deadline.unwrap_or(step_deadline),
        );
        if fault_injection::has_fault(&step.meta) {
            let fault_result = ctx
                .cluster_owner
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))
                .and_then(|mut cluster_owner| {
                    fault_injection::apply_pre_query_with_token(
                        &step.meta,
                        cluster_owner.as_mut(),
                        selected_control
                            .and_then(|control| control.submissions.first())
                            .map(|target| target.run_token.as_str()),
                        Some(step_deadline),
                    )
                });
            if let Err(exc) = fault_result {
                case_failed = true;
                evidence.record_independent_failure(
                    Some(step.query_number),
                    format!(
                        "failed to apply fault injection before step {}: {exc:#}",
                        step.query_number
                    ),
                );
                let _ = writeln!(
                    log,
                    "    ❌ failed to apply fault injection before step {}: {:#}",
                    step.query_number, exc
                );
                lifecycle.finish_failed_step(step, evidence, &mut log);
                break;
            }
        }
        let orphan_fixture = match step.meta.iceberg_orphan_fixture.as_deref() {
            Some(table) => match iceberg_orphan_fixture::install(
                table,
                &binding.guard(ctx, &case_target_conn, step.meta.cleanup),
                step_deadline,
            ) {
                Ok(fixture) => {
                    let _ = writeln!(
                        log,
                        "    @iceberg_orphan_fixture installed {}",
                        fixture.location()
                    );
                    Some(fixture)
                }
                Err(error) => {
                    case_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        format!("install orphan fixture: {error:#}"),
                    );
                    let _ = writeln!(log, "    ❌ install orphan fixture: {error:#}");
                    lifecycle.finish_failed_step(step, evidence, &mut log);
                    break;
                }
            },
            None if step.meta.iceberg_orphan_fixture_absent => {
                case_failed = true;
                evidence.record_independent_failure(
                    Some(step.query_number),
                    "@iceberg_orphan_fixture_absent requires @iceberg_orphan_fixture".into(),
                );
                let _ = writeln!(
                    log,
                    "    ❌ @iceberg_orphan_fixture_absent requires @iceberg_orphan_fixture"
                );
                lifecycle.finish_failed_step(step, evidence, &mut log);
                break;
            }
            None => None,
        };
        let mut publication_catalog_fault_guard = None;
        if let Some(directive) = step.meta.publication_catalog_fault
            && step.meta.publication_catalog_fault_timing
                != Some(PublicationCatalogFaultTiming::AfterCoordinatorExit)
        {
            match arm_publication_catalog_fault(
                step,
                ctx,
                step_deadline,
                target_session.namespace_guard(),
            ) {
                Ok(guard) => {
                    let _ = writeln!(
                        log,
                        "    @publication_catalog_fault armed action={} fault={}",
                        directive.action.as_str(),
                        directive.fault.as_str()
                    );
                    publication_catalog_fault_guard = Some(guard);
                }
                Err(error) => {
                    case_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        format!("arm publication catalog fault: {error:#}"),
                    );
                    let _ = writeln!(log, "    ❌ arm publication catalog fault: {error:#}");
                    lifecycle.finish_failed_step(step, evidence, &mut log);
                    break;
                }
            }
        }
        let mut publication_service_hold = match step.meta.publication_service_hold.as_ref() {
            Some(directive) => match ctx.publication_service_control.as_ref() {
                Some(fixture) => match directive
                    .table
                    .split_once('.')
                    .context("MV publication hold requires namespace.view")
                    .and_then(|(namespace, view_name)| {
                        let storage = mv_rest_document_graph::publication_storage_target(
                            &fixture.rest_uri,
                            namespace,
                            view_name,
                            step_deadline,
                        )?;
                        fixture.control.arm(&format!("{namespace}.{storage}"))
                    }) {
                    Ok(hold) => Some(hold),
                    Err(error) => {
                        case_failed = true;
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            format!("arm REST service hold: {error:#}"),
                        );
                        let _ = writeln!(log, "    ❌ arm REST service hold: {error:#}");
                        lifecycle.finish_failed_step(step, evidence, &mut log);
                        finish_publication_catalog_fault(
                            &mut publication_catalog_fault_guard,
                            step.query_number,
                            evidence,
                            &mut log,
                        );
                        break;
                    }
                },
                None => {
                    case_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        "REST service hold requires the V11 fixture".into(),
                    );
                    let _ = writeln!(log, "    ❌ REST service hold requires the V11 fixture");
                    lifecycle.finish_failed_step(step, evidence, &mut log);
                    finish_publication_catalog_fault(
                        &mut publication_catalog_fault_guard,
                        step.query_number,
                        evidence,
                        &mut log,
                    );
                    break;
                }
            },
            None => None,
        };

        let be_log_snapshot = match ctx.cluster_owner.lock() {
            Ok(cluster_owner) => be_log_directive::snapshot_with_deadline(
                &step.meta,
                cluster_owner.as_ref(),
                be_log_deadline,
                Some(step_deadline),
            ),
            Err(_) => Err(anyhow::anyhow!("server handle mutex is poisoned")),
        };
        let be_log_snapshot = match be_log_snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                case_failed = true;
                evidence.record_independent_failure(
                    Some(step.query_number),
                    format!(
                        "failed to snapshot BE log evidence before step {}: {error:#}",
                        step.query_number
                    ),
                );
                let _ = writeln!(
                    log,
                    "    ❌ failed to snapshot BE log evidence before step {}: {error:#}",
                    step.query_number
                );
                lifecycle.finish_failed_step(step, evidence, &mut log);
                finish_publication_catalog_fault(
                    &mut publication_catalog_fault_guard,
                    step.query_number,
                    evidence,
                    &mut log,
                );
                break;
            }
        };

        let mut expected_error_completion = None;
        let mut stopped_outside_sql = false;
        match ctx.mode {
            Mode::Verify | Mode::Diff => {
                // The reference answers a repeated step only once, so the
                // target may repeat it only while nothing can change.
                let retry_count = if replay.as_ref().is_some_and(|replay| !replay.may_repeat()) {
                    1
                } else {
                    step_retry_count(step)
                };
                // The statements of this step answer for themselves in the
                // comparison. Every other check of the target decides here.
                let mut answered_by_sql = false;
                target_session.set_gate(replay.as_ref().and_then(replay::CaseReplay::gate));
                let retry_interval = step_retry_interval(step);
                let mut matched_expected_error = false;
                let mut passed_execution: Option<QueryExecution> = None;
                let mut last_execution: Option<QueryExecution> = None;
                let mut last_failure = String::new();

                for attempt in 0..retry_count {
                    evidence.begin_attempt();
                    answered_by_sql = false;
                    let SqlStepOutcome(ok, execution, err_msg, failure_origin, sql_outcome) =
                        execute_case_step(CaseStepDispatch {
                            ctx,
                            case,
                            evidence,
                            step,
                            case_target_conn: &case_target_conn,
                            target_session: &mut target_session,
                            publication_service_hold: &mut publication_service_hold,
                            publication_catalog_fault_guard: &mut publication_catalog_fault_guard,
                            step_deadline,
                            fault_deadline: be_log_snapshot.evidence_deadline(),
                            selected_control: selected_control.map(|control| {
                                (control, attempt, ctx.controls.as_ref().unwrap().deadline)
                            }),
                            lifecycle: &mut lifecycle,
                            log: &mut log,
                        });
                    evidence.observe_origin(failure_origin);
                    if let Some(outcome) = &sql_outcome {
                        evidence.diagnostics.push(serde_json::json!({
                            "step":step.query_number,"outer_attempt":attempt,"kind":"sql_execution_outcome",
                            "details":outcome.evidence(),
                        }));
                    }
                    let sql_ended = sql_outcome.is_some()
                        && replay
                            .as_ref()
                            .is_some_and(replay::CaseReplay::observed_target);
                    let elapsed = execution
                        .as_ref()
                        .map(|result| result.elapsed)
                        .unwrap_or_default();
                    case_elapsed += elapsed;
                    last_execution = execution.clone();

                    if step.meta.publication_service_hold.is_some()
                        && err_msg.starts_with("FAIL (runner service hold")
                    {
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            format!("runner service hold failed: {err_msg}"),
                        );
                        last_failure = err_msg;
                        break;
                    }

                    if !ok
                        && execution_failure_is_infrastructure(failure_origin)
                        && (ctx.convert_legacy || step.meta.has_error_expectation())
                    {
                        case_failed = true;
                        answered_by_sql = sql_ended;
                        conversion_infrastructure_failed |= ctx.convert_legacy;
                        last_failure = format!("target infrastructure failure: {err_msg}");
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            last_failure.clone(),
                        );
                        if step.meta.has_error_expectation() {
                            evidence.record(
                                step,
                                "expected_error",
                                false,
                                serde_json::json!({"failure_origin":"infrastructure", "sql_outcome":sql_outcome.as_ref().map(SqlExecutionOutcome::evidence)}),
                            );
                        }
                        // No retry or ordinary successor may turn this original
                        // infrastructure failure into an expected SQL error.
                        break;
                    }

                    if let Some(expected_result) = evaluate_expected_error_outcome(
                        &step.meta,
                        ok,
                        &err_msg,
                        sql_outcome.as_ref(),
                    ) {
                        evidence.record(
                            step,
                            "expected_error",
                            expected_result.is_ok(),
                            serde_json::json!({"sql_outcome":sql_outcome.as_ref().map(SqlExecutionOutcome::evidence)}),
                        );
                        if expected_result.is_err() {
                            evidence.record_failure(
                                serde_json::json!({"class":"error", "error_code":extract_engine_error_code(&err_msg).or_else(|| extract_sql_error_code(&err_msg)), "statement_index":step.query_number, "actual_digest":null}),
                            );
                        }
                        if let Err(reason) = expected_result {
                            answered_by_sql = sql_ended;
                            last_failure =
                                annotate_failure_with_engine_error_code(&reason, &err_msg);
                        } else {
                            match verify_statement_observations(
                                step,
                                sql_outcome.as_ref(),
                                attempt,
                                step_deadline,
                                &target_session,
                                abort,
                                evidence,
                            ) {
                                Ok(()) => {
                                    matched_expected_error = true;
                                    last_failure = err_msg.clone();
                                }
                                Err(reason) => {
                                    last_failure = format!(
                                        "VERIFY FAILED: {reason} (matched SQL error: {err_msg})"
                                    );
                                }
                            }
                            break;
                        }
                    } else if !ok || execution.is_none() {
                        answered_by_sql = sql_ended;
                        evidence.record_failure(
                            serde_json::json!({"class":"error_code", "error_code":extract_engine_error_code(&err_msg).or_else(|| extract_sql_error_code(&err_msg)), "statement_index":step.query_number, "actual_digest":null}),
                        );
                        last_failure = annotate_failure_with_engine_error_code(
                            &format!("target execute failed: {}", err_msg),
                            &err_msg,
                        );
                    } else {
                        let Some(execution) = execution else {
                            unreachable!("checked above");
                        };
                        if let Err(reason) =
                            verify_update_count(step, sql_outcome.as_ref(), evidence)
                        {
                            last_failure = format!("VERIFY FAILED: {reason}");
                            // The statement already succeeded. Repeating it could
                            // change both the data and the observed completion.
                            break;
                        }
                        let (assertions_ok, assertions_reason) =
                            verify_text_assertions(step, &execution);
                        if results_record::required(step).contains(&"text_assertions") {
                            evidence.record(
                                step,
                                "text_assertions",
                                assertions_ok,
                                serde_json::json!({}),
                            );
                        }
                        if !assertions_ok {
                            last_failure = format!("VERIFY FAILED: {}", assertions_reason);
                        } else if let Some(reason) = replay
                            .as_ref()
                            .zip(inputs.as_ref())
                            .filter(|_| attempt + 1 < retry_count)
                            .and_then(|(replay, inputs)| replay.target_mismatch(inputs))
                        {
                            last_failure = format!("VERIFY FAILED: {reason}");
                        } else if !ctx.verify_enabled
                            || replay.is_some()
                            || step.meta.skip_result_check
                            || step_has_implicit_skip_result(step)
                        {
                            if let Err(reason) = verify_statement_observations(
                                step,
                                sql_outcome.as_ref(),
                                attempt,
                                step_deadline,
                                &target_session,
                                abort,
                                evidence,
                            ) {
                                last_failure = format!("VERIFY FAILED: {reason}");
                                break;
                            }
                            passed_execution = Some(execution);
                            break;
                        } else if let Some(expected) = expected_results
                            .as_ref()
                            .and_then(|results| results.get(&step.query_number))
                        {
                            let actual_golden = match results::execution_golden(step, &execution) {
                                Ok(golden) => golden,
                                Err(error) => {
                                    last_failure =
                                        format!("VERIFY FAILED: typed result rendering: {error:#}");
                                    continue;
                                }
                            };
                            let rules = results::execution_rules(
                                step,
                                &execution,
                                ctx.order_sensitive_default,
                                ctx.float_epsilon,
                            );
                            let pending_legacy = expected.golden.as_ref().is_some_and(|golden| {
                                golden
                                    .expanded
                                    .blocks
                                    .iter()
                                    .any(|block| matches!(block, golden::Block::Legacy { .. }))
                            });
                            let mut expected = expected.clone();
                            if !pending_legacy
                                && let Err(error) = fixture_context::render_expected_for_execution(
                                    &step.sql,
                                    &mut expected,
                                    &case.expected_variables,
                                    &case.namespace_rewrites,
                                    &execution.result_statements,
                                )
                            {
                                last_failure =
                                    format!("VERIFY FAILED: expected metadata binding: {error:#}");
                                evidence.record_failure(serde_json::json!({"class":"mismatch","error_code":null,"statement_index":step.query_number,"actual_digest":results::golden_digest_by_rules(&actual_golden.expanded,&rules).expect("rendered golden digest")}));
                                break;
                            }
                            let Some(expected_golden) = expected.golden.as_ref() else {
                                last_failure =
                                    "VERIFY FAILED: expected result lacks golden blocks".into();
                                continue;
                            };
                            let mut expected_blocks = expected_golden.expanded.blocks.clone();
                            if step.meta.normalize_explain_timing {
                                for block in &mut expected_blocks {
                                    if let golden::Block::Typed { rows, .. } = block {
                                        *rows = normalize_explain_timing_rows(rows);
                                    }
                                }
                            }
                            let compared = golden::execution::compare_result_blocks(
                                &expected_blocks,
                                &actual_golden.expanded.blocks,
                                &rules,
                            );
                            let same = compared.is_ok();
                            let reason = compared
                                .err()
                                .map(|difference| difference.to_string())
                                .unwrap_or_default();
                            evidence.record(step, "result_set", same, serde_json::json!({"float_epsilon":epsilon,"order_sensitive":rules.iter().any(|rules| rules.ordered),"rules":rules,"explain_rewritten":false}));
                            if !same {
                                evidence.record_failure(
                                    serde_json::json!({"class":if pending_legacy {"error"}else{"mismatch"},"reason":if pending_legacy {Some("legacy_pending_conversion")}else{None},"error":reason,"error_code":null,"statement_index":step.query_number,"actual_digest":results::golden_digest_by_rules(&actual_golden.expanded,&rules).expect("rendered golden has a digest")}),
                                );
                            }
                            if same {
                                if let Err(reason) = verify_statement_observations(
                                    step,
                                    sql_outcome.as_ref(),
                                    attempt,
                                    step_deadline,
                                    &target_session,
                                    abort,
                                    evidence,
                                ) {
                                    last_failure = format!("VERIFY FAILED: {reason}");
                                    break;
                                }
                                if let Some(output) = &ctx.verified_step_output
                                    && matches!(
                                        expected_blocks.as_slice(),
                                        [golden::Block::Typed { .. }]
                                    )
                                    && let Err(error) = output.notify(
                                        &ctx.suite_name,
                                        &case.case_id,
                                        step.query_number,
                                        sql_outcome.as_ref(),
                                        ctx.preview_lines,
                                    )
                                {
                                    let _ = writeln!(
                                        log,
                                        "    Verified-step observation unavailable: {error:#}"
                                    );
                                }
                                passed_execution = Some(execution);
                                break;
                            }
                            last_failure = format!("VERIFY FAILED: {}", reason);
                        } else if step_allows_missing_expected_result(step) {
                            if let Err(reason) = verify_statement_observations(
                                step,
                                sql_outcome.as_ref(),
                                attempt,
                                step_deadline,
                                &target_session,
                                abort,
                                evidence,
                            ) {
                                last_failure = format!("VERIFY FAILED: {reason}");
                                break;
                            }
                            passed_execution = Some(execution);
                            break;
                        } else if let Some(path) = &case_path {
                            if path.exists() {
                                last_failure = format!(
                                    "missing expected result section for step {} in {}",
                                    step.query_number,
                                    path.display()
                                );
                            } else {
                                last_failure =
                                    format!("missing expected result file: {}", path.display());
                            }
                            evidence.record_failure(serde_json::json!({
                                "class":"error", "error_code":null,
                                "statement_index":step.query_number, "actual_digest":null,
                                "error":last_failure
                            }));
                        } else {
                            last_failure = "missing result_dir in verify mode".to_string();
                            evidence.record_failure(serde_json::json!({
                                "class":"error", "error_code":null,
                                "statement_index":step.query_number, "actual_digest":null,
                                "error":last_failure
                            }));
                        }
                    }

                    if attempt + 1 < retry_count {
                        let _ = writeln!(
                            log,
                            "    ⏳ retrying attempt {}/{} after {}ms: {}",
                            attempt + 2,
                            retry_count,
                            retry_interval.as_millis(),
                            last_failure
                        );
                        sleep(
                            retry_interval.min(
                                ctx.work_deadline()
                                    .saturating_duration_since(Instant::now()),
                            ),
                        );
                    }
                }

                target_session.set_gate(None);
                if let (Some(replay), Some(inputs)) = (&mut replay, &inputs) {
                    stopped_outside_sql =
                        passed_execution.is_none() && !matched_expected_error && !answered_by_sql;
                    case_failed |= replay
                        .finish_step(inputs, evidence, &mut log)
                        .is_none_or(|report| report.outcome.failed());
                }
                if answered_by_sql {
                    // The comparison above holds the verdict on this step.
                } else if step.meta.has_error_expectation() {
                    expected_error_completion = Some((matched_expected_error, last_failure));
                } else if let Some(execution) = passed_execution {
                    if let Err(error) = run_post_step_server_actions(
                        step,
                        ctx,
                        step_deadline,
                        &mut target_session,
                        &mut publication_catalog_fault_guard,
                        &mut log,
                    ) {
                        case_failed = true;
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            format!("post-step server action failed: {error:#}"),
                        );
                        let _ = writeln!(log, "    ❌ {error:#}");
                        lifecycle.finish_failed_step(step, evidence, &mut log);
                        finish_publication_catalog_fault(
                            &mut publication_catalog_fault_guard,
                            step.query_number,
                            evidence,
                            &mut log,
                        );
                        if !retire_unissued_step_role_launches(
                            ctx,
                            case,
                            step.query_number,
                            abort,
                            evidence,
                            &mut log,
                        ) {
                            break;
                        }
                        cleanup_only = true;
                        continue;
                    }
                    if step.meta.iceberg_orphan_fixture_absent {
                        let Some(fixture) = orphan_fixture.as_ref() else {
                            case_failed = true;
                            evidence.record_independent_failure(
                                Some(step.query_number),
                                "orphan fixture was not installed before the absence check".into(),
                            );
                            let _ = writeln!(log, "    ❌ orphan fixture was not installed");
                            lifecycle.finish_failed_step(step, evidence, &mut log);
                            finish_publication_catalog_fault(
                                &mut publication_catalog_fault_guard,
                                step.query_number,
                                evidence,
                                &mut log,
                            );
                            if !retire_unissued_step_role_launches(
                                ctx,
                                case,
                                step.query_number,
                                abort,
                                evidence,
                                &mut log,
                            ) {
                                break;
                            }
                            cleanup_only = true;
                            continue;
                        };
                        let absent_result = fixture.assert_absent();
                        evidence.record(
                            step,
                            "iceberg_orphan_absent",
                            absent_result.is_ok(),
                            serde_json::json!({}),
                        );
                        if let Err(error) = absent_result {
                            case_failed = true;
                            let _ = writeln!(log, "    ❌ {error:#}");
                            lifecycle.finish_failed_step(step, evidence, &mut log);
                            finish_publication_catalog_fault(
                                &mut publication_catalog_fault_guard,
                                step.query_number,
                                evidence,
                                &mut log,
                            );
                            if !retire_unissued_step_role_launches(
                                ctx,
                                case,
                                step.query_number,
                                abort,
                                evidence,
                                &mut log,
                            ) {
                                break;
                            }
                            cleanup_only = true;
                            continue;
                        }
                        let _ = writeln!(log, "    @iceberg_orphan_fixture_absent PASS");
                    }
                    {
                        let be_log_ok = run_be_log_directives_for_successful_step(
                            step,
                            &ctx.cluster_owner,
                            &be_log_snapshot,
                            &mut log,
                        );
                        if step.meta.has_be_log_directives() {
                            evidence.record(
                                step,
                                "be_log",
                                be_log_ok.is_ok(),
                                serde_json::json!({}),
                            );
                        }
                        let be_log_ok = match be_log_ok {
                            Ok(()) => true,
                            Err(reason) => {
                                let _ = writeln!(log, "    ❌ FAIL: {reason}");
                                case_failed = true;
                                false
                            }
                        };
                        let (domain_oracles_ok, _) = run_successful_step_domain_oracles(
                            step,
                            (ctx, case),
                            &mut target_session,
                            primary_case_db,
                            epsilon,
                            evidence,
                            &mut log,
                        );
                        if !domain_oracles_ok {
                            case_failed = true;
                        }
                        // @explain_*: issue EXPLAIN VERBOSE and assert substrings.
                        let explain_requested = !step.meta.explain_contains.is_empty()
                            || !step.meta.explain_not_contains.is_empty();
                        let explain_ok = if explain_requested {
                            match run_explain_directive_checks(
                                step,
                                &mut target_session,
                                ctx.query_timeout,
                                &ctx.rewrite_explain_contains_as_not_contains,
                                &mut log,
                            ) {
                                Ok(()) => true,
                                Err(msg) => {
                                    case_failed = true;
                                    let _ = writeln!(log, "    ❌ {}", msg);
                                    false
                                }
                            }
                        } else {
                            true
                        };
                        for kind in ["explain_contains", "explain_not_contains"] {
                            if results_record::required(step).contains(&kind) {
                                evidence.record(step, kind, explain_ok, serde_json::json!({"explain_rewritten":!ctx.rewrite_explain_contains_as_not_contains.is_empty()}));
                            }
                        }
                        if explain_ok && be_log_ok {
                            if !ctx.verify_enabled {
                                let _ = writeln!(
                                    log,
                                    "    ✅ PASS (verify disabled) ({:.2}s)",
                                    execution.elapsed.as_secs_f64()
                                );
                            } else if replay.is_some() {
                                let _ = writeln!(
                                    log,
                                    "    ✅ NovaRocks checks passed ({:.2}s)",
                                    execution.elapsed.as_secs_f64()
                                );
                            } else if step.meta.skip_result_check
                                || step_has_implicit_skip_result(step)
                            {
                                let _ = writeln!(
                                    log,
                                    "    ✅ PASS ({:.2}s, skip_result_check)",
                                    execution.elapsed.as_secs_f64()
                                );
                            } else if expected_results
                                .as_ref()
                                .and_then(|results| results.get(&step.query_number))
                                .is_some()
                            {
                                let _ = writeln!(
                                    log,
                                    "    ✅ PASS ({:.2}s, rows={})",
                                    execution.elapsed.as_secs_f64(),
                                    execution.rows.len()
                                );
                                for row in execution.rows.iter().take(ctx.preview_lines) {
                                    let _ = writeln!(log, "    {:?}", row);
                                }
                            } else {
                                let _ = writeln!(
                                    log,
                                    "    ✅ PASS ({:.2}s, text assertions only)",
                                    execution.elapsed.as_secs_f64()
                                );
                            }
                        }
                    }
                } else {
                    case_failed = true;
                    let _ = writeln!(
                        log,
                        "    ❌ {}",
                        annotate_failure_with_engine_error_code(&last_failure, &last_failure)
                    );
                    if last_failure.contains("result missing")
                        && let Some(execution) = last_execution.as_ref()
                    {
                        let preview = execution.text_output.chars().take(500).collect::<String>();
                        let _ = writeln!(log, "    last result preview: {preview:?}");
                    }
                    if last_failure.starts_with("VERIFY FAILED: ")
                        && expected_results
                            .as_ref()
                            .and_then(|results| results.get(&step.query_number))
                            .is_none()
                        && let Some(execution) = last_execution.as_ref()
                    {
                        match ctx.failure_artifacts.persist_case_actual_result(
                            &ctx.suite_name,
                            &case.case_id,
                            step.query_number,
                            execution,
                        ) {
                            Ok(path) => {
                                let _ = writeln!(
                                    log,
                                    "    complete actual result retained at {}",
                                    path.display()
                                );
                                evidence.artifacts.push(path);
                            }
                            Err(error) => {
                                let _ = writeln!(
                                    log,
                                    "    ⚠️ failed to retain complete actual result: {error:#}"
                                );
                            }
                        }
                    }
                    if let (Some(expected), Some(execution)) = (
                        expected_results
                            .as_ref()
                            .and_then(|results| results.get(&step.query_number)),
                        last_execution.as_ref(),
                    ) && last_failure.starts_with("VERIFY FAILED: ")
                    {
                        let root = mismatch_artifact_root(ctx, &mut log);
                        let artifact_id = format!("{}-query{}", case.case_id, step.query_number);
                        let reason = last_failure
                            .trim_start_matches("VERIFY FAILED: ")
                            .to_string();
                        let mut bound_expected = expected.clone();
                        if let Err(error) = fixture_context::render_expected_for_execution(
                            &step.sql,
                            &mut bound_expected,
                            &case.expected_variables,
                            &case.namespace_rewrites,
                            &execution.result_statements,
                        ) {
                            let _ = writeln!(
                                log,
                                "    expected metadata binding failed while retaining mismatch: {error:#}"
                            );
                        }
                        if let (Some(root), Some(expected_golden), Ok(actual_golden)) = (
                            root.as_ref(),
                            bound_expected.golden.as_ref(),
                            results::execution_golden(step, execution),
                        ) {
                            match write_mismatch_artifacts(MismatchArtifacts {
                                root_dir: root,
                                suite_name: &ctx.suite_name,
                                artifact_id: &artifact_id,
                                expected: &expected_golden.expanded,
                                actual: &actual_golden.expanded,
                                reason: &reason,
                            }) {
                                Ok(path) => evidence.artifacts.push(path),
                                Err(exc) => {
                                    let _ = writeln!(
                                        log,
                                        "    ⚠️ failed to write mismatch artifacts: {exc}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
            Mode::Record => {
                // Optional ordinary-record oracles may still have an
                // original Legacy section that migration must prove.
                let existing_legacy = ctx.convert_legacy
                    && expected_results
                        .as_ref()
                        .and_then(|sets| sets.get(&step.query_number))
                        .and_then(|set| set.golden.as_ref())
                        .is_some_and(|section| {
                            section
                                .source
                                .blocks
                                .iter()
                                .any(|block| matches!(block, golden::Block::Legacy { .. }))
                        });
                let should_record_step = step_requires_recorded_result(step) || existing_legacy;
                let retry_count = step_retry_count(step);
                let retry_interval = step_retry_interval(step);
                let mut matched_expected_error = false;
                let mut recorded_execution: Option<QueryExecution> = None;
                let mut last_failure = String::new();

                for attempt in 0..retry_count {
                    evidence.begin_attempt();
                    let SqlStepOutcome(ok, execution, err_msg, failure_origin, sql_outcome) =
                        execute_case_step(CaseStepDispatch {
                            ctx,
                            case,
                            evidence,
                            step,
                            case_target_conn: &case_target_conn,
                            target_session: &mut target_session,
                            publication_service_hold: &mut publication_service_hold,
                            publication_catalog_fault_guard: &mut publication_catalog_fault_guard,
                            step_deadline,
                            fault_deadline: be_log_snapshot.evidence_deadline(),
                            selected_control: selected_control.map(|control| {
                                (control, attempt, ctx.controls.as_ref().unwrap().deadline)
                            }),
                            lifecycle: &mut lifecycle,
                            log: &mut log,
                        });
                    evidence.observe_origin(failure_origin);
                    if let Some(outcome) = &sql_outcome {
                        evidence.diagnostics.push(serde_json::json!({
                            "step":step.query_number,"outer_attempt":attempt,"kind":"sql_execution_outcome",
                            "details":outcome.evidence(),
                        }));
                    }
                    if ctx.convert_legacy
                        && !ok
                        && let Some(partial) = execution.as_ref()
                    {
                        match ctx.failure_artifacts.persist_case_partial_result(
                            &ctx.suite_name,
                            &case.case_id,
                            step.query_number,
                            partial,
                        ) {
                            Ok(path) => {
                                let _ = writeln!(
                                    log,
                                    "    incomplete statement results retained for diagnostics only: {}",
                                    path.display()
                                );
                                evidence.artifacts.push(path);
                            }
                            Err(error) => {
                                let _ = writeln!(
                                    log,
                                    "    failed to retain incomplete statement results: {error:#}"
                                );
                            }
                        }
                    }
                    if step.meta.publication_service_hold.is_some()
                        && err_msg.starts_with("FAIL (runner service hold")
                    {
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            format!("runner service hold failed: {err_msg}"),
                        );
                    }
                    let elapsed = execution
                        .as_ref()
                        .map(|result| result.elapsed)
                        .unwrap_or_default();
                    case_elapsed += elapsed;

                    if !ok
                        && execution_failure_is_infrastructure(failure_origin)
                        && (ctx.convert_legacy || step.meta.has_error_expectation())
                    {
                        case_failed = true;
                        conversion_infrastructure_failed |= ctx.convert_legacy;
                        last_failure = format!("target infrastructure failure: {err_msg}");
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            last_failure.clone(),
                        );
                        if step.meta.has_error_expectation() {
                            evidence.record(
                                step,
                                "expected_error",
                                false,
                                serde_json::json!({"failure_origin":"infrastructure", "sql_outcome":sql_outcome.as_ref().map(SqlExecutionOutcome::evidence)}),
                            );
                        }
                        // No retry or ordinary successor may turn this original
                        // infrastructure failure into an expected SQL error.
                        break;
                    }

                    if let Some(expected_result) = evaluate_expected_error_outcome(
                        &step.meta,
                        ok,
                        &err_msg,
                        sql_outcome.as_ref(),
                    ) {
                        evidence.record(
                            step,
                            "expected_error",
                            expected_result.is_ok(),
                            serde_json::json!({"sql_outcome":sql_outcome.as_ref().map(SqlExecutionOutcome::evidence)}),
                        );
                        if expected_result.is_err() {
                            evidence.record_failure(
                                serde_json::json!({"class":"error", "error_code":extract_engine_error_code(&err_msg).or_else(|| extract_sql_error_code(&err_msg)), "statement_index":step.query_number, "actual_digest":null}),
                            );
                        }
                        if let Err(reason) = expected_result {
                            if ctx.convert_legacy
                                && !ok
                                && (shell::is_shell_step(&step.sql)
                                    || failure_origin != Some(ExecutionFailureOrigin::Statement))
                            {
                                conversion_infrastructure_failed = true;
                            }
                            last_failure = reason;
                        } else {
                            match verify_statement_observations(
                                step,
                                sql_outcome.as_ref(),
                                attempt,
                                step_deadline,
                                &target_session,
                                abort,
                                evidence,
                            ) {
                                Ok(()) => {
                                    matched_expected_error = true;
                                    last_failure = err_msg.clone();
                                }
                                Err(reason) => {
                                    last_failure = format!(
                                        "VERIFY FAILED: {reason} (matched SQL error: {err_msg})"
                                    );
                                }
                            }
                            break;
                        }
                    } else if !ok || execution.is_none() {
                        if ctx.convert_legacy
                            && (shell::is_shell_step(&step.sql)
                                || failure_origin != Some(ExecutionFailureOrigin::Statement))
                        {
                            conversion_infrastructure_failed = true;
                        }
                        last_failure = format!("record source execute failed: {}", err_msg);
                        evidence.record_failure(serde_json::json!({
                            "class":"error", "error_code":extract_engine_error_code(&err_msg).or_else(|| extract_sql_error_code(&err_msg)),
                            "statement_index":step.query_number, "actual_digest":null,
                            "error":last_failure
                        }));
                    } else {
                        let Some(execution) = execution else {
                            unreachable!("checked above");
                        };
                        if let Err(reason) =
                            verify_update_count(step, sql_outcome.as_ref(), evidence)
                        {
                            last_failure = format!("VERIFY FAILED: {reason}");
                            // The statement already succeeded. Repeating it could
                            // change both the data and the observed completion.
                            break;
                        }
                        let (assertions_ok, assertions_reason) =
                            verify_text_assertions(step, &execution);
                        if results_record::required(step).contains(&"text_assertions") {
                            evidence.record(
                                step,
                                "text_assertions",
                                assertions_ok,
                                serde_json::json!({}),
                            );
                        }
                        if !assertions_ok {
                            last_failure = format!("VERIFY FAILED: {}", assertions_reason);
                        }
                        let conversion_matches = if ctx.convert_legacy
                            && should_record_step
                            && (attempt + 1 < retry_count
                                || !step.meta.statement_stats.is_empty()
                                || !step.meta.statement_detail.is_empty())
                        {
                            match expected_results
                                .as_ref()
                                .and_then(|sets| sets.get(&step.query_number))
                            {
                                Some(expected) => match conversion_record_for_execution(
                                    ctx, case, step, &execution, expected,
                                ) {
                                    Ok(_) => true,
                                    Err(error) => {
                                        last_failure = format!(
                                            "VERIFY FAILED: original conversion proof: {error:#}"
                                        );
                                        false
                                    }
                                },
                                // No original section means no new comparison or
                                // retry policy. Final recording retains its exact
                                // missing-expectation error instead of inventing one.
                                None => true,
                            }
                        } else {
                            true
                        };
                        if (assertions_ok && conversion_matches)
                            || (ctx.convert_legacy && attempt + 1 == retry_count)
                        {
                            if !assertions_ok {
                                case_failed = true;
                                evidence.record_failure(serde_json::json!({"class":"error","error":last_failure,"statement_index":step.query_number}));
                                let _ = writeln!(log, "    ❌ {last_failure}");
                            }
                            if assertions_ok
                                && conversion_matches
                                && let Err(reason) = verify_statement_observations(
                                    step,
                                    sql_outcome.as_ref(),
                                    attempt,
                                    step_deadline,
                                    &target_session,
                                    abort,
                                    evidence,
                                )
                            {
                                last_failure = format!("VERIFY FAILED: {reason}");
                                break;
                            }
                            recorded_execution = Some(execution);
                            break;
                        }
                    }

                    if conversion_infrastructure_failed || (ctx.convert_legacy && !ok) {
                        break;
                    }
                    if attempt + 1 < retry_count {
                        let _ = writeln!(
                            log,
                            "    ⏳ retrying attempt {}/{} after {}ms: {}",
                            attempt + 2,
                            retry_count,
                            retry_interval.as_millis(),
                            last_failure
                        );
                        sleep(
                            retry_interval.min(
                                ctx.work_deadline()
                                    .saturating_duration_since(Instant::now()),
                            ),
                        );
                    }
                }

                let expected_error_be_log_ok =
                    if ctx.convert_legacy && step.meta.has_error_expectation() {
                        true
                    } else if matched_expected_error {
                        match run_be_log_directives_for_successful_step(
                            step,
                            &ctx.cluster_owner,
                            &be_log_snapshot,
                            &mut log,
                        ) {
                            Ok(()) => true,
                            Err(reason) => {
                                case_failed = true;
                                evidence.record_expected_error_log(step, true, false);
                                last_failure = reason;
                                false
                            }
                        }
                    } else {
                        true
                    };

                if step.meta.has_error_expectation() {
                    if ctx.convert_legacy {
                        expected_error_completion = Some((matched_expected_error, last_failure));
                    } else {
                        if matched_expected_error && expected_error_be_log_ok {
                            let _ = writeln!(
                                log,
                                "    ✅ RECORDED EXPECTED ERROR: {} {}",
                                expected_error_expectation_label(&step.meta),
                                last_failure
                            );
                        } else {
                            case_failed = true;
                            let _ = writeln!(log, "    ❌ {}", last_failure);
                        }
                    }
                } else if let Some(execution) = recorded_execution {
                    if let Err(error) = run_post_step_server_actions(
                        step,
                        ctx,
                        step_deadline,
                        &mut target_session,
                        &mut publication_catalog_fault_guard,
                        &mut log,
                    ) {
                        case_failed = true;
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            format!("post-step server action failed: {error:#}"),
                        );
                        let _ = writeln!(log, "    ❌ {error:#}");
                        lifecycle.finish_failed_step(step, evidence, &mut log);
                        finish_publication_catalog_fault(
                            &mut publication_catalog_fault_guard,
                            step.query_number,
                            evidence,
                            &mut log,
                        );
                        if !retire_unissued_step_role_launches(
                            ctx,
                            case,
                            step.query_number,
                            abort,
                            evidence,
                            &mut log,
                        ) {
                            break;
                        }
                        cleanup_only = true;
                        continue;
                    }
                    if step.meta.iceberg_orphan_fixture_absent {
                        let Some(fixture) = orphan_fixture.as_ref() else {
                            case_failed = true;
                            evidence.record_independent_failure(
                                Some(step.query_number),
                                "orphan fixture was not installed before the absence check".into(),
                            );
                            let _ = writeln!(log, "    ❌ orphan fixture was not installed");
                            lifecycle.finish_failed_step(step, evidence, &mut log);
                            finish_publication_catalog_fault(
                                &mut publication_catalog_fault_guard,
                                step.query_number,
                                evidence,
                                &mut log,
                            );
                            if !retire_unissued_step_role_launches(
                                ctx,
                                case,
                                step.query_number,
                                abort,
                                evidence,
                                &mut log,
                            ) {
                                break;
                            }
                            cleanup_only = true;
                            continue;
                        };
                        let absent_result = fixture.assert_absent();
                        evidence.record(
                            step,
                            "iceberg_orphan_absent",
                            absent_result.is_ok(),
                            serde_json::json!({}),
                        );
                        if let Err(error) = absent_result {
                            case_failed = true;
                            let _ = writeln!(log, "    ❌ {error:#}");
                            lifecycle.finish_failed_step(step, evidence, &mut log);
                            finish_publication_catalog_fault(
                                &mut publication_catalog_fault_guard,
                                step.query_number,
                                evidence,
                                &mut log,
                            );
                            if !retire_unissued_step_role_launches(
                                ctx,
                                case,
                                step.query_number,
                                abort,
                                evidence,
                                &mut log,
                            ) {
                                break;
                            }
                            cleanup_only = true;
                            continue;
                        }
                        let _ = writeln!(log, "    @iceberg_orphan_fixture_absent PASS");
                    }
                    {
                        let be_log_ok = {
                            match run_be_log_directives_for_successful_step(
                                step,
                                &ctx.cluster_owner,
                                &be_log_snapshot,
                                &mut log,
                            ) {
                                Ok(()) => true,
                                Err(reason) => {
                                    case_failed = true;
                                    evidence.record(step, "be_log", false, serde_json::json!({}));
                                    let _ = writeln!(log, "    ❌ FAIL: {reason}");
                                    false
                                }
                            }
                        };
                        let domain_oracle_stopped_conversion = if ctx.convert_legacy {
                            let (domain_oracles_ok, stop_conversion) =
                                run_successful_step_domain_oracles(
                                    step,
                                    (ctx, case),
                                    &mut target_session,
                                    primary_case_db,
                                    epsilon,
                                    evidence,
                                    &mut log,
                                );
                            case_failed |= !domain_oracles_ok;
                            conversion_infrastructure_failed |= stop_conversion;
                            stop_conversion
                        } else {
                            false
                        };
                        if domain_oracle_stopped_conversion {
                            match ctx.failure_artifacts.persist_case_actual_result(
                                &ctx.suite_name,
                                &case.case_id,
                                step.query_number,
                                &execution,
                            ) {
                                Ok(path) => evidence.artifacts.push(path),
                                Err(error) => {
                                    let _ = writeln!(
                                        log,
                                        "    failed to retain primary query after domain oracle stop: {error:#}"
                                    );
                                }
                            }
                        }
                        // @explain_*: validate during record too.
                        let explain_ok = !domain_oracle_stopped_conversion
                            && be_log_ok
                            && if !step.meta.explain_contains.is_empty()
                                || !step.meta.explain_not_contains.is_empty()
                            {
                                match run_explain_directive_checks(
                                    step,
                                    &mut target_session,
                                    ctx.query_timeout,
                                    &ctx.rewrite_explain_contains_as_not_contains,
                                    &mut log,
                                ) {
                                    Ok(()) => {
                                        for kind in ["explain_contains", "explain_not_contains"] {
                                            if results_record::required(step).contains(&kind) {
                                                evidence.record(step, kind, true, serde_json::json!({"explain_rewritten":!ctx.rewrite_explain_contains_as_not_contains.is_empty()}));
                                            }
                                        }
                                        true
                                    }
                                    Err(msg) => {
                                        case_failed = true;
                                        for kind in ["explain_contains", "explain_not_contains"] {
                                            if results_record::required(step).contains(&kind) {
                                                evidence.record(step, kind, false, serde_json::json!({"explain_rewritten":!ctx.rewrite_explain_contains_as_not_contains.is_empty()}));
                                            }
                                        }
                                        let _ = writeln!(log, "    ❌ {}", msg);
                                        false
                                    }
                                }
                            } else {
                                true
                            };
                        if !domain_oracle_stopped_conversion && (explain_ok || ctx.convert_legacy) {
                            if should_record_step {
                                let recorded = if ctx.convert_legacy {
                                    expected_results
                                        .as_ref()
                                        .and_then(|sets| sets.get(&step.query_number))
                                        .context("conversion requires an existing golden section")
                                        .and_then(|expected| {
                                            conversion_record_for_execution(
                                                ctx, case, step, &execution, expected,
                                            )
                                        })
                                } else {
                                    results::execution_golden(step, &execution).and_then(|golden| {
                                        let mut set = results::project_golden_blocks(
                                            &golden.expanded.blocks,
                                        )?;
                                        set.golden = Some(golden);
                                        Ok(set)
                                    })
                                };
                                if ctx.convert_legacy {
                                    evidence.record(
                                        step,
                                        "legacy_conversion",
                                        recorded.is_ok(),
                                        serde_json::json!({"retained_original":recorded.is_err()}),
                                    );
                                }
                                match recorded {
                                    Ok(set) => {
                                        recorded_results.insert(step.query_number, set);
                                    }
                                    Err(error) => {
                                        case_failed = true;
                                        let _ = writeln!(
                                            log,
                                            "    ❌ typed golden recording failed: {error:#}"
                                        );
                                        let actual_digest =
                                            results::execution_golden(step, &execution)
                                                .and_then(|golden| {
                                                    results::golden_actual_digest(
                                                        &golden.expanded,
                                                        step.meta
                                                            .order_sensitive
                                                            .unwrap_or(ctx.order_sensitive_default),
                                                    )
                                                })
                                                .ok();
                                        evidence.record_failure(serde_json::json!({"class":"error","error":format!("typed golden recording failed: {error:#}"),"statement_index":step.query_number,"actual_digest":actual_digest}));
                                        match ctx.failure_artifacts.persist_case_actual_result(
                                            &ctx.suite_name,
                                            &case.case_id,
                                            step.query_number,
                                            &execution,
                                        ) {
                                            Ok(path) => {
                                                evidence.artifacts.push(path);
                                            }
                                            Err(error) => {
                                                let _ = writeln!(
                                                    log,
                                                    "    failed to retain conversion actual: {error:#}"
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                            if step.meta.skip_result_check || step_has_implicit_skip_result(step) {
                                let _ = writeln!(
                                    log,
                                    "    ✅ STEP RECORDED ({:.2}s, skip_result_check)",
                                    execution.elapsed.as_secs_f64()
                                );
                            } else {
                                let _ = writeln!(
                                    log,
                                    "    ✅ STEP RECORDED ({:.2}s, rows={})",
                                    execution.elapsed.as_secs_f64(),
                                    execution.rows.len()
                                );
                            }
                        }
                    }
                } else {
                    case_failed = true;
                    let _ = writeln!(log, "    ❌ {}", last_failure);
                }
            }
        }

        if let Some((matched_expected_error, last_failure)) = expected_error_completion {
            let expected_ok = finish_expected_error_step(
                step,
                matched_expected_error,
                &last_failure,
                &ctx.cluster_owner,
                &be_log_snapshot,
                &mut log,
            );
            evidence.record_expected_error_log(step, matched_expected_error, expected_ok);
            if !expected_ok {
                case_failed = true;
            } else {
                let (graph_ok, stop_conversion) =
                    check_mv_rest_document_graph(step, ctx, evidence, &mut log);
                case_failed |= !graph_ok;
                conversion_infrastructure_failed |= stop_conversion;
                // A durable maintenance error can intentionally be
                // followed by an FE restart.  In particular cleanup
                // response-loss cases must prove startup reconciles
                // the frozen prepared batch rather than merely
                // returning the expected client error.
                if let Err(error) = run_post_step_server_actions(
                    step,
                    ctx,
                    step_deadline,
                    &mut target_session,
                    &mut publication_catalog_fault_guard,
                    &mut log,
                ) {
                    case_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        format!("post-step server action failed: {error:#}"),
                    );
                    let _ = writeln!(log, "    ❌ {error:#}");
                    lifecycle.finish_failed_step(step, evidence, &mut log);
                    finish_publication_catalog_fault(
                        &mut publication_catalog_fault_guard,
                        step.query_number,
                        evidence,
                        &mut log,
                    );
                    if !retire_unissued_step_role_launches(
                        ctx,
                        case,
                        step.query_number,
                        abort,
                        evidence,
                        &mut log,
                    ) {
                        break;
                    }
                    cleanup_only = true;
                    continue;
                }
                if step.meta.iceberg_orphan_fixture_absent {
                    let Some(fixture) = orphan_fixture.as_ref() else {
                        case_failed = true;
                        evidence.record_independent_failure(
                            Some(step.query_number),
                            "orphan fixture was not installed before the absence check".into(),
                        );
                        let _ = writeln!(log, "    ❌ orphan fixture was not installed");
                        lifecycle.finish_failed_step(step, evidence, &mut log);
                        finish_publication_catalog_fault(
                            &mut publication_catalog_fault_guard,
                            step.query_number,
                            evidence,
                            &mut log,
                        );
                        if !retire_unissued_step_role_launches(
                            ctx,
                            case,
                            step.query_number,
                            abort,
                            evidence,
                            &mut log,
                        ) {
                            break;
                        }
                        cleanup_only = true;
                        continue;
                    };
                    let absent_result = fixture.assert_absent();
                    evidence.record(
                        step,
                        "iceberg_orphan_absent",
                        absent_result.is_ok(),
                        serde_json::json!({}),
                    );
                    if let Err(error) = absent_result {
                        case_failed = true;
                        let _ = writeln!(log, "    ❌ {error:#}");
                        lifecycle.finish_failed_step(step, evidence, &mut log);
                        finish_publication_catalog_fault(
                            &mut publication_catalog_fault_guard,
                            step.query_number,
                            evidence,
                            &mut log,
                        );
                        if !retire_unissued_step_role_launches(
                            ctx,
                            case,
                            step.query_number,
                            abort,
                            evidence,
                            &mut log,
                        ) {
                            break;
                        }
                        cleanup_only = true;
                        continue;
                    }
                    let _ = writeln!(log, "    @iceberg_orphan_fixture_absent PASS");
                }
                let be_log_result = run_be_log_directives_for_successful_step(
                    step,
                    &ctx.cluster_owner,
                    &be_log_snapshot,
                    &mut log,
                );
                evidence.record_expected_error_log(step, true, be_log_result.is_ok());
                if let Err(reason) = be_log_result {
                    case_failed = true;
                    let _ = writeln!(log, "    ❌ FAIL: {reason}");
                }
            }
        }

        if case_failed {
            // Freeze the first failing statement's server logs before fault
            // guards, resource convergence, case cleanup, or later cases can
            // add unrelated lifecycle traffic.
            preserve_case_failure_snapshot(ctx, &case.case_id, Some(step.query_number), &mut log);
        }

        if !finish_publication_catalog_fault(
            &mut publication_catalog_fault_guard,
            step.query_number,
            evidence,
            &mut log,
        ) {
            case_failed = true;
            conversion_infrastructure_failed = true;
        }

        let (lifecycle_ok, mut structured_lifecycle_observation) = lifecycle.finish(
            step,
            evidence,
            &mut log,
            step.meta.query_lifecycle_structured_assertion.is_some(),
        );
        if !lifecycle_ok {
            case_failed = true;
            conversion_infrastructure_failed = true;
            preserve_case_failure_snapshot(ctx, &case.case_id, Some(step.query_number), &mut log);
        }

        if let Some(baseline) = resource_baseline {
            let convergence_deadline = ctx.controls.as_ref().map_or(
                Instant::now() + Duration::from_secs(30),
                |controls| {
                    controls
                        .deadline
                        .min(Instant::now() + Duration::from_secs(30))
                },
            );
            let resource_result = ctx
                .cluster_owner
                .lock()
                .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))
                .and_then(|mut cluster_owner| {
                    cluster_owner
                        .await_query_execution_resource_convergence(&baseline, convergence_deadline)
                });
            match resource_result {
                Ok(()) => {
                    let _ = writeln!(
                        log,
                        "    ✅ query-execution resources converged to the pre-fault baseline"
                    );
                }
                Err(error) => {
                    case_failed = true;
                    conversion_infrastructure_failed = true;
                    evidence.record_independent_failure(
                        Some(step.query_number),
                        format!("query-execution resource convergence failed: {error:#}"),
                    );
                    let _ = writeln!(
                        log,
                        "    ❌ query-execution resource convergence failed: {error:#}"
                    );
                }
            }
        }

        if step.meta.query_lifecycle_structured_assertion.is_some() {
            let assertion_deadline =
                step_deadline.min(Instant::now() + Duration::from_secs(ctx.query_timeout));
            let assertion_result = structured_lifecycle_observation
                .as_ref()
                .context("exact statement lifecycle observation disappeared after the step")
                .and_then(|guard| await_lifecycle_statement_observation(guard, assertion_deadline))
                .and_then(|after| {
                    verify_lifecycle_structured_assertion(&step.meta, &after)?;
                    Ok(after.execution_id)
                });
            evidence.record(
                step,
                "runtime_lifecycle",
                assertion_result.is_ok(),
                serde_json::json!({}),
            );
            match assertion_result {
                Ok(execution_id) => {
                    let _ = writeln!(
                        log,
                        "    ✅ structured lifecycle assertion passed execution_id={execution_id:?}"
                    );
                }
                Err(error) => {
                    case_failed = true;
                    let _ = writeln!(
                        log,
                        "    ❌ structured lifecycle assertion failed: {error:#}"
                    );
                }
            }
            if let Some(guard) = structured_lifecycle_observation.as_mut()
                && let Err(error) = guard.drain()
            {
                case_failed = true;
                conversion_infrastructure_failed = true;
                evidence.record_case_cleanup_failure(
                    Some(step.query_number),
                    format!("exact statement lifecycle observation cleanup failed: {error:#}"),
                );
                let _ = writeln!(
                    log,
                    "    ❌ exact statement lifecycle observation cleanup failed: {error:#}"
                );
            }
        }

        if let Some(assertion) = &step.meta.iceberg_view_fixture_unchanged {
            let result = target_session
                .namespace_guard()
                .context("Iceberg view fixture assertion requires a scoped case session")
                .and_then(|guard| {
                    view_fixtures.assert_unchanged(
                        assertion,
                        step.meta.iceberg_view_fixture.is_some(),
                        guard,
                        step_deadline,
                    )
                });
            evidence.record(
                step,
                "iceberg_view_fixture_unchanged",
                result.is_ok(),
                serde_json::json!({}),
            );
            match result {
                Ok(target) => {
                    let _ = writeln!(log, "    @iceberg_view_fixture_unchanged PASS {target}");
                }
                Err(error) => {
                    case_failed = true;
                    conversion_infrastructure_failed = true;
                    let reason = format!("Iceberg view fixture unchanged assertion: {error:#}");
                    evidence.record_independent_failure(Some(step.query_number), reason.clone());
                    let _ = writeln!(log, "    ❌ {reason}");
                }
            }
        }

        if !step.meta.cleanup && Instant::now() >= step_deadline {
            case_failed = true;
            conversion_infrastructure_failed = true;
            evidence.observe_origin(Some(ExecutionFailureOrigin::Infrastructure));
            evidence.record_failure(serde_json::json!({"class":"error", "error":"original SQL invocation work deadline expired", "statement_index":step.query_number}));
            let _ = writeln!(log, "    ❌ original SQL invocation work deadline expired");
        }
        // This step is over even if its selected mode never ran a restart.
        // Any remaining original slot belongs to this step, never its successor.
        if !retire_unissued_step_role_launches(
            ctx,
            case,
            step.query_number,
            abort,
            evidence,
            &mut log,
        ) {
            case_failed = true;
            break;
        }
        let ends_case = match &replay {
            // A difference on a statement that only reads leaves later steps
            // as meaningful as before.
            Some(replay) => {
                replay.stopped().is_some()
                    || conversion_infrastructure_failed
                    || stopped_outside_sql
            }
            None => !ctx.convert_legacy || conversion_infrastructure_failed,
        };
        if case_failed && !cleanup_only && ends_case {
            cleanup_only = true;
            let remaining_cleanup = case
                .steps
                .iter()
                .filter(|candidate| {
                    candidate.query_number > step.query_number && candidate.meta.cleanup
                })
                .count();
            if remaining_cleanup == 0 {
                let _ = writeln!(log, "    ⏭️ skipping remaining steps in {}", case.case_id);
                break;
            }
            let _ = writeln!(
                log,
                "    ⏭️ skipping remaining steps in {}, running {remaining_cleanup} cleanup step(s)",
                case.case_id
            );
        }
    }

    if let Some(windows) = &mut index_windows
        && let Err(error) = windows.release_before(None)
    {
        case_failed = true;
        evidence
            .record_independent_failure(None, format!("release MV first scan control: {error:#}"));
    }
    if let Some(replay) = &replay {
        replay::conclude(replay, &blocked_steps, evidence, &mut log);
    }
    evidence.finish_execution(case_failed);

    if case_failed {
        // Pre-execution failures can break out before the mode dispatch above.
        // The recorder deduplicates this against an earlier statement capture.
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
    }

    for (query_number, error) in fault_cleanup_errors.take() {
        case_failed = true;
        evidence.record_case_cleanup_failure(
            Some(query_number),
            format!("step {query_number} early-exit fault cleanup: {error}"),
        );
        let _ = writeln!(
            log,
            "    ❌ step {query_number} early-exit fault cleanup: {error}"
        );
        preserve_case_failure_snapshot(ctx, &case.case_id, Some(query_number), &mut log);
    }

    // --- cleanup ---
    for (role, closed) in std::iter::once(("target", target_session.finish())) {
        if let Err(error) = closed {
            case_failed = true;
            evidence.record_case_cleanup_failure(
                None,
                format!("{role} Trino client cleanup: {error:#}"),
            );
            let _ = writeln!(log, "    ❌ {role} Trino client cleanup: {error:#}");
        }
    }

    for error in replay.map(replay::CaseReplay::close).unwrap_or_default() {
        case_failed = true;
        let _ = writeln!(log, "    ❌ {error}");
        evidence.record_case_cleanup_failure(None, error);
    }

    case_failed |= !cleanup_case_view_fixtures(
        &mut view_fixtures,
        ctx.cleanup_deadline(),
        evidence,
        &mut log,
    );

    for db_name in case_dbs {
        if let Err(exc) = binding.drop_database(ctx, db_name, "target") {
            case_failed = true;
            evidence.record_case_cleanup_failure(
                None,
                format!("failed to cleanup target case database {db_name}: {exc:#}"),
            );
            let _ = writeln!(
                log,
                "    ❌ failed to cleanup target case database {}: {:#}",
                db_name, exc
            );
        }
    }

    if (!case_failed || ctx.convert_legacy)
        && ctx.mode == Mode::Record
        && (case_requires_result_file || (ctx.convert_legacy && expected_results.is_some()))
        && let Some(path) = case_path.as_ref()
    {
        if let Err(exc) = write_result_file(path, &recorded_results, multi_step) {
            case_failed = true;
            let _ = writeln!(log, "    ❌ failed to write expected result: {}", exc);
        } else {
            let _ = writeln!(log, "    ✅ RECORDED CASE -> {}", path.display());
        }
    }

    if case_failed {
        // Cleanup and record-output failures originate after the earlier
        // capture points. Preserve them here only when this is the case's
        // first failure.
        preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
    }

    let status = if case_failed {
        CaseStatus::Fail
    } else {
        CaseStatus::Pass
    };

    if case_failed {
        match ctx.failure_artifacts.persist_case_diagnostic(
            &ctx.suite_name,
            &case.case_id,
            &case.source_file,
            case_path.as_deref(),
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
    }

    if case_failed && ctx.fail_fast {
        abort.store(true, Ordering::Relaxed);
    }

    CaseOutcome {
        case_id: case.case_id.clone(),
        status,
        elapsed: case_elapsed,
        log,
    }
}

// ---------------------------------------------------------------------------
// Per-suite execution (init -> parallel cases -> cleanup)
// ---------------------------------------------------------------------------

/// Render every unparseable case file as a failing case of the suite, so a
/// metadata error is attributed to its own case instead of hiding the rest.
fn load_failure_outcomes(suite_name: &str, failures: &[CaseLoadFailure]) -> Vec<CaseOutcome> {
    failures
        .iter()
        .map(|failure| CaseOutcome {
            case_id: failure.case_id.clone(),
            status: CaseStatus::Fail,
            elapsed: Duration::ZERO,
            log: format!(
                "\n[{}] {} (unloadable)\n    ❌ failed to load {}: {}\n",
                suite_name,
                failure.case_id,
                failure.source_file.display(),
                failure.error,
            ),
        })
        .collect()
}

fn execute_suite_hook(
    ps: &PreparedSuite,
    conn: &ConnectionConfig,
    timeout: u64,
    hook: &SuiteHook,
    label: &str,
) -> Result<()> {
    let cleanup = ps
        .cleanup_hook
        .as_ref()
        .is_some_and(|cleanup| cleanup.path == hook.path);
    let mut namespace_guard = ps.ctx.namespace_guard(conn, cleanup);
    if ps.ctx.fixture_manifest.has_preconfigured_catalogs() {
        let owned = ps
            .ctx
            .target_conn_base
            .catalog
            .iter()
            .zip(&ps.ctx.target_conn_base.db)
            .map(|(catalog, schema)| (catalog.clone(), schema.clone()))
            .collect();
        namespace_guard = namespace_guard.with_case_scope(owned);
    }
    let deadline = if cleanup {
        ps.ctx.cleanup_deadline()
    } else {
        ps.ctx.work_deadline()
    };
    let sql = match ps.ctx.engine {
        execution_plan::Engine::NovaRocks => hook.sql.clone(),
        execution_plan::Engine::Trino => {
            session::replay::prepare_step(execution_plan::Engine::Trino, &hook.sql, None)?
                .into_iter()
                .filter_map(|statement| statement.submit)
                .collect::<Vec<_>>()
                .join(";\n")
        }
    };
    session::run_trino_sql_scoped_until(conn, timeout, &sql, Some(deadline), Some(namespace_guard))
        .with_context(|| format!("{label} suite hook failed: {}", hook.path.display()))
        .map(|_| ())
}

#[cfg(test)]
fn run_suite_with_hooks(
    ps: &PreparedSuite,
    abort: &AtomicBool,
    stdout_lock: &Mutex<()>,
    mut execute_hook: impl FnMut(&ConnectionConfig, u64, &SuiteHook, &str) -> Result<()>,
) -> SuiteOutcome {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    let schedule = case_schedule::CaseSchedule::new(ps.cases.iter().map(|case| {
        (
            case_schedule::CaseKey::new(&ps.ctx.suite_name, &case.case_id),
            case.sequential,
        )
    }));
    run_batch_with_hooks(
        std::slice::from_ref(ps),
        &schedule,
        &pool,
        abort,
        stdout_lock,
        |_, conn, timeout, hook, role| execute_hook(conn, timeout, hook, role),
    )
    .pop()
    .expect("one suite outcome")
}

fn run_batch_with_hooks(
    suites: &[PreparedSuite],
    schedule: &case_schedule::CaseSchedule,
    pool: &rayon::ThreadPool,
    abort: &AtomicBool,
    stdout_lock: &Mutex<()>,
    mut execute_hook: impl FnMut(&PreparedSuite, &ConnectionConfig, u64, &SuiteHook, &str) -> Result<()>,
) -> Vec<SuiteOutcome> {
    struct ActiveSuite {
        started: Instant,
        outcome: SuiteOutcome,
        init_error: Option<String>,
    }
    let mut active = Vec::with_capacity(suites.len());
    for ps in suites {
        let ctx = &ps.ctx;
        let started = Instant::now();
        let work_deadline_before_start = ctx
            .control_deadline()
            .is_some_and(|deadline| started >= deadline);
        if let Some(recorder) = &ctx.results {
            for failure in &ps.load_failures {
                recorder.load_failure(failure);
            }
        }
        let mut run = ActiveSuite {
            started,
            outcome: SuiteOutcome {
                suite_name: ctx.suite_name.clone(),
                total: ps.cases.len() + ps.load_failures.len(),
                outcomes: load_failure_outcomes(&ctx.suite_name, &ps.load_failures),
                cleanup_errors: Vec::new(),
                wall_time: Duration::ZERO,
                work_deadline_before_start,
            },
            init_error: None,
        };
        // Each engine prepares its own copy of the suite.
        let sides = ps.sides();
        let failed_side = (!work_deadline_before_start)
            .then(|| {
                sides.iter().find_map(|side| {
                    let hook = side.init_hook.as_ref()?;
                    {
                        let _guard = stdout_lock.lock().unwrap();
                        println!(
                            "[{}] running suite init on {}: {}",
                            ctx.suite_name,
                            side.role(),
                            hook.path.display()
                        );
                    }
                    execute_hook(
                        side,
                        &side.ctx.target_admin_conn,
                        ctx.query_timeout,
                        hook,
                        side.role(),
                    )
                    .err()
                    .map(|error| (*side, format!("{error:#}")))
                })
            })
            .flatten();
        if let Some((failed, error)) = failed_side {
            {
                run.init_error = Some(error.clone());
                ctx.failure_artifacts.record_provenance(
                    format!("suite-init/{}", ctx.suite_name),
                    serde_json::json!({"role": failed.role(), "error": error}),
                );
                preserve_suite_failure_snapshot(
                    ctx,
                    &format!("init-{}", failed.role()),
                    stdout_lock,
                );
                // Sides after the failed one never started.
                let started = sides
                    .iter()
                    .position(|side| std::ptr::eq(*side, failed))
                    .expect("the failed side is one of the sides");
                for side in &sides[..=started] {
                    if let Some(cleanup) = &side.cleanup_hook
                        && let Err(error) = execute_hook(
                            side,
                            &side.ctx.target_admin_conn,
                            ctx.query_timeout,
                            cleanup,
                            &format!("{} cleanup after init failure", side.role()),
                        )
                    {
                        run.outcome.cleanup_errors.push(format!(
                            "[{}] {} cleanup after init failure: {error:#}",
                            ctx.suite_name,
                            side.role()
                        ));
                    }
                }
                if let Some(recorder) = &ctx.results {
                    recorder.init_failed(&ps.cases);
                }
                if ctx.fail_fast
                    || ctx
                        .controls
                        .as_ref()
                        .is_some_and(|controls| controls.has_restarts)
                {
                    abort.store(true, Ordering::Relaxed);
                }
                for case in &ps.cases {
                    let mut log =
                        format!("[{}] {}: suite init failed\n", ctx.suite_name, case.case_id);
                    if let Err(error) =
                        retire_unissued_case_role_launches(ctx, case, None, &mut log)
                    {
                        abort.store(true, Ordering::Relaxed);
                        run.outcome.cleanup_errors.push(format!(
                            "retire unissued role launch after suite init failure: {error:#}"
                        ));
                    }
                    run.outcome.outcomes.push(CaseOutcome {
                        case_id: case.case_id.clone(),
                        status: CaseStatus::Fail,
                        elapsed: Duration::ZERO,
                        log,
                    });
                }
            }
        }
        {
            let _guard = stdout_lock.lock().unwrap();
            for outcome in &run.outcome.outcomes {
                print!("{}", outcome.log);
            }
        }
        active.push(run);
    }

    let by_suite = suites
        .iter()
        .enumerate()
        .map(|(index, ps)| (ps.ctx.suite_name.as_str(), index))
        .collect::<BTreeMap<_, _>>();
    let by_case = suites
        .iter()
        .flat_map(|ps| {
            ps.cases
                .iter()
                .map(move |case| ((ps.ctx.suite_name.as_str(), case.case_id.as_str()), case))
        })
        .collect::<BTreeMap<_, _>>();
    let deadline = suites
        .iter()
        .filter_map(|ps| ps.ctx.control_deadline())
        .min();
    let counts = (0..suites.len())
        .map(|_| (AtomicUsize::new(0), AtomicUsize::new(0)))
        .collect::<Vec<_>>();
    let results = schedule.run(
        pool,
        || {
            !abort.load(Ordering::Relaxed)
                && deadline.is_none_or(|deadline| Instant::now() < deadline)
        },
        |key, dispatch| {
            let index = by_suite[key.suite.as_str()];
            if active[index].init_error.is_some() {
                return None;
            }
            let ps = &suites[index];
            let case = by_case[&(key.suite.as_str(), key.stem.as_str())];
            let runs_on = |engine| {
                ps.plans
                    .get(&key.stem)
                    .is_none_or(|plan| plan.engines.contains(&engine))
            };
            let reference = ps
                .reference
                .as_deref()
                .filter(|_| runs_on(execution_plan::Engine::Trino))
                .and_then(|reference| reference.bound_case(&key.stem));
            let outcome = match &reference {
                Some((ctx, case)) if !runs_on(execution_plan::Engine::NovaRocks) => {
                    run_case(ctx, case, None, abort, dispatch)
                }
                _ => {
                    let options = ps
                        .case_defaults
                        .get(&key.stem)
                        .map(|options| ps.ctx.for_case(options, ps.case_references.get(&key.stem)));
                    let peer = reference
                        .as_ref()
                        .map(|(ctx, case)| replay::Peer { ctx, case });
                    run_case(
                        options.as_ref().unwrap_or(&ps.ctx),
                        case,
                        peer,
                        abort,
                        dispatch,
                    )
                }
            };
            let (pass, fail) = &counts[index];
            match outcome.status {
                CaseStatus::Pass => {
                    pass.fetch_add(1, Ordering::Relaxed);
                }
                CaseStatus::Fail => {
                    fail.fetch_add(1, Ordering::Relaxed);
                }
                CaseStatus::Skipped => {}
            }
            let _guard = stdout_lock.lock().unwrap();
            print!("{}", outcome.log);
            if outcome.status != CaseStatus::Skipped {
                println!(
                    "    [{}] progress: pass={}, fail={}, total={}",
                    key.suite,
                    pass.load(Ordering::Relaxed),
                    fail.load(Ordering::Relaxed),
                    active[index].outcome.total,
                );
            }
            Some((index, outcome))
        },
    );
    for (_, result) in results {
        if let Some((index, outcome)) = result {
            active[index].outcome.outcomes.push(outcome);
        }
    }

    suites
        .iter()
        .zip(active)
        .map(|(ps, mut run)| {
            let ctx = &ps.ctx;
            if run.init_error.is_none() && !run.outcome.work_deadline_before_start {
                for side in ps.sides() {
                    let Some(hook) = &side.cleanup_hook else {
                        continue;
                    };
                    {
                        let _guard = stdout_lock.lock().unwrap();
                        println!(
                            "\n[{}] running suite cleanup on {}: {}",
                            ctx.suite_name,
                            side.role(),
                            hook.path.display()
                        );
                    }
                    if let Err(error) = execute_hook(
                        side,
                        &side.ctx.target_admin_conn,
                        ctx.query_timeout,
                        hook,
                        side.role(),
                    ) {
                        preserve_suite_failure_snapshot(
                            ctx,
                            &format!("cleanup-{}", side.role()),
                            stdout_lock,
                        );
                        run.outcome
                            .cleanup_errors
                            .push(format!("[{}] {error:#}", ctx.suite_name));
                    }
                }
            }
            run.outcome.wall_time = run.started.elapsed();
            if let Some(recorder) = &ctx.results {
                recorder.finish(
                    ps,
                    &run.outcome,
                    abort.load(Ordering::Relaxed),
                    run.init_error.as_slice(),
                );
            }
            run.outcome
        })
        .collect()
}

fn case_status_label(status: CaseStatus) -> &'static str {
    match status {
        CaseStatus::Pass => "PASS",
        CaseStatus::Fail => "FAIL",
        CaseStatus::Skipped => "SKIPPED",
    }
}

fn format_case_timings(timings: &[CaseTiming]) -> String {
    let mut out = String::from("\ncase timings (all):\n");
    for timing in timings {
        let _ = writeln!(
            out,
            "  [{}] {} {} {:.2}s",
            timing.suite_name,
            timing.case_id,
            case_status_label(timing.status),
            timing.elapsed.as_secs_f64()
        );
    }
    out
}

/// Run requested coordinator restarts and operator declarations after a successful step.
fn run_post_step_server_actions(
    step: &SqlStep,
    ctx: &SuiteRunContext,
    step_deadline: Instant,
    session: &mut TrinoCaseSession,
    publication_fault: &mut Option<publication_catalog::FixtureFaultGuard>,
    log: &mut String,
) -> Result<()> {
    if step.meta.publication_catalog_fault_timing
        == Some(PublicationCatalogFaultTiming::AfterCoordinatorExit)
    {
        ensure!(
            step.meta.restart_fe_after_step,
            "after-coordinator-exit timing requires the original explicit coordinator restart"
        );
        let mut called = false;
        let namespace_guard = session.namespace_guard().cloned();
        let result = {
            let mut after_exit = || {
                ensure!(
                    !called,
                    "after-coordinator-exit hook was invoked more than once"
                );
                called = true;
                ensure!(
                    publication_fault.is_none(),
                    "publication fault is already armed"
                );
                *publication_fault = Some(arm_publication_catalog_fault(
                    step,
                    ctx,
                    step_deadline,
                    namespace_guard.as_ref(),
                )?);
                Ok(())
            };
            restart_coordinator_after_step(
                step,
                &ctx.cluster_owner,
                step_deadline,
                session,
                Some(&mut after_exit),
                log,
            )
        };
        if publication_fault.is_some() {
            let _ = writeln!(
                log,
                "    @publication_catalog_fault armed after original coordinator exit"
            );
        }
        result?;
        ensure!(
            called,
            "coordinator restart did not invoke its required after-exit hook"
        );
    } else {
        restart_coordinator_after_step(
            step,
            &ctx.cluster_owner,
            step_deadline,
            session,
            None,
            log,
        )?;
    }
    Ok(())
}

fn restart_coordinator_after_step(
    step: &SqlStep,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    step_deadline: Instant,
    session: &mut TrinoCaseSession,
    after_exit: Option<&mut dyn FnMut() -> Result<()>>,
    log: &mut String,
) -> Result<()> {
    let directive = if step.meta.kill_fe_after_step {
        "@kill_fe_after_step"
    } else if step.meta.restart_fe_after_step {
        "@restart_fe_after_step"
    } else {
        return Ok(());
    };
    let mut server = cluster_owner
        .lock()
        .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
    ensure!(
        server.be_count() != 0,
        "{directive} requires a runner-owned cross-process coordinator"
    );
    if step.meta.kill_fe_after_step {
        let receipt = server.kill_fe_until(step_deadline)?;
        let _ = writeln!(
            log,
            "    {directive} original coordinator exit: {receipt:?}"
        );
        ensure!(
            receipt.signal == Some(9)
                && receipt.group_exit_observed
                && receipt.cleanup_complete
                && !receipt.owner_lost
                && !receipt.lifetime_expired
                && receipt.errors.is_empty(),
            "the original coordinator must have a clean, observed SIGKILL exit"
        );
        server.restart_fe_until(step_deadline)
    } else {
        match after_exit {
            Some(after_exit) => server.restart_fe_with_after_exit_hook(after_exit),
            None => server.restart_fe(),
        }
    }
    .context("restart coordinator after successful SQL step")?;
    drop(server);
    session
        .reconnect()
        .context("reconnect target SQL session after coordinator restart")?;
    let _ = writeln!(log, "    {directive} PASS");
    Ok(())
}

fn has_publication_directive(meta: &QueryMeta) -> bool {
    meta.publication_catalog_fault.is_some()
        || meta.publication_catalog_fault_target.is_some()
        || meta.publication_catalog_fault_timing.is_some()
        || meta.publication_service_hold.is_some()
        || meta.publication_catalog_concurrent_shell.is_some()
}

fn validate_publication_step(
    meta: &QueryMeta,
    sql: &str,
    cluster_mode: ClusterMode,
    mode: Mode,
    convert_legacy: bool,
) -> Result<()> {
    if meta.publication_catalog_fault_timing.is_some() && meta.publication_catalog_fault.is_none() {
        bail!("publication_catalog_fault_timing requires its original fault directive");
    }
    if meta.publication_catalog_fault_timing
        == Some(PublicationCatalogFaultTiming::AfterCoordinatorExit)
        && (!matches!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableLoad,
                fault: PublicationCatalogFault::CorruptPackage,
            })
        ) || meta.publication_catalog_fault_target.is_none()
            || !meta.restart_fe_after_step
            || !publication_execution_mode(mode, convert_legacy)
            || cluster_mode != ClusterMode::CrossProcess)
    {
        bail!(
            "after-coordinator-exit timing requires an exact table-load,corrupt-package fault and explicit cross-process coordinator restart in verify or strict conversion mode"
        );
    }
    let scoped_lost_response = matches!(
        meta.publication_catalog_fault,
        Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableCommit,
            fault: PublicationCatalogFault::AfterCommitBeforeResponseHideTableLoad,
        })
    );
    if scoped_lost_response
        && (meta.publication_catalog_fault_target.is_none()
            || meta.retry_count.is_some_and(|count| count != 1))
    {
        bail!(
            "after-commit-before-response-hide-table-load requires an exact table target and one primary query attempt"
        );
    }
    let holds_requirements = matches!(
        meta.publication_catalog_fault,
        Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableCommit,
            fault: PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell,
        })
    );
    let mv_storage_target = matches!(
        meta.publication_catalog_fault_target,
        Some(PublicationCatalogFaultTarget::MaterializedViewStorage(_))
    );
    let mv_refresh = || {
        use novarocks_sql_parser::{ast::TrinoStatement, parser};
        parser::frame_statements(sql).is_ok_and(|frames| {
            frames.iter().any(|frame| {
                let statement = &sql[frame.source.start()..frame.source.end()];
                matches!(
                    parser::parse_statement(statement),
                    Ok(TrinoStatement::RefreshMaterializedView(_))
                )
            })
        })
    };
    if holds_requirements && !mv_storage_target && mv_refresh() {
        bail!("the MV physical OCC hold requires an exact public view target");
    }
    let physical_occ_hold = holds_requirements && mv_storage_target;
    if meta.publication_catalog_fault_target.is_some()
        && !scoped_lost_response
        && !physical_occ_hold
        && !matches!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableLoad,
                fault: PublicationCatalogFault::CorruptPackage,
            })
        )
    {
        bail!(
            "publication_catalog_fault_target requires an exact table fault or the MV physical OCC hold"
        );
    }
    if meta.publication_service_hold.is_some() && meta.retry_count.is_some_and(|count| count != 1) {
        bail!("@publication_service_hold permits exactly one primary query attempt");
    }
    if meta.publication_service_hold.is_some() && meta.publication_catalog_fault.is_some() {
        bail!("a REST service hold cannot share a step with a proxy fault");
    }
    let requires_concurrent_shell = meta
        .publication_catalog_fault
        .is_some_and(|directive| directive.fault.requires_concurrent_shell())
        || meta.publication_service_hold.is_some();
    if requires_concurrent_shell != meta.publication_catalog_concurrent_shell.is_some() {
        bail!(
            "@publication_catalog_concurrent_shell must appear exactly with a proxy or REST service publication hold"
        );
    }
    if requires_concurrent_shell && !publication_execution_mode(mode, convert_legacy) {
        bail!(
            "@publication_catalog_concurrent_shell is acceptance-only and requires --mode verify or --mode record --convert-legacy"
        );
    }
    if meta
        .publication_catalog_fault
        .is_some_and(|directive| directive.fault.requires_inflight_coordinator_kill())
        && cluster_mode != ClusterMode::CrossProcess
    {
        bail!(
            "@publication_catalog_fault=table-commit,after-commit-hold-for-coordinator-kill requires --cluster-mode cross-process"
        );
    }
    Ok(())
}

fn validate_publication_catalog_directives(
    cases: &[SqlCase],
    proxy_available: bool,
    service_available: bool,
    cluster_mode: ClusterMode,
    mode: Mode,
    convert_legacy: bool,
) -> Result<()> {
    for case in cases {
        for step in case
            .steps
            .iter()
            .filter(|step| has_publication_directive(&step.meta))
        {
            validate_publication_step(&step.meta, &step.sql, cluster_mode, mode, convert_legacy)?;
            ensure!(
                step.meta.publication_catalog_fault.is_none() || proxy_available,
                "@publication_catalog_fault requires the runner-owned publication catalog proxy"
            );
            ensure!(
                step.meta.publication_service_hold.is_none() || service_available,
                "@publication_service_hold requires the runner-owned REST service hook"
            );
        }
    }
    Ok(())
}

fn selected_meta_requires_lifecycle(meta: &QueryMeta) -> bool {
    let lifecycle_marker = |pattern: &str| {
        crate::parser::parse_observation_marker(pattern).is_ok_and(|marker| {
            matches!(
                marker.family,
                novarocks_observation_markers::MarkerFamily::Task
                    | novarocks_observation_markers::MarkerFamily::NodeExecution
            )
        })
    };
    meta.kill_fe_after_mv_known_committed
        || meta
            .restart_be_after_node_execution_creation_header_index
            .is_some()
        || meta.cancel_query_after_be_log_contains.is_some()
        || meta.kill_fe_after_be_log_contains.is_some()
        || meta.kill_be_after_be_log_contains.is_some()
        || meta.query_lifecycle_fault.is_some()
        || !meta.query_lifecycle_faults.is_empty()
        || meta.query_lifecycle_structured_assertion.is_some()
        || meta
            .be_log_contains
            .iter()
            .chain(&meta.be_log_not_contains)
            .any(|marker| lifecycle_marker(marker))
        || meta
            .be_log_count_at_least
            .iter()
            .chain(&meta.be_log_be_count_at_least)
            .any(|(marker, _)| lifecycle_marker(marker))
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

pub fn run_correctness(build: build_information::BuildInformation) -> Result<()> {
    if std::env::args().skip(1).eq(["--build-info"]) {
        println!("{}", build_information::value(&build));
        return Ok(());
    }
    let exit_code = run_cli(Cli::parse())?;
    if exit_code != 0 {
        std::process::exit(exit_code);
    }
    Ok(())
}

fn shutdown_cluster_owner(
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    retain_runtime_artifacts: bool,
) -> (Result<()>, bool) {
    let mut errors = Vec::new();
    let mut writer_exit_observed = false;
    match cluster_owner.lock() {
        Ok(mut handle) => {
            if retain_runtime_artifacts {
                handle.retain_runtime_artifacts();
            }
            if let Err(error) = handle.shutdown() {
                errors.push(format!("shutdown failed: {error:#}"));
            }
            writer_exit_observed = handle.writer_exit_observed();
            let residual = handle.residual_process_ids();
            if !residual.is_empty() {
                writer_exit_observed = false;
                errors.push(format!(
                    "residual server process IDs after shutdown: {residual:?}"
                ));
            }
        }
        Err(_) => errors.push("server handle lock poisoned during shutdown".to_string()),
    }
    let result = if errors.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(errors.join("; ")))
    };
    (result, writer_exit_observed)
}

#[cfg(test)]
fn finish_run_with_server_cleanup(
    cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    primary_result: Result<i32>,
    failure_artifacts: &FailureArtifactRecorder,
) -> Result<i32> {
    finish_run_with_server_cleanup_recorded(
        cluster_owner,
        primary_result,
        failure_artifacts,
        None,
        false,
        None,
    )
}

fn finish_run_with_server_cleanup_recorded(
    cluster_owner: Arc<Mutex<Box<dyn TestClusterOwner>>>,
    primary_result: Result<i32>,
    failure_artifacts: &FailureArtifactRecorder,
    results: Option<&Arc<results_record::ResultsWriter>>,
    external: bool,
    writer_exit: Option<&AtomicBool>,
) -> Result<i32> {
    let primary_failed = !matches!(&primary_result, Ok(0));
    let role_launches = cluster_owner
        .lock()
        .map(|owner| owner.actual_role_launches())
        .unwrap_or_default();
    // A real cross-process shutdown removes its runtime directory even when
    // process cleanup reports an error. Stage one bounded terminal candidate
    // while the logs still exist, but persist it only if shutdown is the
    // failure; successful runs retain the existing no-artifact cleanup.
    let shutdown_failure_candidate = if primary_failed {
        Ok(None)
    } else {
        failure_artifacts.stage_run_failure(cluster_owner.as_ref())
    };
    let mut preserve_result = if primary_failed {
        failure_artifacts.persist_run_failure(cluster_owner.as_ref())
    } else {
        Ok(None)
    };
    report_preserved_failure_artifacts(&preserve_result);
    // A successful stop proves process cleanup, not that the SQL run passed.
    // Keep the originals if execution or its already-attempted preservation
    // failed; bounded failure snapshots do not replace those original files.
    let retain_runtime_artifacts =
        primary_failed || preserve_result.is_err() || shutdown_failure_candidate.is_err();
    let (cleanup_result, writer_exit_observed) =
        shutdown_cluster_owner(&cluster_owner, retain_runtime_artifacts);
    let writer_exit_observed = writer_exit_observed && !external;
    if let Some(observed) = writer_exit {
        observed.store(writer_exit_observed, Ordering::Release);
    }
    if let Some(results) = results {
        let mut record = serde_json::json!({"kind":"server","cleanup":{"status":if cleanup_result.is_err(){"failed"}else if external{"external"}else{"ok"},"error":cleanup_result.as_ref().err().map(|e|format!("{e:#}")),"residual_pids":[],"writer_exit_observed":writer_exit_observed}});
        if !role_launches.is_empty() {
            record["role_launches"] = serde_json::to_value(role_launches)?;
        }
        results.observe(record);
    }
    if let Err(error) = &cleanup_result {
        failure_artifacts.record_provenance(
            "server-cleanup".to_string(),
            serde_json::json!(format!("{error:#}")),
        );
    }
    if !primary_failed && cleanup_result.is_err() {
        preserve_result = shutdown_failure_candidate
            .and_then(|candidate| failure_artifacts.persist_staged_run_failure(candidate));
        report_preserved_failure_artifacts(&preserve_result);
    }
    if let Ok(Some(path)) = &preserve_result {
        let outcome = serde_json::json!({
            "primary": match &primary_result {Ok(code) => format!("exit_code={code}"), Err(error) => format!("{error:#}")},
            "server_cleanup": match &cleanup_result {Ok(()) => "complete; no residual server processes".to_string(), Err(error) => format!("{error:#}")}
        });
        if let Err(error) = failure_artifacts.persist_terminal_outcome(path, &outcome) {
            preserve_result = Err(error);
        }
    }
    let run_result = match (primary_result, cleanup_result) {
        (Ok(exit_code), Ok(())) => Ok(exit_code),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(0), Err(cleanup)) => Err(anyhow::anyhow!(
            "server lifecycle cleanup failed: {cleanup:#}"
        )),
        (Ok(exit_code), Err(cleanup)) => Err(anyhow::anyhow!(
            "run exited with code {exit_code}; server lifecycle cleanup failed: {cleanup:#}"
        )),
        (Err(primary), Err(cleanup)) => Err(anyhow::anyhow!(
            "run failed: {primary:#}; server lifecycle cleanup failed: {cleanup:#}"
        )),
    };
    match (run_result, preserve_result) {
        (result, Ok(_)) => result,
        (Ok(exit_code), Err(artifact)) => Err(anyhow::anyhow!(
            "run exited with code {exit_code}; failure artifact preservation failed: {artifact:#}"
        )),
        (Err(run), Err(artifact)) => Err(anyhow::anyhow!(
            "{run:#}; failure artifact preservation failed: {artifact:#}"
        )),
    }
}

fn report_preserved_failure_artifacts(result: &Result<Option<PathBuf>>) {
    match result {
        Ok(Some(path)) => eprintln!("cross-process failure artifacts: {}", path.display()),
        Ok(None) => {}
        Err(error) => eprintln!("failed to preserve cross-process failure artifacts: {error:#}"),
    }
}

fn launch_profile_name(profile: novarocks_cluster_harness::LaunchProfile) -> &'static str {
    use novarocks_cluster_harness::LaunchProfile;
    match profile {
        LaunchProfile::FaultScenario => "fault-scenario",
        LaunchProfile::Performance => "performance",
    }
}

struct CheckedRunInputs {
    bindings: run_inputs::Bindings,
    variants: BTreeMap<String, BTreeMap<String, run_variant::RunVariant>>,
    storage_kind: config::FixtureStorageKind,
    shared: Option<FixtureEndpoints>,
    exclusive: Option<FixtureEndpoints>,
    ready_bindings: BTreeMap<(&'static str, String), dataset_fixture::ReadyDatasetBinding>,
    hms_input: Option<hms_case_input::PreparedInput>,
    references: BTreeMap<
        Vec<novarocks_cluster_harness::reference_inputs::ReferenceInput>,
        novarocks_cluster_harness::reference_inputs::ResolvedReference,
    >,
    /// The image this run starts as its own reference.
    comparison_image: Option<novarocks_cluster_harness::reference_inputs::TrinoImageRef>,
}

// Design: ADR-0323 (docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)
fn check_selected_run_inputs(
    cli: &Cli,
    root: &Path,
    config: &RunnerConfig,
    selected: &fixture_context::SelectedSources,
    issues: &mut run_inputs::Issues,
) -> Result<CheckedRunInputs> {
    use config::FixtureStorageKind;
    use preconfigured_catalogs::CatalogPurpose;
    use run_variant::RunVariant;

    let members = selected
        .files
        .iter()
        .flat_map(|(suite, files)| {
            files.iter().map(move |file| {
                let case = file
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .expect("selected SQL stem");
                (suite, case, file, &selected.requirements[suite][case])
            })
        })
        .collect::<Vec<_>>();
    let member_ids = members
        .iter()
        .map(|(suite, case, _, _)| format!("sql-case:{suite}/{case}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut errors = selected.load_errors();
    let storage_kind = FixtureEndpoints::storage_kind(config)
        .with_context(|| format!("resolve fixture storage for {member_ids}"))?;
    let exclusive_config = FixtureEndpoints::exclusive_config(config);
    let cluster_mode = cli.cluster_mode;
    let backend_count = cli.cluster_size.unwrap_or(1);
    let external = cli.prepare_fixture_catalogs.is_some() || cli.external_fixture_proof.is_some();
    let topology_failure = validate_cluster_args(cluster_mode, backend_count)
        .err()
        .map(|e| e.to_string());
    let mut variants = BTreeMap::<String, BTreeMap<String, RunVariant>>::new();
    let engines = |suite: &str, case: &str| {
        let plan = selected.plans.get(suite).and_then(|plans| plans.get(case));
        execution_plan::case_engines(cli, plan)
    };
    let on_target =
        |suite: &str, case: &str| engines(suite, case).contains(&execution_plan::Engine::NovaRocks);
    let on_reference =
        |suite: &str, case: &str| engines(suite, case).contains(&execution_plan::Engine::Trino);
    for (suite, case, file, req) in &members {
        let on_target = on_target(suite, case);
        let mut reject = |cause: String, fields: &[&str]| {
            issues.add(suite, case, "selection", "preparation");
            let sources = fields
                .iter()
                .filter_map(|field| req.sources.get(field).map(|sources| (*field, sources)))
                .collect::<BTreeMap<_, _>>();
            let provenance = if sources.is_empty() {
                file.display().to_string()
            } else {
                serde_json::to_string(&sources).expect("condition source is serializable")
            };
            errors.push(format!("sql-case:{suite}/{case} ({provenance}): {cause}"));
        };
        if on_reference(suite, case) {
            if req.conditions.case_input.is_some() {
                reject(
                    "its input is prepared for NovaRocks only and cannot be given to Trino".into(),
                    &["case_input"],
                );
            }
            let missing = reference_run::catalog_needs(req).unprovided;
            if cli.reference_url.is_none() && !missing.is_empty() {
                reject(
                    format!(
                        "the started Trino does not configure {}; select other cases or connect one with --reference-url",
                        missing.into_iter().collect::<Vec<_>>().join(", ")
                    ),
                    &["catalogs"],
                );
            }
        }
        if let Some(reason) = topology_failure.as_ref().filter(|_| on_target) {
            reject(reason.clone(), &[]);
        }
        if external && cluster_mode != ClusterMode::AllInOne {
            reject(
                "external fixture binding requires --cluster-mode all-in-one".into(),
                &[],
            );
        }
        if on_target && cluster_mode == ClusterMode::AllInOne && !external && !cli.dry_run {
            reject(
                "all-in-one requires a live external launch proof".into(),
                &[],
            );
        }
        if let Some(required) = req.conditions.real_backends.filter(|_| on_target)
            && (cluster_mode != ClusterMode::CrossProcess || external || backend_count != required)
        {
            reject(
                format!(
                    "requires runner-owned --cluster-mode cross-process --cluster-size {required}; effective invocation is {cluster_mode:?} with {backend_count} BE and external={external}"
                ),
                &["real_backends"],
            );
        } else if on_target
            && req.conditions.runner_cross_process == Some(true)
            && (cluster_mode != ClusterMode::CrossProcess || external)
        {
            reject(
                format!(
                    "requires runner-owned cross-process launch; effective invocation is {cluster_mode:?} and external={external}"
                ),
                &["runner_cross_process"],
            );
        }
        if let Some(minimum) = req.minimum_backends.filter(|_| on_target)
            && backend_count < minimum
        {
            reject(
                format!(
                    "requires at least {minimum} BE processes; effective invocation has {backend_count} BE"
                ),
                &["minimum_backends"],
            );
        }
        if let Some(steps) = selected
            .publication_steps
            .get(&(suite.to_string(), case.to_string()))
            .filter(|_| on_target)
        {
            if !req.explicit_only() {
                reject(
                    "publication controls require an explicit-only member".into(),
                    &["publication_proxy", "mv_hook"],
                );
            }
            for step in steps {
                if let Err(error) = validate_publication_step(
                    &step.meta,
                    &step.sql,
                    cluster_mode,
                    cli.mode,
                    cli.convert_legacy,
                ) {
                    reject(
                        format!("query {}: {error:#}", step.query_number),
                        &["publication_proxy", "mv_hook"],
                    );
                }
            }
        }

        let effective_storage =
            if req.conditions.rest_isolation == Some(case_conditions::RestIsolation::Mv) {
                FixtureEndpoints::storage_kind(&exclusive_config)
                    .context("resolve exclusive fixture storage")?
            } else {
                storage_kind
            };
        let storage_variant = RunVariant::bind(req, effective_storage, None);
        let profile_variant =
            RunVariant::bind(req, FixtureStorageKind::Minio, cli.cluster_launch_profile);
        if let Err(error) = &storage_variant {
            reject(
                format!(
                    "{error:#}; effective storage is {}",
                    effective_storage.label()
                ),
                &[
                    "prepared_dataset",
                    "rest_isolation",
                    "requires_minio_static_credentials",
                    "mv_hook",
                ],
            );
        }
        if let Err(error) = &profile_variant {
            reject(
                format!(
                    "{error:#}; requested launch profile is {:?}",
                    cli.cluster_launch_profile
                ),
                &["prepared_dataset", "fault_profile"],
            );
        }
        if let (Ok(mut variant), Ok(profile)) = (storage_variant, profile_variant) {
            variant.profile = profile.profile;
            if let Err(error) = FixtureEndpoints::check_source_storage(effective_storage, file) {
                reject(format!("{error:#}"), &[]);
            }
            if external
                && (variant.fixture.publication_proxy
                    || variant.fixture.mv_hook
                    || req.conditions.case_input.is_some())
            {
                reject(
                    format!(
                        "fixture {} requires a runner-owned launch; effective invocation uses external binding",
                        variant.fixture.label()
                    ),
                    &[
                        "catalogs",
                        "prepared_dataset",
                        "case_input",
                        "rest_isolation",
                        "publication_proxy",
                        "mv_hook",
                    ],
                );
            }
            if variant.fixture.exclusive() {
                let missing = FixtureEndpoints::missing_exclusive_keys(
                    config,
                    effective_storage,
                    variant.fixture.mv_hook && on_target,
                );
                if !missing.is_empty() {
                    issues.add(suite, case, "exclusive fixture", "missing_input");
                    errors.push(format!(
                        "sql-case:{suite}/{case} ({}): missing {}",
                        file.display(),
                        missing.join(", ")
                    ));
                }
            }
            variants
                .entry(suite.to_string())
                .or_default()
                .insert(case.to_string(), variant);
        }
    }
    ensure!(
        errors.is_empty(),
        "SQL execution conditions are not satisfied\n{}",
        errors.join("\n")
    );

    let needs_target = members
        .iter()
        .any(|(suite, case, _, _)| on_target(suite, case));
    let role_inputs =
        if needs_target && !external && !cli.dry_run && cluster_mode == ClusterMode::CrossProcess {
            (|| -> Result<()> {
                cluster::discover_novarocks_binary(root)?;
                let template = cluster::resolve_role_template(root)?;
                novarocks_cluster_harness::role_template_digest(&template)
                    .with_context(|| format!("digest SQL role template {}", template.display()))?;
                Ok(())
            })()
            .err()
        } else {
            None
        };
    let has_shared = variants
        .values()
        .flatten()
        .any(|(_, variant)| !variant.fixture.exclusive());
    let has_exclusive = variants
        .values()
        .flatten()
        .any(|(_, variant)| variant.fixture.exclusive());
    let shared = has_shared.then(|| FixtureEndpoints::from_runner_config(config));
    let exclusive = has_exclusive.then(|| FixtureEndpoints::from_exclusive_fixture(config));
    let catalog_access = |selected: &Option<Result<FixtureEndpoints>>| {
        selected.as_ref().and_then(|endpoints| {
            endpoints
                .as_ref()
                .ok()
                .map(FixtureEndpoints::role_local_catalog_access)
        })
    };
    let shared_catalogs = catalog_access(&shared);
    let exclusive_catalogs = catalog_access(&exclusive);
    let mut prepared_paths = BTreeMap::new();
    let mut references = BTreeMap::new();
    let mut hms_input = None;
    let reference_base = config
        .path
        .as_deref()
        .and_then(Path::parent)
        .unwrap_or(root);
    let mut environment_owners = BTreeMap::new();
    let mut bindings = run_inputs::Bindings::new();
    let mut spark = BTreeMap::new();
    let mut comparison_image = None;
    let mut reset_target = None;
    let checking_reset = !cli.dry_run && std::env::var_os("NOVA_SQL_RESET_BINDINGS").is_some();
    let category = |error: &anyhow::Error| {
        error
            .downcast_ref::<run_inputs::InputCategory>()
            .map_or("missing_input", |c| c.0)
    };
    let borrowed_error = |error: &anyhow::Error| {
        anyhow::anyhow!("{error:#}").context(run_inputs::InputCategory(category(error)))
    };

    for &(suite, case, _, req) in &members {
        let mut record = |result: Result<()>, input: &str| {
            if let Err(error) = result {
                issues.add(suite, case, input, category(&error));
                errors.push(format!("sql-case:{suite}/{case} ({input}): {error:#}"));
            }
        };
        let on_target = on_target(suite, case);
        if let Some(error) = role_inputs.as_ref().filter(|_| on_target) {
            record(Err(anyhow::anyhow!("{error:#}")), "role input");
        }
        let variant = &variants[suite][case].fixture;
        if variant.exclusive() {
            if let Some(Err(error)) = &exclusive {
                record(Err(anyhow::anyhow!("{error:#}")), "exclusive fixture");
            }
            if variant.mv_hook && on_target {
                record(
                    FixtureEndpoints::exclusive_hook_control(config).map(drop),
                    "exclusive_fixture.publication_hook_control_uri",
                );
            }
        } else if let Some(Err(error)) = &shared {
            record(Err(anyhow::anyhow!("{error:#}")), "shared fixture");
        }
        let access = if variant.exclusive() {
            &exclusive_catalogs
        } else {
            &shared_catalogs
        };
        if !req.catalogs().is_empty()
            && let Some(Err(error)) = access
        {
            record(Err(anyhow::anyhow!("{error:#}")), "catalog credentials");
        }
        let bound = bindings.entry(format!("{suite}/{case}")).or_default();
        let endpoints = if variant.exclusive() {
            &exclusive
        } else {
            &shared
        };
        let projected = || {
            endpoints
                .as_ref()
                .and_then(|v| v.as_ref().ok())
                .map(|ep| run_inputs::environment(ep, &mut config.clone()))
        };
        if checking_reset
            && variant.exclusive()
            && let Some(env) = projected()
        {
            let target = reset_target
                .get_or_insert_with(|| run_inputs::client(root, &["reset", "exclusive"], &env));
            match target {
                Err(error) => record(Err(borrowed_error(error)), "exclusive fixture"),
                Ok(value) => {
                    bound.insert("reset".into(), value.clone());
                }
            }
        }
        if !cli.dry_run
            && on_target
            && req.conditions.spark == Some(true)
            && let Some(env) = projected()
        {
            let kind = if variant.exclusive() {
                "exclusive"
            } else {
                "shared"
            };
            let binding = spark
                .entry(kind)
                .or_insert_with(|| run_inputs::client(root, &["spark", kind], &env));
            match binding {
                Ok(value) => {
                    bound.insert("spark".into(), value.clone());
                }
                Err(error) => record(Err(borrowed_error(error)), "Spark"),
            }
        }
        if req.conditions.case_input.is_some() {
            let prepared = hms_input.get_or_insert_with(|| {
                let input =
                    hms_case_input::PreparedInput::load(&config.hms_prepared_input_path()?)?;
                let binding = if cli.dry_run {
                    None
                } else {
                    Some(
                        input
                            .check_target(root, &projected().context("missing shared fixture")?)?,
                    )
                };
                Ok((input, binding))
            });
            match prepared {
                Ok((_, Some(value))) => {
                    bound.insert("hms".into(), value.clone());
                }
                Ok(_) => {}
                Err(error) => record(Err(borrowed_error(error)), "HMS"),
            }
        } else if req.catalogs().contains(&CatalogPurpose::Hms) {
            record(
                preconfigured_catalogs::hms_fixture_uri(config).map(drop),
                "HMS catalog configuration",
            );
        }
        if let Some(inputs) = &req.conditions.env_inputs {
            for input in inputs {
                let (kind, owner) = environment_owners
                    .entry(input.name.as_str())
                    .or_insert_with(|| (&input.kind, format!("sql-case:{suite}/{case}")));
                if *kind != &input.kind {
                    record(
                        Err(anyhow::anyhow!(
                            "conflicting declaration for {}: {:?} here, {kind:?} in {owner}",
                            input.name,
                            input.kind
                        )),
                        "env_inputs",
                    );
                }
            }
            record(
                results_record::environment_for_inputs(inputs).map(drop),
                "env_inputs",
            );
        }
        if on_reference(suite, case) && cli.reference_url.is_none() && !cli.dry_run {
            let image = comparison_image.get_or_insert_with(|| {
                reference_run::resolve_image(root, &config.reference_inputs, reference_base)
            });
            match image {
                Ok(image) => {
                    if let Some(id) = &image.image_id {
                        bound.insert("trino".into(), id.clone());
                    }
                }
                Err(error) => record(Err(borrowed_error(error)), "Trino"),
            }
        }
        if let Some(inputs) = &req.conditions.reference_inputs {
            let resolved = references.entry(inputs.clone()).or_insert_with(|| {
                novarocks_cluster_harness::reference_inputs::resolve_with_config(
                    root,
                    &inputs.iter().copied().collect(),
                    &config.reference_inputs,
                    reference_base,
                )
                .and_then(|mut reference| {
                    if !cli.dry_run
                        && let Some(image) = &mut reference.trino_image
                    {
                        image.image_id = Some(run_inputs::client(
                            root,
                            &["trino", &image.alias],
                            &BTreeMap::new(),
                        )?);
                    }
                    Ok(reference)
                })
            });
            match resolved {
                Err(error) => record(Err(borrowed_error(error)), "Trino"),
                Ok(reference) => {
                    if let Some(id) = reference
                        .trino_image
                        .as_ref()
                        .and_then(|image| image.image_id.as_ref())
                    {
                        bound.insert("trino".into(), id.clone());
                    }
                }
            }
        }
        if let Some(dataset) = &req.conditions.prepared_dataset {
            let suite_name = dataset.dataset.as_str();
            let path = prepared_paths
                .entry((suite_name, dataset.scale.clone()))
                .or_insert_with(|| {
                    config
                        .prepared_dataset_path(suite_name, &dataset.scale)
                        .map_err(|error| format!("{error:#}"))
                });
            if let Err(error) = path {
                record(Err(anyhow::anyhow!("{error}")), "READY");
            }
        }
    }
    ensure!(
        errors.is_empty(),
        "SQL run inputs are unavailable\n{}",
        errors.join("\n")
    );
    let shared = shared.transpose()?;
    let exclusive = exclusive.transpose()?;
    let mut ready_bindings = BTreeMap::new();
    if !prepared_paths.is_empty() {
        let store = shared
            .as_ref()
            .context("prepared dataset omitted its shared fixture")?
            .minio_object_store()?;
        let mut bindings = BTreeMap::new();
        for (suite, case, _, req) in members {
            let Some(dataset) = &req.conditions.prepared_dataset else {
                continue;
            };
            let key = (dataset.dataset.as_str(), dataset.scale.clone());
            let binding = bindings.entry(key.clone()).or_insert_with(|| {
                let path = prepared_paths[&key]
                    .as_ref()
                    .expect("validated prepared input path");
                dataset_fixture::bind_prepared_dataset(dataset, path, &store)
                    .map_err(|error| format!("{error:#}"))
            });
            if let Err(error) = binding {
                issues.add(suite, case, "READY", "preparation");
                errors.push(format!(
                    "sql-case:{suite}/{case} (prepared_dataset): {error}"
                ));
            }
        }
        ensure!(
            errors.is_empty(),
            "SQL run inputs are unavailable
{}",
            errors.join(
                "
"
            )
        );
        ready_bindings.extend(
            bindings
                .into_iter()
                .map(|(key, value)| (key, value.expect("validated READY binding"))),
        );
    }

    if checking_reset {
        run_inputs::confirm_reset(
            cli.check_run_inputs,
            &bindings,
            &reset_target.context("missing selected exclusive target")??,
            issues,
        )?;
    }
    for bound in bindings.values_mut() {
        bound.remove("reset");
    }
    Ok(CheckedRunInputs {
        bindings,
        variants,
        storage_kind,
        shared,
        exclusive,
        ready_bindings,
        hms_input: hms_input.map(|input| input.expect("validated HMS prepared input").0),
        comparison_image: comparison_image.transpose()?,
        references: references
            .into_iter()
            .map(|(input, result)| (input, result.expect("validated reference input")))
            .collect(),
    })
}

pub(crate) fn run_cli(cli: Cli) -> Result<i32> {
    execution_plan::validate_invocation(&cli)?;
    let base_dir = resolve_repo_root()?;
    let corpus_session = config::load_corpus_session(&base_dir)?;
    let repository_suites = build_suite_configs(&base_dir)?;
    let mut suite_configs = repository_suites.clone();
    ensure!(
        !suite_configs.is_empty(),
        "no suite directories found under {}",
        base_dir.join("tests/sql/correctness").display()
    );
    let members = functional_members(&repository_suites)?;
    let feature_selection = if cli.feature.is_empty() && cli.member.is_empty() {
        None
    } else {
        Some(select_features(
            &cli.feature,
            &cli.member,
            &members,
            &suite_configs,
        )?)
    };
    let meta_re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$")?;
    let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$")?;

    if cli.list_extensions {
        let entries =
            extension_manifest::derive_extension_manifest(&suite_configs, &meta_re, &marker_re)?;
        print!(
            "{}",
            extension_manifest::render_extension_manifest(&entries)
        );
        return Ok(0);
    }
    if cli.list_legacy_goldens {
        return golden_commands::inventory(&cli, &suite_configs);
    }
    let ad_hoc = cli
        .sql
        .as_deref()
        .map(|sql| ad_hoc::AdHocCase::new(sql, &meta_re, &marker_re))
        .transpose()?;
    if let Some(case) = &ad_hoc {
        suite_configs.insert(ad_hoc::SUITE.into(), case.suite.clone());
    }
    if cli.suite.is_none() && feature_selection.is_none() && ad_hoc.is_none() {
        ensure!(
            cli.only.is_none() && cli.skip.is_none() && cli.limit.is_none(),
            "--only, --skip, and --limit require a suite selection"
        );
        if cli.list_declarations {
            let declarations = results_record::declarations(
                &base_dir,
                &suite_configs,
                &members,
                None,
                None,
                cli.cluster_launch_profile,
                &meta_re,
                &marker_re,
            )?;
            println!("{}", serde_json::to_string_pretty(&declarations)?);
            return Ok(0);
        }
        if cli.list_suites {
            for (name, suite) in &suite_configs {
                if suite.manifest.disabled_reason.is_none() {
                    println!("{name}");
                }
            }
            return Ok(0);
        }
    }

    let requested_suites = if let Some(selection) = &feature_selection {
        selection.cases.keys().cloned().collect()
    } else if ad_hoc.is_some() {
        vec![ad_hoc::SUITE.to_owned()]
    } else {
        requested_suite_names(
            cli.suite
                .as_deref()
                .context("missing SQL suite selection")?,
            &suite_configs,
        )?
    };
    let multi_suite = requested_suites.len() > 1;
    ensure!(
        !multi_suite
            || (cli.sql_dir.is_none() && cli.result_dir.is_none() && cli.sql_glob.is_none()),
        "--sql-dir, --result-dir, --sql-glob cannot be used with multiple suites"
    );
    let mut naming_sources =
        fixture_context::selected_sources(&cli, &base_dir, &requested_suites, &suite_configs)?;
    if let Some(selection) = &feature_selection {
        for (suite, files) in &mut naming_sources {
            files.retain(|path| {
                path.file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|case| selection.cases[suite].contains(case))
            });
        }
    }
    let selected_sources = fixture_context::filter_selected_sources(
        &cli,
        &naming_sources,
        &suite_configs,
        feature_selection.as_ref().map(|selected| &selected.cases),
        &meta_re,
        &marker_re,
    )?;
    if cli.list_declarations {
        let declarations = results_record::declarations(
            &base_dir,
            &suite_configs,
            &members,
            feature_selection.as_ref(),
            Some(&selected_sources),
            cli.cluster_launch_profile,
            &meta_re,
            &marker_re,
        )?;
        println!("{}", serde_json::to_string_pretty(&declarations)?);
        return Ok(0);
    }
    let suite_names = selected_sources.active_suite_names();
    if cli.list_suites {
        for suite in &suite_names {
            println!("{suite}");
        }
        if suite_names.is_empty() {
            eprintln!("{}", selected_sources.empty_reason());
        }
        return Ok(0);
    }
    if let Some(selected) = &feature_selection {
        println!("{}", serde_json::json!({"selection": selected.report}));
    }
    if suite_names.is_empty() {
        eprintln!("{}", selected_sources.empty_reason());
        return Ok(0);
    }
    execution_plan::ensure_connected(&cli)?;
    ensure!(
        !cli.convert_legacy || cli.mode == Mode::Record,
        "--convert-legacy requires --mode record"
    );
    if let Some(offset) = cli.legacy_variant_offset_seconds {
        ensure!(
            chrono::FixedOffset::east_opt(offset).is_some(),
            "invalid legacy baseline UTC offset"
        );
    }
    ensure!(
        !cli.float_epsilon.is_some_and(|epsilon| epsilon <= 0.0),
        "--float-epsilon must be > 0"
    );

    let config_path = resolve_config_path(cli.config.as_deref(), &base_dir);
    let mut issues = run_inputs::Issues::default();
    let mut runner_config = load_runner_config(config_path.as_deref()).inspect_err(|_| {
        for (suite, cases) in &selected_sources.requirements {
            for case in cases.keys() {
                issues.add(suite, case, "configuration", "missing_input");
            }
        }
        issues.publish(cli.check_run_inputs);
    })?;
    let CheckedRunInputs {
        bindings: input_bindings,
        variants: selected_variants,
        storage_kind,
        shared,
        exclusive,
        ready_bindings,
        hms_input,
        references,
        comparison_image,
    } = check_selected_run_inputs(
        &cli,
        &base_dir,
        &runner_config,
        &selected_sources,
        &mut issues,
    )
    .inspect_err(|_| issues.publish(cli.check_run_inputs))?;
    if cli.check_run_inputs {
        return Ok(0);
    }

    let failure_artifact_override = cli
        .failure_artifact_dir
        .clone()
        .or_else(|| env_optional("NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR"));
    let failure_artifact_root = resolve_path(failure_artifact_override.as_deref(), &base_dir)
        .unwrap_or_else(|| base_dir.join("logs/sql-test-failures"));
    let failure_artifacts = Arc::new(FailureArtifactRecorder::new(FailureArtifactContext {
        root: failure_artifact_root,
        lane: "correctness".to_string(),
        suites: suite_names.clone(),
    }));
    let selected_cluster_mode = cli.cluster_mode;
    let selected_cluster_size = cli.cluster_size.unwrap_or(1);
    let external_proof = cli
        .external_fixture_proof
        .as_deref()
        .map(preconfigured_catalogs::ExternalFixtureProof::load)
        .transpose()?;
    let prepare_external = cli.prepare_fixture_catalogs.as_deref();
    let verified_step_output = if let (Some(selector), Some(path)) =
        (&cli.notify_verified_step, &cli.verified_step_output)
    {
        ensure!(
            cli.mode == Mode::Verify,
            "--notify-verified-step requires verify mode"
        );
        ensure!(
            selected_sources
                .requirements
                .get(&selector.suite)
                .is_some_and(|cases| cases.contains_key(&selector.case)),
            "--notify-verified-step must name a selected suite and case"
        );
        Some(Arc::new(verified_step::VerifiedStepOutput::create(
            selector.clone(),
            path,
        )?))
    } else {
        None
    };
    let all_available_case_ids = &selected_sources.available_case_ids;
    let external_selection = if prepare_external.is_some() || external_proof.is_some() {
        Some(fixture_context::external_selection_digest(
            &selected_sources,
            &naming_sources,
            &suite_configs,
        )?)
    } else {
        None
    };
    let run_id = match &external_proof {
        Some(proof) => proof.prepared_run_id()?,
        None => format!("nr_sql_{}", uuid::Uuid::now_v7().simple()),
    };
    let fixture_writers_settled = Arc::new(AtomicBool::new(true));
    let batches = fixture_launch_batches(&selected_variants, &selected_sources.requirements);
    let case_input_units = selected_sources
        .requirements
        .iter()
        .flat_map(|(suite, cases)| {
            cases
                .iter()
                .filter(|(_, requirements)| requirements.conditions.case_input.is_some())
                .map(move |(case, _)| (suite.clone(), case.clone()))
        })
        .collect();
    let fixture_names = fixture_context::RunNames::prepare_with_case_inputs(
        &run_id,
        &naming_sources,
        &case_input_units,
    )?;
    let ready_names = |names: &fixture_context::RunNames| {
        ready_bindings
            .keys()
            .enumerate()
            .map(|(ordinal, key)| Ok((key.clone(), names.ready_schema(ordinal)?)))
            .collect::<Result<BTreeMap<_, _>>>()
    };
    let ready_schemas = ready_names(&fixture_names)?;
    // Two engines never share a mutable name, so each has its own identity.
    let peer_names = (cli.mode == Mode::Diff)
        .then(|| {
            let run_id = reference_run::fresh_run_id();
            let names = fixture_context::RunNames::prepare_with_case_inputs(
                &run_id,
                &naming_sources,
                &case_input_units,
            )?;
            let ready = ready_names(&names)?;
            anyhow::Ok((run_id, Arc::new(names), ready))
        })
        .transpose()?;
    let reserved_ready_schemas = ready_schemas
        .values()
        .chain(peer_names.iter().flat_map(|(_, _, ready)| ready.values()))
        .cloned()
        .collect();
    runner_config.fixture_names = Some(Arc::new(fixture_names));
    let results_writer =
        results_record::ResultsWriter::create(&base_dir, cli.results_file.as_deref())?;
    let multiple_launches = batches.len() > 1;
    let effective_config = results_writer.capture_configuration(&cli, &base_dir, &runner_config)?;
    let effective: serde_json::Value = serde_json::from_slice(&std::fs::read(&effective_config)?)?;
    let mut run_record =
        results_record::run_record(&cli, &base_dir, Some(&effective_config), &suite_names)?;
    if let Some(selected) = &feature_selection {
        run_record["selection"]["functional"] = serde_json::to_value(&selected.report)?;
    }
    run_record["run_id"] = serde_json::json!(run_id);
    if let Some((peer, _, _)) = &peer_names {
        run_record["reference_run_id"] = serde_json::json!(peer);
    }
    run_record["selection"]["storage"] = serde_json::json!(storage_kind.label());
    run_record["selection"]["cases"] = serde_json::to_value(
        selected_variants
            .iter()
            .map(|(suite, cases)| (suite, cases.keys().collect::<Vec<_>>()))
            .collect::<BTreeMap<_, _>>(),
    )?;
    run_record["selection"]["launch_batches"] = serde_json::to_value(
        batches
            .iter()
            .map(|batch| batch.cases.keys().collect::<Vec<_>>())
            .collect::<Vec<_>>(),
    )?;
    let batch_plan = batches
        .iter()
        .enumerate()
        .map(|(index, batch)| batch.record(index))
        .collect::<Vec<_>>();
    run_record["selection"]["batches"] = serde_json::json!(batch_plan);
    if let Some(first) = batches.first() {
        let profile = if batches
            .iter()
            .all(|batch| batch.variant.profile == first.variant.profile)
        {
            launch_profile_name(first.variant.profile)
        } else {
            "mixed"
        };
        run_record["topology"]["launch_profile"] = serde_json::json!(profile);
    }
    ensure!(
        results_writer.track_file(&effective_config)?
            == run_record["config"]["sha256"]
                .as_str()
                .context("recorded configuration hash absent")?,
        "execution configuration changed before launch"
    );
    results_writer.write(run_record.clone())?;
    let mut run_totals = (0, 0, 0);
    let mut suite_exit = 0;
    let mut all_writers_exited = true;
    let original_config = &runner_config;
    let jobs = if cli.jobs == 0 {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
    } else {
        cli.jobs
    };
    let mut started_batches = 0;
    let mut ended_batches = 0;
    let fixture_primary = (|| -> Result<i32> {
        for (index, batch) in batches.into_iter().enumerate() {
            if cli.fail_fast && suite_exit != 0 {
                break;
            }
            let launch_profile = batch.variant.profile;
            let variant = &batch.variant.fixture;
            let runs_on = |engine| {
                batch.cases.iter().any(|(suite, cases)| {
                    cases.iter().any(|case| {
                        let plan = selected_sources
                            .plans
                            .get(suite)
                            .and_then(|plans| plans.get(case));
                        execution_plan::case_engines(&cli, plan).contains(&engine)
                    })
                })
            };
            let needs_target = runs_on(execution_plan::Engine::NovaRocks);
            let needs_reference = runs_on(execution_plan::Engine::Trino);
            // The one engine of a batch uses the run's own identity.
            let peer_names = peer_names
                .as_ref()
                .filter(|_| needs_target && needs_reference);
            let reference_run_id = peer_names.map_or(&run_id, |(peer, _, _)| peer);
            let reference_ready_schemas = peer_names.map_or(&ready_schemas, |(_, _, ready)| ready);
            let mut runner_config = original_config.clone();
            let suite_names = batch.cases.keys().cloned().collect::<Vec<_>>();
            results_writer.select_batch((index + 1) as u64);
            results_writer.write(serde_json::json!({
                "kind": "batch_start",
                "planned": batch_plan[index],
                "workers": jobs,
            }))?;
            started_batches = index + 1;
            let server_writers_exited = AtomicBool::new(false);
            let server_launch_attempted = AtomicBool::new(false);
            let mut original_environment = BTreeMap::new();
            let selection_written = AtomicBool::new(false);
            let server_recorded = AtomicBool::new(false);
            let totals = Mutex::new((0usize, 0usize, 0usize));
            let mut suite_facts = BTreeMap::new();
            let namespace_catalogs = namespace_guard::CatalogFacts::default();
            let mut publication_catalog_fixture = None;
            let mut proxy_start_attempted = false;
            let fixture_primary = (|| -> Result<i32> {
                let fixture_endpoints = (if variant.exclusive() {
                    &exclusive
                } else {
                    &shared
                })
                .as_ref()
                .context("selected batch omitted its checked fixture endpoints")?;
                let mut subprocess_environment =
                    run_inputs::environment(fixture_endpoints, &mut runner_config);
                let configured = runner_config.values.clone();
                let effective_batch = run_inputs::effective_batch(
                    &effective,
                    &subprocess_environment,
                    cli.external_fixture_proof.is_some(),
                )?;
                subprocess_environment.insert("NOVA_SQL_RUN_ID".into(), run_id.clone());
                let batch_hms = hms_input.as_ref().filter(|_| {
                    batch
                        .catalogs
                        .contains(&preconfigured_catalogs::CatalogPurpose::Hms)
                });
                if let Some(hms) = batch_hms {
                    hms.overlay_variables(&mut runner_config.values);
                    subprocess_environment.extend(
                        hms.shell_environment()
                            .map(|(key, value)| (key.to_owned(), value.to_owned())),
                    );
                }
                let stock_rest = runner_config.values["iceberg_rest_stock_uri"].clone();
                let mv_rest = runner_config.values["iceberg_rest_mv_uri"].clone();
                namespace_catalogs.bind_fixture_rest(&[&stock_rest, &mv_rest])?;
                // SAFETY: no runner-owned server, proxy or case worker exists yet.
                // Publish the physical fixture projection once before starting those threads.
                unsafe {
                    if fixture_endpoints.is_node_local() {
                        for key in [
                            "AWS_S3_ACCESS_KEY_ID",
                            "AWS_S3_SECRET_ACCESS_KEY",
                            "AWS_ACCESS_KEY_ID",
                            "AWS_SECRET_ACCESS_KEY",
                            "AWS_SESSION_TOKEN",
                            "MINIO_ROOT_USER",
                            "MINIO_ROOT_PASSWORD",
                        ] {
                            original_environment
                                .entry(key.to_owned())
                                .or_insert_with(|| std::env::var_os(key));
                            std::env::remove_var(key);
                        }
                    }
                    for (key, value) in &subprocess_environment {
                        original_environment
                            .entry(key.clone())
                            .or_insert_with(|| std::env::var_os(key));
                        std::env::set_var(key, value);
                    }
                }
                let ready = variant.prepared_dataset.as_ref().map(|requirement| {
                    let key = (requirement.dataset.as_str(), requirement.scale.clone());
                    (
                        requirement,
                        &ready_bindings[&key],
                        ready_schemas[&key].as_str(),
                    )
                });
                let mut dataset_bindings = BTreeMap::new();
                if let Some((requirement, binding, schema)) = ready {
                    let name = requirement.dataset.as_str();
                    failure_artifacts.record_provenance(
                        format!("dataset/{name}"),
                        serde_json::to_value(binding)?,
                    );
                    println!(
                        "dataset_binding dataset={name} schema={schema} ready={} publication={} warehouse={}",
                        binding.ready_uri, binding.publication_identity, binding.exact_warehouse
                    );
                    dataset_bindings.insert(name.into(), binding.clone());
                }
                let publication_service_control = if variant.mv_hook && needs_target {
                    let control_uri = FixtureEndpoints::exclusive_hook_control(&runner_config)?;
                    Some(PublicationServiceFixture {
                        control: publication_service::Control::new(control_uri)?,
                        rest_uri: mv_rest.clone(),
                    })
                } else {
                    None
                };
                let publication_downstream = runner_config.values.get("iceberg_rest_uri").cloned();
                proxy_start_attempted = variant.publication_proxy && needs_target;
                // Case faults apply to the target's catalog only.
                let mut reference_config = runner_config.clone();
                if let Some((_, names, _)) = peer_names {
                    reference_config.fixture_names = Some(Arc::clone(names));
                }
                publication_catalog_fixture =
                    start_publication_catalog_fixture(&mut runner_config, proxy_start_attempted)?;
                if let Some(proxy) = publication_catalog_fixture.as_ref() {
                    namespace_catalogs.bind_owned_proxy_alias(
                        proxy.uri(),
                        publication_downstream
                            .as_deref()
                            .context("owned REST proxy omitted its physical downstream")?,
                    )?;
                }
                let publication_catalog_control = publication_catalog_fixture
                    .as_ref()
                    .map(publication_catalog::PublicationCatalogFixture::control)
                    .transpose()?;
                let private_mv_rest = variant
                    .exclusive()
                    .then(|| (mv_rest.clone(), variant.storage));
                if let Some(control) = &publication_catalog_control {
                    let path = results_writer.publication_request_log(index + 1);
                    control.begin_request_recording(&path)?;
                    results_writer.write(serde_json::json!({
                        "kind": "publication_rest_observations",
                        "path": path,
                    }))?;
                }
                let fixture_catalogs = Some(preconfigured_catalogs::FixtureCatalogs::prepare(
                    batch.catalogs.clone(),
                    fixture_endpoints,
                    &runner_config,
                    &namespace_catalogs,
                    &dataset_bindings,
                    prepare_external,
                )?);
                if let Some(directory) = prepare_external {
                    preconfigured_catalogs::prepare_external_fixture(
                        directory,
                        cli.external_coordinator_etc_dir
                            .as_deref()
                            .context("external base FE role directory absent")?,
                        &cli.external_worker_etc_dir,
                        &run_id,
                        external_selection
                            .clone()
                            .context("external selected inputs absent")?,
                        fixture_catalogs.as_ref(),
                        selected_cluster_size,
                    )?;
                    return Ok(0);
                }
                if let Some(proof) = &external_proof {
                    proof.require_prepared(
                        &run_id,
                        external_selection
                            .as_deref()
                            .context("external selected inputs absent")?,
                        fixture_catalogs.as_ref(),
                        selected_cluster_size,
                    )?;
                }

                let verify_enabled_override = verify_override(&cli);
                let actual_artifact_dir = resolve_path(cli.write_actual_dir.as_deref(), &base_dir);

                let timeout_override = cli.query_timeout.or_else(|| {
                    env_optional("NOVAROCKS_SQL_TEST_TIMEOUT").and_then(|raw| raw.parse().ok())
                });
                let mut prepared_inputs: Vec<PreparedSqlInputs> = Vec::new();
                for suite_name in &suite_names {
                    let suite = suite_configs
                        .get(suite_name)
                        .expect("suite already validated");

                    let sql_dir = resolve_path(cli.sql_dir.as_deref(), &base_dir)
                        .unwrap_or_else(|| suite.sql_dir.clone());
                    let result_dir = resolve_path(cli.result_dir.as_deref(), &base_dir)
                        .or_else(|| suite.result_dir.clone());
                    let sql_glob = cli
                        .sql_glob
                        .clone()
                        .unwrap_or_else(|| suite.sql_glob.clone());

                    let mut snapshot_config = suite.clone();
                    snapshot_config.sql_dir = sql_dir.clone();
                    snapshot_config.result_dir = result_dir.clone();
                    snapshot_config.sql_glob = sql_glob.clone();
                    let batch_cases = &batch.cases[suite_name];
                    let parse_start = results_record::suite_inputs_for_cases(
                        &snapshot_config,
                        Some(batch_cases),
                    )?;
                    let mut placeholder_vars = placeholder_variables(&runner_config, &suite.name)?;
                    if let Some((_, binding, _)) = ready {
                        placeholder_vars.insert(
                            "dataset_iceberg_catalog_warehouse".into(),
                            binding.exact_warehouse.clone(),
                        );
                    }
                    let suite_init_hook =
                        load_suite_hook(suite.init_sql.as_deref(), &meta_re, &placeholder_vars)
                            .with_context(|| {
                                format!("failed to load suite init hook for {}", suite.name)
                            })?;
                    let suite_cleanup_hook =
                        load_suite_hook(suite.cleanup_sql.as_deref(), &meta_re, &placeholder_vars)
                            .with_context(|| {
                                format!("failed to load suite cleanup hook for {}", suite.name)
                            })?;

                    let verify_enabled = verify_enabled_override.unwrap_or(suite.verify_default);
                    let requirements = &selected_sources.requirements[suite_name];
                    let case_defaults = batch_cases
                        .iter()
                        .map(|stem| {
                            (
                                stem.clone(),
                                effective_case_defaults(
                                    &requirements[stem],
                                    suite_init_hook.as_ref(),
                                    timeout_override,
                                ),
                            )
                        })
                        .collect::<BTreeMap<_, _>>();
                    // Suite hooks retain their own defaults. Every actual case
                    // consumes its own resolved values below.
                    let hook_catalog = suite_init_hook
                        .as_ref()
                        .and_then(|hook| hook.catalog.clone());
                    let hook_db = suite_init_hook.as_ref().and_then(|hook| hook.db.clone());
                    let suite_catalog_override = hook_catalog.or_else(|| {
                        case_defaults
                            .values()
                            .next()
                            .and_then(|defaults| defaults.catalog.clone())
                    });
                    let target_db_default = hook_db.unwrap_or_else(|| {
                        case_defaults
                            .values()
                            .next()
                            .map(|defaults| defaults.db.clone())
                            .unwrap_or_default()
                    });
                    let query_timeout = case_defaults
                        .values()
                        .map(|defaults| defaults.query_timeout)
                        .max()
                        .unwrap_or(120);

                    let mut cases: Vec<SqlCase> = Vec::new();
                    let mut input_definitions = Vec::new();
                    let mut load_failures = Vec::new();
                    for sql_file in &selected_sources.files[suite_name] {
                        let stem = sql_file
                            .file_stem()
                            .and_then(|stem| stem.to_str())
                            .context("invalid selected case identity")?;
                        if !batch_cases.contains(stem) {
                            continue;
                        }
                        if case_defaults[stem].case_input.is_some() {
                            match hms_case_input::Definition::load(sql_file, &meta_re, &marker_re) {
                                Ok(definition) => {
                                    selected_sources.require_source_digest(
                                        sql_file,
                                        definition.source_digest(),
                                    )?;
                                    input_definitions.push((sql_file, definition));
                                }
                                Err(error) => load_failures.push(CaseLoadFailure {
                                    case_id: stem.into(),
                                    source_file: sql_file.clone(),
                                    error: format!("HMS input definition: {error:#}"),
                                }),
                            }
                            continue;
                        }
                        let source = selected_sources.load_source(sql_file)?;
                        let loaded = parser::load_sql_case_from_source(
                            sql_file,
                            &source,
                            &meta_re,
                            &marker_re,
                            &placeholder_vars,
                        );
                        match loaded {
                            Ok(Some(mut case)) => {
                                case.sequential = requirements[stem].exclusive;
                                cases.push(case);
                            }
                            Ok(None) => load_failures.push(CaseLoadFailure {
                                case_id: stem.into(),
                                source_file: sql_file.clone(),
                                error: "SQL case contains no executable steps".into(),
                            }),
                            Err(error) => load_failures.push(CaseLoadFailure {
                                case_id: stem.into(),
                                source_file: sql_file.clone(),
                                error: format!("{error:#}"),
                            }),
                        }
                    }

                    for (source, definition) in input_definitions {
                        let stem = definition.case_id().to_owned();
                        if cli.dry_run {
                            load_failures.push(CaseLoadFailure {case_id: stem,
                        source_file: source.clone(), error: "HMS runtime input is unresolved in dry-run; no producer started; use resource-free declarations for the template".into()});
                            continue;
                        }
                        let prepared = batch_hms.context("HMS case omitted its checked input")?;
                        match definition.bind_prepared(
                            prepared,
                            &placeholder_vars,
                            &meta_re,
                            &marker_re,
                            &results_writer,
                        ) {
                            Ok(mut case) => {
                                case.sequential = requirements[&stem].exclusive;
                                cases.push(case);
                            }
                            Err(error) => load_failures.push(CaseLoadFailure {
                                case_id: stem,
                                source_file: source.clone(),
                                error: format!("HMS prepared input: {error:#}"),
                            }),
                        }
                    }
                    let peer = peer_names
                        .map(|_| {
                            let mut variables =
                                placeholder_variables(&reference_config, &suite.name)?;
                            if let Some((_, binding, _)) = ready {
                                variables.insert(
                                    "dataset_iceberg_catalog_warehouse".into(),
                                    binding.exact_warehouse.clone(),
                                );
                            }
                            let hook = |path: &Option<PathBuf>| {
                                load_suite_hook(path.as_deref(), &meta_re, &variables).with_context(
                                    || format!("load the Trino suite hook for {}", suite.name),
                                )
                            };
                            let init_hook = hook(&suite.init_sql)?;
                            let mut peer = PeerSqlInputs {
                                case_defaults: cases
                                    .iter()
                                    .map(|case| {
                                        (
                                            case.case_id.clone(),
                                            effective_case_defaults(
                                                &requirements[&case.case_id],
                                                init_hook.as_ref(),
                                                timeout_override,
                                            ),
                                        )
                                    })
                                    .collect(),
                                cases: Vec::new(),
                                init_hook,
                                cleanup_hook: hook(&suite.cleanup_sql)?,
                            };
                            for case in &cases {
                                let renamed = parser::load_sql_case_from_source(
                                    &case.source_file,
                                    &selected_sources.load_source(&case.source_file)?,
                                    &meta_re,
                                    &marker_re,
                                    &variables,
                                )?
                                .with_context(|| {
                                    format!("load {} for Trino", case.source_file.display())
                                })?;
                                ensure!(
                                    renamed.steps.len() == case.steps.len(),
                                    "{} has a different number of steps for Trino",
                                    case.source_file.display()
                                );
                                peer.cases.push(renamed);
                            }
                            anyhow::Ok(peer)
                        })
                        .transpose()?;
                    if cases.is_empty() && load_failures.is_empty() {
                        println!("⚠️ WARNING: no queries selected for suite {}", suite.name);
                        continue;
                    }

                    for case in &cases {
                        for step in &case.steps {
                            parser::validate_test_capability_tags(&step.meta.tags)?;
                            if !needs_target {
                                continue;
                            }
                            if let Some(directive) = &step.meta.iceberg_view_fixture {
                                results_writer.track_file(&iceberg_view_fixture::sample_path(
                                    &base_dir,
                                    directive.sample,
                                ))?;
                            }
                            if let Err(error) =
                                be_log_directive::validate_mode(&step.meta, selected_cluster_mode)
                            {
                                println!(
                                    "❌ ERROR: suite {} case {} step {}: {error}",
                                    suite.name, case.case_id, step.query_number
                                );
                                return Ok(1);
                            }
                            if step.meta.restart_fe_after_step
                                && selected_cluster_mode != ClusterMode::CrossProcess
                            {
                                println!(
                                    "❌ ERROR: suite {} case {} step {}: @restart_fe_after_step requires --cluster-mode cross-process",
                                    suite.name, case.case_id, step.query_number
                                );
                                return Ok(1);
                            }
                            if step.meta.kill_fe_after_step {
                                ensure!(
                                    selected_cluster_mode == ClusterMode::CrossProcess,
                                    "@kill_fe_after_step requires --cluster-mode cross-process"
                                );
                                ensure!(
                                    !step.meta.restart_fe_after_step,
                                    "@kill_fe_after_step already restarts the coordinator"
                                );
                            }
                        }
                    }

                    if needs_target
                        && let Err(error) = validate_publication_catalog_directives(
                            &cases,
                            publication_catalog_control.is_some(),
                            publication_service_control.is_some(),
                            selected_cluster_mode,
                            cli.mode,
                            cli.convert_legacy,
                        )
                    {
                        println!("❌ ERROR: suite {}: {error}", suite.name);
                        return Ok(1);
                    }

                    if matches!(cli.mode, Mode::Verify | Mode::Record) && result_dir.is_none() {
                        println!(
                            "❌ ERROR: result_dir is required for verify/record mode (suite {})",
                            suite.name
                        );
                        return Ok(1);
                    }

                    if cli.mode == Mode::Verify
                        && verify_enabled
                        && result_dir.is_some()
                        && !result_dir.as_ref().is_some_and(|p| p.exists())
                    {
                        println!(
                            "❌ ERROR: result_dir not found for suite {}: {}",
                            suite.name,
                            result_dir
                                .as_ref()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default()
                        );
                        return Ok(1);
                    }

                    if cli.mode == Mode::Record
                        && let Some(dir) = &result_dir
                    {
                        fs::create_dir_all(dir).with_context(|| {
                            format!("create result_dir failed: {}", dir.display())
                        })?;
                    }

                    let parse_end = results_record::suite_inputs_for_cases(
                        &snapshot_config,
                        Some(batch_cases),
                    )?;
                    ensure!(
                        parse_start["inputs_sha256"] == parse_end["inputs_sha256"],
                        "suite {} inputs changed during loading",
                        suite.name
                    );
                    suite_facts.insert(suite.name.clone(), (snapshot_config, parse_start));
                    prepared_inputs.push(PreparedSqlInputs {
                        suite_name: suite.name.clone(),
                        sql_dir,
                        result_dir,
                        sql_glob,
                        suite_catalog_override,
                        target_db_default,

                        verify_enabled,
                        query_timeout,
                        case_defaults,
                        cases,
                        load_failures,
                        suite_init_hook,
                        suite_cleanup_hook,
                        peer,
                    });
                }

                for input in &prepared_inputs {
                    let mut effective = suite_configs[&input.suite_name].clone();
                    effective.sql_dir = input.sql_dir.clone();
                    effective.result_dir = input.result_dir.clone();
                    effective.sql_glob = input.sql_glob.clone();
                    let mut fact = suite_facts[&input.suite_name].1.clone();
                    let input_cases = &batch.cases[&input.suite_name];
                    ensure!(
                        fact["inputs_sha256"]
                            == results_record::suite_inputs_for_cases(
                                &effective,
                                Some(input_cases),
                            )?["inputs_sha256"],
                        "suite {} inputs changed before selection",
                        input.suite_name
                    );
                    for case in fact["cases"].as_array_mut().expect("suite case array") {
                        let id = case["case"].as_str().unwrap().to_owned();
                        let failure = input.load_failures.iter().find(|f| f.case_id == id);
                        case["bindings"] = serde_json::json!(
                            input_bindings[&format!("{}/{id}", input.suite_name)]
                        );
                        case["loadable"] = serde_json::json!(failure.is_none());
                        case["load_error"] = serde_json::json!(failure.map(|f| f.error.clone()));
                        case["conditions"] = serde_json::to_value(
                            &selected_sources.requirements[&input.suite_name][&id],
                        )?;
                        case["query_timeout_secs"] =
                            serde_json::json!(input.case_defaults[&id].query_timeout);
                        if let Some((_, binding, _)) = ready {
                            case["bindings"]["ready"] =
                                serde_json::json!(run_inputs::fingerprint(&(
                                    &binding.dataset_key,
                                    &binding.exact_warehouse,
                                    &binding.publication_identity
                                ))?);
                        }
                        if let Some(parsed) = input.cases.iter().find(|parsed| parsed.case_id == id)
                        {
                            let member_config = run_inputs::member_config(
                                &effective_batch,
                                &configured,
                                &effective,
                                case,
                            )?;
                            case["comparison"] =
                                results_record::comparison(case, parsed, &cli, &member_config)?;
                        }
                    }
                    fact["verify_enabled"] = serde_json::json!(input.verify_enabled);
                    fact["query_timeout_secs"] = serde_json::json!(input.query_timeout);
                    suite_facts.insert(input.suite_name.clone(), (effective, fact));
                }
                let references = &references;
                let case_references = prepared_inputs
                    .iter()
                    .flat_map(|input| {
                        let requirements = &selected_sources.requirements[&input.suite_name];
                        input.cases.iter().filter_map(move |case| {
                            let inputs = requirements[&case.case_id]
                                .conditions
                                .reference_inputs
                                .as_ref()?;
                            let reference = references.get(inputs)?;
                            Some((
                                (input.suite_name.clone(), case.case_id.clone()),
                                reference.clone(),
                            ))
                        })
                    })
                    .collect::<BTreeMap<_, _>>();
                for ((suite, stem), reference) in &case_references {
                    let suite_fact =
                        &mut suite_facts.get_mut(suite).expect("selected suite facts").1;
                    let case = suite_fact["cases"]
                        .as_array_mut()
                        .expect("selected case array")
                        .iter_mut()
                        .find(|case| case["case"].as_str() == Some(stem.as_str()))
                        .expect("selected case facts");
                    case["reference"] = serde_json::to_value(reference)?;
                    failure_artifacts.record_provenance(
                        format!("reference:{suite}/{stem}"),
                        serde_json::to_value(reference)?,
                    );
                }
                // Selection and normal suite records retain exactly the same reference facts.
                let selected_suites = prepared_inputs
                    .iter()
                    .map(|input| suite_facts[&input.suite_name].1.clone())
                    .collect::<Vec<_>>();
                let fixture_env = runner_config
                    .values
                    .get("fixture_env_file")
                    .map(PathBuf::from);
                if let Some(path) = &fixture_env {
                    results_writer.track_file(path)?;
                }
                results_writer.write(serde_json::json!({"kind":"selection",
        "fixture":{"env_file":fixture_env,"env_file_sha256":results_record::optional_hash(fixture_env.as_deref())?,
            "rest_uri":stock_rest, "rest_mv_uri":mv_rest, "exclusive":variant.exclusive(),
            "datasets":dataset_bindings, "ready_schema":ready.map(|(_, _, schema)| schema)},
        "suites":selected_suites, "preconfigured_catalogs": fixture_catalogs.as_ref().map(|catalogs| catalogs.evidence()),
        "unresolved_only":cli.only.as_deref().unwrap_or("").split(',').map(str::trim).filter(|id|!id.is_empty() && !all_available_case_ids.contains(*id)).collect::<Vec<_>>(),
        "unresolved_skip":cli.skip.as_deref().unwrap_or("").split(',').map(str::trim).filter(|id|!id.is_empty() && !all_available_case_ids.contains(*id)).collect::<Vec<_>>()}))?;
                selection_written.store(true, Ordering::Relaxed);
                let schedule = control_plan::schedule(&prepared_inputs);

                let selected_load_failure_count: usize = prepared_inputs
                    .iter()
                    .map(|input| input.load_failures.len())
                    .sum();
                failure_artifacts.record_build_provenance(
                    &run_record,
                    launch_profile,
                    selected_cluster_mode,
                    selected_cluster_size,
                );

                let launch_cluster_mode = if cli.dry_run || !needs_target {
                    ClusterMode::AllInOne
                } else {
                    selected_cluster_mode
                };
                let launch_cluster_size = if cli.dry_run || !needs_target {
                    1
                } else {
                    selected_cluster_size
                };
                let (test_sessions, controls) = if !cli.dry_run
                    && needs_target
                    && control_plan::required(&prepared_inputs)
                {
                    ensure!(
                        launch_cluster_mode == ClusterMode::CrossProcess,
                        "internal SQL controls require a runner-owned cross-process launch"
                    );
                    let auto_case_db = suite_configs
                        .iter()
                        .map(|(name, suite)| (name.clone(), suite.auto_case_db))
                        .collect();
                    match control_plan::build(
                        &prepared_inputs,
                        &schedule,
                        launch_cluster_size,
                        cluster::startup_timeout(),
                        &auto_case_db,
                        &cli.target_session_sql,
                        None,
                    )? {
                        Some((plan, execution)) => {
                            failure_artifacts.record_provenance("selected-control-intents".into(),serde_json::json!({
                    "role_launches":plan.planned_launch_summaries(),
                    "remaining_original_budget_millis":execution.deadline.saturating_duration_since(Instant::now()).as_millis(),
                    "has_role_restarts":execution.has_restarts,
                    "status":"frozen-intents-not-action-evidence",
                    "mysql_cumulative_slow_progress_handshake":"excluded-by-explicit-user-decision"}));
                            (Some(plan), Some(Arc::new(execution)))
                        }
                        None => (None, None),
                    }
                } else {
                    (None, None)
                };
                if !cli.dry_run && needs_target {
                    server_launch_attempted.store(true, Ordering::Release);
                }
                let startup_deadline = controls.as_ref().map(|controls| controls.deadline);
                let cluster_owner = launch_server(
                    launch_cluster_mode,
                    launch_cluster_size,
                    &base_dir,
                    launch_profile,
                    test_sessions,
                    &run_id,
                    startup_deadline,
                    fixture_catalogs.as_ref().filter(|_| {
                        !cli.dry_run
                            && needs_target
                            && selected_cluster_mode == ClusterMode::CrossProcess
                    }),
                )?;
                let launched_target_port = cluster_owner.target_port();
                let launched_target_host = cluster_owner.target_host().map(ToOwned::to_owned);
                let cluster_owner = Arc::new(Mutex::new(cluster_owner));
                let mut reference_run: Option<reference_run::ReferenceRun> = None;
                // Connections to clean up through, with the names each owns.
                let mut cleanups = Vec::new();
                let mut registrations = BTreeSet::new();
                let primary_result = (|| -> Result<i32> {
                    if let Some(evidence) = cluster_owner
                        .lock()
                        .map_err(|_| anyhow::anyhow!("server handle mutex poisoned"))?
                        .actual_build_information_evidence()?
                    {
                        failure_artifacts
                            .record_provenance("actual-role-build-information".into(), evidence);
                    }
                    // Resolve global connection params
                    let target_port = if needs_target {
                        resolve_effective_target_port(
                            launched_target_port,
                            cli.trino_port.as_deref(),
                            &runner_config,
                        )?
                    } else {
                        String::new()
                    };
                    let target_host = launched_target_host
                        .or_else(|| cli.host.clone())
                        .or_else(|| env_optional("NOVAROCKS_SQL_TEST_HOST"))
                        .or_else(|| runner_config.cluster.get("host").cloned())
                        .unwrap_or_else(|| "127.0.0.1".to_string());
                    let target_user = cli
                        .user
                        .clone()
                        .or_else(|| env_optional("NOVAROCKS_SQL_TEST_USER"))
                        .or_else(|| runner_config.cluster.get("user").cloned())
                        .unwrap_or_else(|| "root".to_string());
                    let fixture_conn = ConnectionConfig {
                        time_zone: corpus_session.time_zone.clone(),
                        host: target_host.clone(),
                        port: target_port.clone(),
                        user: target_user.clone(),
                        catalog: None,
                        db: None,
                    };
                    let role_probe_deadline = Instant::now() + cluster::startup_timeout();
                    if let Some(proof) = &external_proof {
                        proof.require_serving(&fixture_conn, role_probe_deadline)?;
                    }
                    if let Some(catalogs) = fixture_catalogs
                        .as_ref()
                        .filter(|_| !cli.dry_run && needs_target)
                    {
                        catalogs.require_serving(&fixture_conn, role_probe_deadline)?;
                    }
                    if !cli.dry_run && needs_target {
                        cleanups.push(EngineCleanup {
                            engine: execution_plan::Engine::NovaRocks,
                            connection: fixture_conn.clone(),
                            run_id: run_id.clone(),
                            ready_schema: ready.map(|(_, _, schema)| schema.to_owned()),
                            catalogs: batch
                                .catalogs
                                .iter()
                                .map(|purpose| purpose.name().to_owned())
                                .collect(),
                        });
                    }
                    if !cli.dry_run && needs_reference {
                        let reference = match (&cli.reference_url, &comparison_image) {
                            (Some(url), _) => reference_run::ReferenceRun::connect(url)?,
                            (None, image) => {
                                let env_file = subprocess_environment
                                    .get("NOVA_ENV_REST_ENV_FILE")
                                    .context(
                                    "starting Trino requires the fixture environment file (spark_env_file)",
                                )?;
                                reference_run::ReferenceRun::start(
                                    &base_dir,
                                    Path::new(env_file),
                                    image
                                        .as_ref()
                                        .context("the checked inputs omitted the Trino image")?,
                                )?
                            }
                        };
                        let reference = reference_run.insert(reference);
                        println!("reference={}", serde_json::to_string(reference.identity())?);
                        results_writer.write(serde_json::json!({
                            "kind": "reference",
                            "run_id": reference_run_id,
                            "server": reference.identity(),
                        }))?;
                        let catalogs = reference_catalogs(&cli, &selected_sources, &batch.cases);
                        reference.require_catalogs(&catalogs)?;
                        cleanups.push(EngineCleanup {
                            engine: execution_plan::Engine::Trino,
                            connection: reference.client_connection(&fixture_conn),
                            run_id: reference_run_id.clone(),
                            ready_schema: ready.map(|_| {
                                let requirement =
                                    variant.prepared_dataset.as_ref().expect("bound dataset");
                                reference_ready_schemas
                                    [&(requirement.dataset.as_str(), requirement.scale.clone())]
                                    .clone()
                            }),
                            catalogs: catalogs.into_iter().collect(),
                        });
                    }
                    if let Some((requirement, binding, _)) = ready {
                        for side in &cleanups {
                            let schema = side.ready_schema.as_deref().expect("bound READY schema");
                            registrations.insert(side.engine);
                            binding.register_in_rest(requirement.dataset, &stock_rest, schema)?;
                            let query_timeout = prepared_inputs
                                .iter()
                                .map(|input| input.query_timeout)
                                .max()
                                .unwrap_or(120);
                            binding.require_visible(
                                requirement.dataset,
                                schema,
                                &side.connection,
                                query_timeout,
                            )?;
                            results_writer.write(serde_json::json!({
                                "kind": "dataset_visibility",
                                "engine": side.engine,
                                "dataset": requirement.dataset.as_str(),
                                "scale": requirement.scale,
                                "publication": binding.publication_identity,
                                "status": "ok",
                            }))?;
                        }
                    }
                    // The execution pool consumes the frozen selection.
                    let pool = rayon::ThreadPoolBuilder::new()
                        .num_threads(jobs)
                        .build()
                        .context("failed to build rayon thread pool")?;

                    // Prepare all suites
                    let mut prepared_suites: Vec<PreparedSuite> = Vec::new();

                    for input in prepared_inputs {
                        let PreparedSqlInputs {
                            suite_name,
                            sql_dir,
                            result_dir,
                            sql_glob,
                            suite_catalog_override,
                            target_db_default,

                            verify_enabled,
                            query_timeout,
                            case_defaults,
                            cases,
                            load_failures,
                            suite_init_hook,
                            suite_cleanup_hook,
                            peer,
                        } = input;
                        let suite = suite_configs
                            .get(&suite_name)
                            .expect("selected suite already validated");
                        let target_catalog_name = suite_catalog_override
                            .clone()
                            .unwrap_or_else(|| suite.default_catalog.clone());
                        let target_conn_base = ConnectionConfig {
                            time_zone: corpus_session.time_zone.clone(),
                            host: target_host.clone(),
                            port: target_port.clone(),
                            user: target_user.clone(),
                            catalog: Some(target_catalog_name.clone()),
                            db: ready.map(|(_, _, schema)| schema.to_owned()).or_else(|| {
                                (!target_db_default.is_empty()).then_some(target_db_default)
                            }),
                        };

                        let target_admin_conn = ConnectionConfig {
                            catalog: None,
                            db: None,
                            ..target_conn_base.clone()
                        };

                        // Print suite header
                        println!("{}", "=".repeat(72));
                        println!(
                            "📋 {} correctness runner (jobs={})",
                            suite.name.to_uppercase(),
                            jobs
                        );
                        println!("{}", "=".repeat(72));
                        println!("mode={}", mode_name(cli.mode));
                        println!(
                            "cluster_mode={}",
                            match selected_cluster_mode {
                                ClusterMode::AllInOne => "all-in-one",
                                ClusterMode::CrossProcess => "cross-process",
                            }
                        );
                        println!("sql_dir={}", sql_dir.display());
                        println!("sql_glob={}", sql_glob);
                        if let Some(path) = runner_config.path.as_deref() {
                            println!("config={}", path.display());
                        }
                        if let Some(dir) = &result_dir {
                            println!("result_dir={}", dir.display());
                        }
                        println!("query_timeout={}s", query_timeout);
                        if needs_target {
                            println!("{}", summarize_connection("target", &target_conn_base));
                        }

                        if cli.mode == Mode::Verify {
                            println!("verify_enabled={}", verify_enabled);
                        }
                        if let Some(hook) = suite_init_hook.as_ref() {
                            println!("suite_init={}", hook.path.display());
                            if let Some(catalog) = hook.catalog.as_deref() {
                                println!("suite_env.catalog={}", catalog);
                            }
                            if let Some(db) = hook.db.as_deref() {
                                println!("suite_env.db={}", db);
                            }
                        }
                        if let Some(hook) = suite_cleanup_hook.as_ref() {
                            println!("suite_cleanup={}", hook.path.display());
                        }
                        let seq_count = cases.iter().filter(|c| c.sequential).count();
                        if seq_count > 0 {
                            println!(
                                "cases={} (parallel={}, sequential={})",
                                cases.len(),
                                cases.len() - seq_count,
                                seq_count
                            );
                        } else {
                            println!("cases={}", cases.len());
                        }
                        println!("{}", "=".repeat(72));

                        if cli.dry_run {
                            println!("selected cases for suite {}:", suite.name);
                            for case in &cases {
                                let file_name = case
                                    .source_file
                                    .file_name()
                                    .and_then(|s| s.to_str())
                                    .unwrap_or_default();
                                let seq_tag = if case.sequential { " [sequential]" } else { "" };
                                println!(
                                    "  {} ({}, steps={}{})",
                                    case.case_id,
                                    file_name,
                                    case.steps.len(),
                                    seq_tag,
                                );
                            }
                            continue;
                        }

                        let ctx = SuiteRunContext {
                            engine: execution_plan::Engine::NovaRocks,
                            ad_hoc: ad_hoc.is_some(),
                            run_id: run_id.clone(),
                            ready_schema: ready.map(|(_, _, schema)| schema.to_owned()),
                            shell_environment: subprocess_environment.clone().into_iter().collect(),
                            fixture_writers_settled: Arc::clone(&fixture_writers_settled),
                            namespace_catalogs: namespace_catalogs.clone(),
                            fixture_manifest: suite.manifest.clone(),
                            controls: controls.clone(),
                            suite_name: suite.name.clone(),
                            mode: cli.mode,
                            convert_legacy: cli.convert_legacy,
                            legacy_variant_offset_seconds: cli.legacy_variant_offset_seconds,

                            target_conn_base,

                            target_admin_conn,

                            result_dir,
                            actual_artifact_dir: actual_artifact_dir.clone(),
                            verify_enabled,
                            query_timeout,

                            auto_case_db: suite.manifest.conditions.auto_case_db.unwrap_or(false),
                            order_sensitive_default: cli.order_sensitive_default,
                            float_epsilon: cli.float_epsilon,
                            preview_lines: cli.preview_lines,
                            verified_step_output: verified_step_output.clone(),
                            update_expected: cli.update_expected,
                            session_defaults: suite
                                .manifest
                                .conditions
                                .session
                                .clone()
                                .unwrap_or_default(),
                            case_input: suite.manifest.conditions.case_input,
                            reference: Default::default(),
                            target_session_sql: cli.target_session_sql.clone(),
                            rewrite_explain_contains_as_not_contains: cli
                                .rewrite_explain_contains_as_not_contains
                                .clone(),
                            fail_fast: cli.fail_fast,
                            cluster_owner: Arc::clone(&cluster_owner),
                            failure_artifacts: Arc::clone(&failure_artifacts),
                            publication_catalog_control: publication_catalog_control.clone(),
                            private_mv_rest: private_mv_rest.clone(),
                            publication_service_control: publication_service_control.clone(),
                            results: Some(Arc::new({
                                let (config, fact) = &suite_facts[&suite.name];
                                results_record::SuiteRecorder::new(
                                    Arc::clone(&results_writer),
                                    config.clone(),
                                    fact.clone(),
                                )
                            })),
                        };

                        let references: BTreeMap<_, _> = cases
                            .iter()
                            .filter_map(|case| {
                                case_references
                                    .get(&(suite.name.clone(), case.case_id.clone()))
                                    .map(|reference| (case.case_id.clone(), reference.clone()))
                            })
                            .collect();
                        let plans = selected_sources
                            .plans
                            .get(&suite.name)
                            .cloned()
                            .unwrap_or_default();
                        let reference_context = reference_run.as_ref().map(|reference| {
                            let mut ctx = ctx.clone();
                            ctx.engine = execution_plan::Engine::Trino;
                            ctx.run_id = reference_run_id.clone();
                            ctx.shell_environment
                                .insert("NOVA_SQL_RUN_ID".into(), reference_run_id.clone());
                            ctx.ready_schema = cleanups
                                .iter()
                                .find(|side| side.engine == execution_plan::Engine::Trino)
                                .and_then(|side| side.ready_schema.clone());
                            ctx.target_admin_conn =
                                reference.client_connection(&ctx.target_admin_conn);
                            ctx.target_conn_base = reference.client_connection(&ConnectionConfig {
                                db: ctx
                                    .ready_schema
                                    .clone()
                                    .or_else(|| ctx.target_conn_base.db.clone()),
                                ..ctx.target_conn_base.clone()
                            });
                            ctx
                        });
                        let (ctx, reference) = match (reference_context, peer) {
                            (Some(reference), Some(peer)) => (
                                ctx,
                                Some(Box::new(PreparedSuite {
                                    ctx: reference,
                                    case_defaults: peer.case_defaults,
                                    case_references: BTreeMap::clone(&references),
                                    cases: peer.cases,
                                    load_failures: Vec::new(),
                                    init_hook: peer.init_hook,
                                    cleanup_hook: peer.cleanup_hook,
                                    plans: BTreeMap::new(),
                                    reference: None,
                                })),
                            ),
                            (Some(reference), None) => (reference, None),
                            (None, _) => (ctx, None),
                        };
                        prepared_suites.push(PreparedSuite {
                            ctx,
                            case_defaults,
                            case_references: references,
                            cases,
                            load_failures,
                            init_hook: suite_init_hook,
                            cleanup_hook: suite_cleanup_hook,
                            plans,
                            reference,
                        });
                    }

                    if cli.dry_run {
                        // --dry-run is the case-validation path: unloadable case files must
                        // fail it rather than being reported and then exiting zero.
                        let unloadable = selected_load_failure_count;
                        if unloadable > 0 {
                            println!("❌ ERROR: {unloadable} case file(s) failed to load");
                            return Ok(1);
                        }
                        return Ok(0);
                    }

                    if prepared_suites.is_empty() {
                        println!("❌ ERROR: no suites to run");
                        return Ok(1);
                    }

                    // Global abort flag for fail-fast
                    let abort = AtomicBool::new(false);
                    let stdout_lock = Mutex::new(());

                    let suite_outcomes = run_batch_with_hooks(
                        &prepared_suites,
                        &schedule,
                        &pool,
                        &abort,
                        &stdout_lock,
                        execute_suite_hook,
                    );

                    // Aggregate results
                    let mut grand_total = 0usize;
                    let mut grand_passed = 0usize;
                    let mut grand_failed = 0usize;
                    let mut grand_skipped = 0usize;
                    let mut all_case_timings: Vec<CaseTiming> = Vec::new();
                    let mut all_failed_cases: Vec<(String, String)> = Vec::new();
                    let mut all_cleanup_errors: Vec<String> = Vec::new();

                    for so in &suite_outcomes {
                        grand_total += so.total;
                        for co in &so.outcomes {
                            match co.status {
                                CaseStatus::Pass => grand_passed += 1,
                                CaseStatus::Fail => {
                                    grand_failed += 1;
                                    all_failed_cases
                                        .push((so.suite_name.clone(), co.case_id.clone()));
                                }
                                CaseStatus::Skipped => grand_skipped += 1,
                            }
                            all_case_timings.push(CaseTiming {
                                suite_name: so.suite_name.clone(),
                                case_id: co.case_id.clone(),
                                status: co.status,
                                elapsed: co.elapsed,
                            });
                        }
                        if !so.cleanup_errors.is_empty() {
                            failure_artifacts.record_provenance(
                                format!("suite-cleanup/{}", so.suite_name),
                                serde_json::json!(so.cleanup_errors),
                            );
                        }
                        all_cleanup_errors.extend(so.cleanup_errors.iter().cloned());
                    }

                    let total_cpu_time: Duration =
                        all_case_timings.iter().map(|timing| timing.elapsed).sum();

                    // Print summary
                    println!("\n{}", "=".repeat(72));
                    if suite_outcomes.len() == 1 {
                        println!(
                            "summary ({}, mode={})",
                            suite_outcomes[0].suite_name,
                            mode_name(cli.mode)
                        );
                    } else {
                        let names: Vec<&str> = suite_outcomes
                            .iter()
                            .map(|s| s.suite_name.as_str())
                            .collect();
                        println!(
                            "summary ({} suites: {}, mode={})",
                            names.len(),
                            names.join(", "),
                            mode_name(cli.mode)
                        );
                    }
                    println!("{}", "=".repeat(72));
                    println!("total={}", grand_total);
                    println!("pass={}", grand_passed);
                    println!("fail={}", grand_failed);
                    if grand_skipped > 0 {
                        println!("skipped={}", grand_skipped);
                    }
                    println!("cpu_time={:.2}s", total_cpu_time.as_secs_f64());
                    for so in &suite_outcomes {
                        println!(
                            "  suite {} wall_time={:.2}s",
                            so.suite_name,
                            so.wall_time.as_secs_f64()
                        );
                    }

                    let mut slowest_case_timings = all_case_timings.clone();
                    slowest_case_timings.sort_by_key(|timing| std::cmp::Reverse(timing.elapsed));
                    println!("\nslowest cases (top 5):");
                    for timing in slowest_case_timings.iter().take(5) {
                        println!(
                            "  [{}] {}: {:.2}s",
                            timing.suite_name,
                            timing.case_id,
                            timing.elapsed.as_secs_f64()
                        );
                    }

                    all_case_timings.sort_by(|a, b| {
                        a.suite_name
                            .cmp(&b.suite_name)
                            .then_with(|| b.elapsed.cmp(&a.elapsed))
                            .then_with(|| a.case_id.cmp(&b.case_id))
                    });
                    print!("{}", format_case_timings(&all_case_timings));

                    if !all_failed_cases.is_empty() {
                        println!("\nfailed cases:");
                        for (suite, case_id) in &all_failed_cases {
                            println!("  [{}] {}", suite, case_id);
                        }
                    }
                    if !all_cleanup_errors.is_empty() {
                        println!("\ncleanup errors:");
                        for err in &all_cleanup_errors {
                            println!("  {}", err);
                        }
                    }
                    println!("{}", "=".repeat(72));

                    *totals.lock().unwrap() = (grand_passed, grand_failed, grand_skipped);
                    results_writer.check()?;
                    if grand_failed > 0 || grand_skipped > 0 || !all_cleanup_errors.is_empty() {
                        return Ok(1);
                    }

                    Ok(0)
                })();
                let mut cleanup_record = Ok(());
                for side in &cleanups {
                    let execute = |sql: &str| {
                        session::execute_fixture_namespace_sql(&side.connection, 30, sql)
                    };
                    let mut ready_cleanup = None;
                    if registrations.contains(&side.engine)
                        && let Some((requirement, binding, _)) = ready
                        && let Some(schema) = &side.ready_schema
                    {
                        let (catalog, _) = requirement.dataset.catalog_and_namespace();
                        let cleanup = binding
                            .unregister_from_rest(requirement.dataset, &stock_rest, schema)
                            .and_then(|()| {
                                execute(&format!(
                                    "DROP SCHEMA IF EXISTS {}.{} RESTRICT",
                                    session::quote_identifier(catalog),
                                    session::quote_identifier(schema),
                                ))
                                .map(drop)
                            });
                        if let Err(error) = &cleanup {
                            eprintln!("READY namespace {schema} cleanup: {error:#}");
                        }
                        ready_cleanup = Some(serde_json::json!({
                            "catalog": catalog, "schema": schema,
                            "error": cleanup.err().map(|error| format!("{error:#}")),
                        }));
                    }
                    let installed = side.catalogs.iter().map(String::as_str).collect::<Vec<_>>();
                    let ordinary = if fixture_writers_settled.load(Ordering::Acquire) {
                        namespace_catalogs
                            .cleanup_catalogs(&installed)
                            .map(|catalogs| {
                                fixture_context::cleanup_shared_namespaces(
                                    &side.run_id,
                                    &reserved_ready_schemas,
                                    &catalogs,
                                    execute,
                                )
                            })
                    } else {
                        Err(anyhow::anyhow!(
                            "ordinary namespace cleanup skipped because a companion process exit is unconfirmed"
                        ))
                    };
                    let mut record = match ordinary {
                        Ok(observations) => serde_json::json!({
                            "kind": "namespace_cleanup", "ordinary": observations, "ready": ready_cleanup,
                        }),
                        Err(error) => serde_json::json!({
                            "kind": "namespace_cleanup", "ordinary_error": format!("{error:#}"), "ready": ready_cleanup,
                        }),
                    };
                    record["engine"] = serde_json::json!(side.engine);
                    failure_artifacts.record_provenance(
                        match side.engine {
                            execution_plan::Engine::NovaRocks => "namespace-cleanup".into(),
                            execution_plan::Engine::Trino => "reference-namespace-cleanup".into(),
                        },
                        record.clone(),
                    );
                    cleanup_record = cleanup_record.and(results_writer.write(record));
                }
                if let Some(reference) = reference_run.take() {
                    let exit = reference.stop();
                    if let Err(error) = &exit {
                        eprintln!("reference Trino cleanup: {error:#}");
                    }
                    let written = results_writer.write(serde_json::json!({
                        "kind": "reference_exit",
                        "exit": exit.as_ref().ok(),
                        "error": exit.as_ref().err().map(|error| format!("{error:#}")),
                    }));
                    cleanup_record = cleanup_record
                        .and(written)
                        .and(exit.map(drop).context("stop the reference Trino"));
                }
                let primary_result = primary_result.and_then(|code| cleanup_record.map(|()| code));
                let result = finish_run_with_server_cleanup_recorded(
                    cluster_owner,
                    primary_result,
                    failure_artifacts.as_ref(),
                    Some(&results_writer),
                    selected_cluster_mode == ClusterMode::AllInOne || !needs_target,
                    Some(&server_writers_exited),
                );
                server_recorded.store(true, Ordering::Relaxed);
                result
            })();
            let mut fixture_failures = Vec::new();
            if let Some(fixture) = publication_catalog_fixture.as_mut()
                && let Err(error) = fixture.shutdown()
            {
                fixture_failures.push(format!("join publication fixture: {error:#}"));
            }
            let launch_attempted = server_launch_attempted.load(Ordering::Acquire);
            if selection_written.load(Ordering::Relaxed) && !server_recorded.load(Ordering::Relaxed)
            {
                let status = if launch_attempted {
                    "unknown"
                } else {
                    "not_launched"
                };
                results_writer.write(serde_json::json!({
                    "kind": "server",
                    "cleanup": {"status":status,"error":null,"residual_pids":[]}
                }))?;
            }
            results_writer.write(serde_json::json!({
                "kind": "fixture", "start": if publication_catalog_fixture.is_some() {
                    "ok"
                } else if proxy_start_attempted {
                    "failed"
                } else {
                    "not_needed"
                },
                "error": if proxy_start_attempted && publication_catalog_fixture.is_none() {
                    fixture_primary.as_ref().err().map(|error| format!("{error:#}"))
                } else { None },
                "shutdown": {"status": if fixture_failures.is_empty() {"ok"} else {"failed"}, "errors": fixture_failures},
                "resources": [],
            }))?;
            results_writer.check()?;
            let (pass, fail, not_run) = *totals.lock().unwrap();
            run_totals.0 += pass;
            run_totals.1 += fail;
            run_totals.2 += not_run;
            all_writers_exited &=
                !launch_attempted || server_writers_exited.load(Ordering::Acquire);
            let primary_code = fixture_primary.as_ref().copied().unwrap_or(1);
            let code = if fixture_failures.is_empty() {
                primary_code
            } else {
                1
            };
            results_writer.write(serde_json::json!({
                "kind": "batch_end",
                "index": index + 1,
                "exit_code": code,
                "error": fixture_primary.as_ref().err().map(|error| format!("{error:#}")),
            }))?;
            ended_batches = index + 1;
            if !fixture_failures.is_empty() {
                failure_artifacts.record_provenance(
                    "fixture-cleanup".into(),
                    serde_json::json!(&fixture_failures),
                );
                bail!("fixture cleanup failed: {}", fixture_failures.join("; "));
            }
            fixture_primary?;
            suite_exit = suite_exit.max(code);
            // No consumer of the batch environment remains after its owners join.
            // A failed join ends the invocation without starting another batch.
            if multiple_launches {
                ensure!(
                    all_writers_exited && fixture_writers_settled.load(Ordering::Acquire),
                    "batch writer exit is unconfirmed; refusing to start a new role batch"
                );
                // SAFETY: batch actors, suite workers and child roles have joined.
                unsafe {
                    for (key, prior) in original_environment {
                        match prior {
                            Some(prior) => std::env::set_var(key, prior),
                            None => std::env::remove_var(key),
                        }
                    }
                }
            }
        }
        Ok(suite_exit)
    })();
    if let Some(planned) = batch_plan
        .get(ended_batches)
        .filter(|_| ended_batches < started_batches)
    {
        results_writer.write(serde_json::json!({
            "kind": "batch_end",
            "index": planned["index"],
            "exit_code": 1,
            "error": fixture_primary.as_ref().err().map(|error| format!("{error:#}")),
        }))?;
    }
    let stop_reason = if fixture_primary.is_err() {
        "preceding_batch_failure"
    } else {
        "fail_fast"
    };
    for (index, planned) in batch_plan.iter().enumerate().skip(started_batches) {
        results_writer.select_batch((index + 1) as u64);
        results_writer.write(serde_json::json!({
            "kind": "batch_unstarted",
            "planned": planned,
            "reason": stop_reason,
        }))?;
    }
    results_writer.select_batch(0);
    let exit_code = fixture_primary.as_ref().copied().unwrap_or(1);
    let (pass, fail, not_run) = run_totals;
    results_writer.write(serde_json::json!({
        "kind": "end", "completed": true, "exit_code": exit_code,
        "totals": {"pass":pass, "fail":fail, "not_run":not_run},
        "ended_at": results_record::now(),
    }))?;
    fixture_primary
}

/// One engine's connection and names, kept until its namespaces are gone.
struct EngineCleanup {
    engine: execution_plan::Engine,
    connection: ConnectionConfig,
    run_id: String,
    ready_schema: Option<String>,
    catalogs: Vec<String>,
}

/// The catalogs the cases of one batch need on the reference.
fn reference_catalogs(
    cli: &Cli,
    selected: &fixture_context::SelectedSources,
    batch: &BTreeMap<String, BTreeSet<String>>,
) -> BTreeSet<String> {
    batch
        .iter()
        .flat_map(|(suite, cases)| cases.iter().map(move |case| (suite, case)))
        .filter(|(suite, case)| {
            let plan = selected
                .plans
                .get(*suite)
                .and_then(|plans| plans.get(*case));
            execution_plan::case_engines(cli, plan).contains(&execution_plan::Engine::Trino)
        })
        .flat_map(|(suite, case)| {
            reference_run::catalog_needs(&selected.requirements[suite][case]).needed
        })
        .collect()
}

// This audit requires idle processes at entry and tracks cumulative counters
// through role replacements. Earlier writes can retain unresolved cleanup.
fn audits_detached_work(suite: &str) -> bool {
    suite == "query-lifecycle"
}

/// One actual fixture and launch profile, with only the selected members that
/// use them. Stable member order also gives batches a deterministic order.
struct FixtureLaunchBatch {
    variant: RunVariant,
    audit_detached_work: bool,
    cases: BTreeMap<String, BTreeSet<String>>,
    catalogs: BTreeSet<preconfigured_catalogs::CatalogPurpose>,
}

impl FixtureLaunchBatch {
    fn record(&self, index: usize) -> serde_json::Value {
        let members = self
            .cases
            .iter()
            .flat_map(|(suite, cases)| {
                cases
                    .iter()
                    .map(move |case| format!("sql-case:{suite}/{case}"))
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "index": index + 1,
            "profile": launch_profile_name(self.variant.profile),
            "fixture": self.variant.fixture.label(),
            "storage": self.variant.fixture.storage.label(),
            "suites": self.cases.keys().collect::<Vec<_>>(),
            "members": members,
        })
    }
}

fn fixture_launch_batches(
    variants: &BTreeMap<String, BTreeMap<String, RunVariant>>,
    requirements: &BTreeMap<String, BTreeMap<String, case_conditions::CaseRequirements>>,
) -> Vec<FixtureLaunchBatch> {
    let mut batches: Vec<FixtureLaunchBatch> = Vec::new();
    for (suite, cases) in variants {
        let audit_detached_work = audits_detached_work(suite);
        for (case, variant) in cases {
            let batch = if let Some(index) = batches
                .iter()
                .position(|b| b.variant == *variant && b.audit_detached_work == audit_detached_work)
            {
                &mut batches[index]
            } else {
                batches.push(FixtureLaunchBatch {
                    variant: variant.clone(),
                    audit_detached_work,
                    cases: BTreeMap::new(),
                    catalogs: BTreeSet::new(),
                });
                batches.last_mut().expect("added fixture batch")
            };
            batch
                .cases
                .entry(suite.clone())
                .or_default()
                .insert(case.clone());
            batch
                .catalogs
                .extend(requirements[suite][case].catalogs().iter().copied());
        }
    }
    batches
}

fn start_publication_catalog_fixture(
    runner_config: &mut RunnerConfig,
    needs_proxy: bool,
) -> Result<Option<publication_catalog::PublicationCatalogFixture>> {
    if !needs_proxy {
        return Ok(None);
    }
    let downstream = runner_config
        .values
        .get("iceberg_rest_uri")
        .cloned()
        .filter(|uri| !uri.trim().is_empty())
        .context("lake publication acceptance requires iceberg_rest_uri")?;
    let fixture = publication_catalog::PublicationCatalogFixture::start(downstream)?;
    // This fault proxy overlays SQL/engine transport only. Connector subprocesses
    // keep the physical publication's environment and container-side Spark URI.
    project_fixture_value(runner_config, "iceberg_rest_uri", fixture.uri());
    Ok(Some(fixture))
}

#[cfg(test)]
mod tests {
    mod selection;

    use crate::cluster::{
        ClusterMode, build_novarocks_command, discover_novarocks_binary_with_override,
        resolve_role_template, startup_timeout_from_env, validate_cluster_args,
    };
    use crate::config::substitute_placeholders;
    use crate::parser::{extract_suite_hook, load_sql_case_from_file};
    use crate::results::{load_expected_results, parse_output, write_result_file};
    use crate::runner::{is_transient_iceberg_commit_error, parse_selector_list};
    use crate::sql_error_codes::SqlErrorPhase;
    use crate::types::{
        ConnectionConfig, PublicationCatalogAction, PublicationCatalogFault,
        PublicationCatalogFaultDirective, PublicationCatalogFaultTarget,
        QueryLifecycleStructuredAssertion, QueryMeta, RuntimeFilterDetailExpectation, SqlCase,
        SqlErrorLocation, SqlErrorTier, SqlStep, SuiteHook,
    };
    use crate::{
        CaseStatus, Cli, Mode, annotate_failure_with_engine_error_code,
        bounded_fault_query_timeout, evaluate_expected_error_branch,
        evaluate_expected_error_branch_with_sql_error_descriptors, execute_target_session_sql_with,
        expected_engine_error_code_result, finish_expected_error_step,
        validate_publication_catalog_directives, verify_runtime_filter_structured_assertion,
    };
    use clap::Parser;
    use regex::Regex;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    #[test]
    fn refresh_update_count_requires_the_original_single_bigint_completion_row() {
        use crate::types::{
            SqlExecutionAttempt, SqlExecutionOutcome, SqlStatementOutcome, UpdateCountExpectation,
        };
        use novarocks_test_trino_client::{Column, StatementResult, TrinoValue, TypeSignature};

        let check = |sql: &str, result: StatementResult| {
            let step = SqlStep {
                query_number: 1,
                sql: sql.into(),
                meta: QueryMeta {
                    expect_update_count: Some(UpdateCountExpectation::Counted(3)),
                    ..Default::default()
                },
            };
            let outcome = SqlExecutionOutcome::from_attempt(SqlExecutionAttempt {
                ordinal: 1,
                statement_count: 1,
                statements: vec![SqlStatementOutcome {
                    ordinal: 1,
                    sql: sql.into(),
                    submission_started: true,
                    query_id: Some(result.query_id.clone()),
                    detail: None,
                    terminal_at: None,
                    completed: true,
                    result: Some(result),
                    failures: Vec::new(),
                }],
                local_failures: Vec::new(),
                execution: None,
                message: String::new(),
                succeeded: true,
            });
            crate::verify_update_count(
                &step,
                Some(&outcome),
                &mut crate::results_record::CaseEvidence::default(),
            )
        };

        let sql = "REFRESH MATERIALIZED VIEW mv";
        let result = StatementResult {
            terminal_stats: None,
            columns: vec![Column {
                name: "rows".into(),
                type_name: "bigint".into(),
                type_signature: TypeSignature::simple("bigint"),
            }],
            rows: vec![vec![TrinoValue::Integer(3)]],
            query_id: "query".into(),
            pages: 2,
            update_type: Some("REFRESH MATERIALIZED VIEW".into()),
            update_count: Some(3),
        };
        assert!(check(sql, result.clone()).is_ok());

        let mut missing = result.clone();
        missing.rows.clear();
        assert!(check(sql, missing).unwrap_err().contains("rows BIGINT"));

        let mut wrong_row = result.clone();
        wrong_row.rows[0][0] = TrinoValue::Integer(2);
        assert!(
            check(sql, wrong_row)
                .unwrap_err()
                .contains("observed Integer(2)")
        );

        let mut wrong_wire_count = result.clone();
        wrong_wire_count.update_count = Some(2);
        assert!(
            check(sql, wrong_wire_count)
                .unwrap_err()
                .contains("expected 3, observed 2")
        );

        let mut insert = result;
        insert.update_type = Some("INSERT".into());
        insert.columns.clear();
        insert.rows.clear();
        assert!(
            check(sql, insert.clone())
                .unwrap_err()
                .contains("requires REFRESH MATERIALIZED VIEW updateType")
        );
        assert!(check("INSERT INTO t VALUES 1", insert).is_ok());
    }

    #[test]
    fn publication_fault_after_exit_timing_rejects_orphan_and_wrong_restart_shapes() {
        use crate::types::PublicationCatalogFaultTiming;
        let mut case = test_case_with_meta(QueryMeta {
            publication_catalog_fault_timing: Some(
                PublicationCatalogFaultTiming::AfterCoordinatorExit,
            ),
            ..Default::default()
        });
        case.sequential = true;
        let valid = |case: &SqlCase, cluster_mode, mode| {
            validate_publication_catalog_directives(
                std::slice::from_ref(case),
                true,
                false,
                cluster_mode,
                mode,
                false,
            )
        };
        assert!(valid(&case, ClusterMode::CrossProcess, Mode::Verify).is_err());
        case.steps[0].meta.publication_catalog_fault = Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableLoad,
            fault: PublicationCatalogFault::CorruptPackage,
        });
        case.steps[0].meta.publication_catalog_fault_target =
            Some(PublicationCatalogFaultTarget::Table {
                namespace: "owned_ns".into(),
                table: "a_mv".into(),
            });
        assert!(valid(&case, ClusterMode::CrossProcess, Mode::Verify).is_err());
        case.steps[0].meta.restart_fe_after_step = true;
        assert!(valid(&case, ClusterMode::CrossProcess, Mode::Verify).is_ok());
        assert!(valid(&case, ClusterMode::AllInOne, Mode::Verify).is_err());
        assert!(valid(&case, ClusterMode::CrossProcess, Mode::Record).is_err());
        let mut no_target = case.clone();
        no_target.steps[0].meta.publication_catalog_fault_target = None;
        assert!(valid(&no_target, ClusterMode::CrossProcess, Mode::Verify).is_err());
        let mut wrong_fault = case.clone();
        wrong_fault.steps[0].meta.publication_catalog_fault =
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::AfterCommitBeforeResponse,
            });
        assert!(valid(&wrong_fault, ClusterMode::CrossProcess, Mode::Verify).is_err());
        case.steps[0].meta.publication_catalog_fault_timing = None;
        case.steps[0].meta.restart_fe_after_step = false;
        assert!(valid(&case, ClusterMode::CrossProcess, Mode::Verify).is_ok());
    }

    #[test]
    fn scoped_lost_response_requires_an_exact_target_and_one_client_attempt() {
        let mut case = test_case_with_meta(QueryMeta {
            publication_catalog_fault: Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::AfterCommitBeforeResponseHideTableLoad,
            }),
            ..Default::default()
        });
        case.sequential = true;
        let valid = |case: &SqlCase| {
            validate_publication_catalog_directives(
                std::slice::from_ref(case),
                true,
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false,
            )
        };
        assert!(valid(&case).is_err());
        case.steps[0].meta.publication_catalog_fault_target =
            Some(PublicationCatalogFaultTarget::Table {
                namespace: "owned_ns".into(),
                table: "t".into(),
            });
        assert!(valid(&case).is_ok());
        case.steps[0].meta.retry_count = Some(2);
        assert!(valid(&case).is_err());
    }

    #[test]
    fn unsupported_restart_owner_never_arms_an_after_exit_fault() {
        let mut server = ArtifactCapableServer;
        let mut called = false;
        let mut after_exit = || {
            called = true;
            Ok(())
        };
        assert!(
            crate::cluster::TestClusterOwner::restart_fe_with_after_exit_hook(
                &mut server,
                &mut after_exit,
            )
            .is_err()
        );
        assert!(!called);
    }

    #[test]
    fn actual_unconsumed_fault_finish_retains_restart_failure_and_releases_the_arm() {
        let mut fixture = super::publication_catalog::PublicationCatalogFixture::start(
            "http://127.0.0.1:9".into(),
        )
        .unwrap();
        let control = fixture.control().unwrap();
        let mut guard = Some(
            control
                .arm_next_for_table("table-load", "corrupt-package", "owned_ns", "a_mv")
                .unwrap(),
        );
        let mut evidence = crate::results_record::CaseEvidence::default();
        evidence.record_independent_failure(Some(2), "original restart failure".into());
        let mut log = String::new();
        assert!(!super::finish_publication_catalog_fault(
            &mut guard,
            2,
            &mut evidence,
            &mut log,
        ));
        assert!(guard.is_none());
        let failure = evidence.failure.as_ref().unwrap();
        assert_eq!(
            failure["primary_failure"]["error"],
            "original restart failure"
        );
        assert_eq!(failure["additional_failures"][0]["cleanup"], true);
        assert!(log.contains("publication catalog fault cleanup"));
        // A failed match oracle still completed the original control release.
        let unused = control.arm_next("table-load", "corrupt-package").unwrap();
        assert!(unused.finish().is_err());
        fixture.shutdown().unwrap();
    }

    #[test]
    fn compiled_execution_identity_manifest_is_exact_and_rejects_bad_entries() {
        let descriptors = super::parse_sql_error_manifest(
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShape\tExecution\n",
        )
        .unwrap();
        assert_eq!(
            descriptors,
            [crate::sql_error_codes::SqlErrorDescriptor {
                code: "UnsupportedCompiledShape",
                phase: SqlErrorPhase::Execution,
            }]
        );
        let production = super::production_sql_error_descriptors();
        assert_eq!(
            production
                .iter()
                .filter(|entry| entry.code == "UnsupportedCompiledShape")
                .count(),
            1,
            "the generated production manifest must register the exact identity once",
        );
        assert_eq!(
            crate::sql_error_codes::lookup_sql_error_descriptor(
                production,
                "UnsupportedCompiledShape"
            )
            .unwrap()
            .phase,
            SqlErrorPhase::Execution,
        );
        assert_eq!(
            crate::runner::extract_sql_error_code(
                "TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [UnsupportedCompiledShape] FULL OUTER hash join",
            )
            .as_deref(),
            Some("UnsupportedCompiledShape"),
        );
        for invalid in [
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShape\tAnalyze\n",
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShape\tParse\n",
            "schema_version=1\ncode\tphase\nCommitUnknown\tExecution\n",
            "schema_version=1\ncode\tphase\nUnsupportedcompiledShape\tExecution\n",
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShapeX\tExecution\n",
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShape\tExecution\nUnsupportedCompiledShape\tExecution\n",
            "schema_version=1\ncode\tphase\nUnsupportedCompiledShape\tExecution\textra\n",
        ] {
            assert!(
                super::parse_sql_error_manifest(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    fn test_runtime_dir() -> PathBuf {
        let dir = crate::resolve_repo_root()
            .expect("repo root")
            .join("tests/sql/.runtime/unit");
        fs::create_dir_all(&dir).expect("create test runtime dir");
        dir
    }

    fn temp_result_path(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before unix epoch")
            .as_nanos();
        test_runtime_dir().join(format!(
            "novarocks_sql_test_{}_{}_{}.result",
            name,
            std::process::id(),
            nanos
        ))
    }

    fn temp_sql_path(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before unix epoch")
            .as_nanos();
        test_runtime_dir().join(format!(
            "novarocks_sql_tests_{}_{}_{}.sql",
            name,
            std::process::id(),
            nanos
        ))
    }

    fn test_case_with_meta(meta: QueryMeta) -> SqlCase {
        SqlCase {
            expected_variables: Default::default(),
            namespace_rewrites: Default::default(),
            auto_db: String::new(),
            source_file: PathBuf::from("fault.sql"),
            case_id: "fault_case".to_string(),
            steps: vec![SqlStep {
                query_number: 1,
                sql: "select 1".to_string(),
                meta,
            }],
            case_dbs: vec![],
            sequential: false,
        }
    }

    #[test]
    fn exact_publication_target_requires_the_original_table_load_fault() {
        let mut case = test_case_with_meta(QueryMeta {
            publication_catalog_fault_target: Some(PublicationCatalogFaultTarget::Table {
                namespace: "owned_ns".into(),
                table: "a_mv".into(),
            }),
            ..QueryMeta::default()
        });
        case.sequential = true;
        assert!(
            validate_publication_catalog_directives(
                std::slice::from_ref(&case),
                true,
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_err()
        );
        case.steps[0].meta.publication_catalog_fault = Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableCommit,
            fault: PublicationCatalogFault::AfterCommitBeforeResponse,
        });
        assert!(
            validate_publication_catalog_directives(
                std::slice::from_ref(&case),
                true,
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_err()
        );
        case.steps[0].meta.publication_catalog_fault = Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableLoad,
            fault: PublicationCatalogFault::CorruptPackage,
        });
        assert!(
            validate_publication_catalog_directives(
                std::slice::from_ref(&case),
                true,
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_ok()
        );
        assert!(
            validate_publication_catalog_directives(
                std::slice::from_ref(&case),
                false,
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn delivered_consumer_assertion_does_not_require_apply() {
        use novarocks_cluster_harness as harness;

        let snapshot = harness::QueryLifecycleStructuredSnapshot {
            execution_id: Some("1:2:3".to_string()),
            process_namespace: 1,
            local_sequence: 2,
            attempt_id: 3,
            failure_fact: None,
            failure_detail: None,
            failure_site: None,
            worker_node_executions_converged: false,
            runtime_filter: harness::RuntimeFilterTerminalRollup::Available {
                participants: vec![harness::RuntimeFilterParticipantTerminalTelemetry {
                    participant: harness::RuntimeFilterTerminalParticipant {
                        process_id: "018f3d8a-2b4c-7d6e-8f90-123456789abc"
                            .parse()
                            .expect("fixture UUIDv7 backend process id"),
                    },
                    telemetry: harness::RuntimeFilterParticipantTerminalTelemetryValue::Available(
                        harness::RuntimeFilterParticipantTerminalDetails {
                            channels: Vec::new(),
                            producer_streams: Vec::new(),
                            transport_routes: Vec::new(),
                            consumers: vec![harness::RuntimeFilterConsumerTerminalDetail {
                                channel_binding_id: 1,
                                channel_id: 2,
                                consumer_binding_id: 3,
                                task_key: None,
                                latest_delivered_logical_version: Some(1),
                                latest_applied_logical_version: None,
                                subscription_terminal:
                                    harness::RuntimeFilterSubscriptionTerminal::Completed,
                                row_evaluations: 0,
                                input_rows: 0,
                                output_rows: 0,
                            }],
                        },
                    ),
                }],
                totals: harness::RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                    harness::RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable,
                ),
            },
        };
        let delivered = QueryLifecycleStructuredAssertion {
            runtime_filter_availability: None,
            runtime_filter_details: vec![RuntimeFilterDetailExpectation::DeliveredConsumer],
            runtime_filter_totals_at_least: Vec::new(),
        };
        assert!(verify_runtime_filter_structured_assertion(&delivered, &snapshot).is_ok());

        let delivered_and_applied = QueryLifecycleStructuredAssertion {
            runtime_filter_details: vec![RuntimeFilterDetailExpectation::DeliveredAppliedConsumer],
            ..delivered
        };
        assert!(
            verify_runtime_filter_structured_assertion(&delivered_and_applied, &snapshot).is_err()
        );
    }

    #[test]
    fn expect_error_code_result_accepts_matching_code() {
        expected_engine_error_code_result(
            "ERROR (0.01s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [CommitUnknown] commit outcome unavailable",
            "CommitUnknown",
        )
        .expect("matching code should pass");
    }

    #[test]
    fn expect_error_code_result_reports_missing_code() {
        let err = expected_engine_error_code_result(
            "ERROR (0.01s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: plain error",
            "CommitUnknown",
        )
        .expect_err("missing code should fail");

        assert!(
            err.contains("expected engine error code \"CommitUnknown\", got None"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn expect_error_code_takes_precedence_over_expect_error() {
        let meta = QueryMeta {
            expect_error: Some("different substring".to_string()),
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };

        let result = evaluate_expected_error_branch(
            &meta,
            false,
            "ERROR (0.01s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [CommitUnknown] commit outcome unavailable",
        )
        .expect("expected branch should be active");

        assert_eq!(result, Ok(()));
    }

    #[test]
    fn expect_error_code_branch_fails_when_query_succeeds() {
        let meta = QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };

        let err = evaluate_expected_error_branch(&meta, true, "")
            .expect("expected branch should be active")
            .expect_err("success should fail an expected code branch");

        assert!(
            err.contains("expected engine error code \"CommitUnknown\", but query succeeded"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn expect_error_code_branch_reports_mismatched_code() {
        let meta = QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };

        let err = evaluate_expected_error_branch(
            &meta,
            false,
            "ERROR (0.01s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [ProtocolDecodeError] bad payload",
        )
        .expect("expected branch should be active")
        .expect_err("wrong code should fail");

        assert!(
            err.contains(
                "expected engine error code \"CommitUnknown\", got Some(\"ProtocolDecodeError\")"
            ),
            "unexpected error: {err}"
        );
        assert!(err.contains("[ProtocolDecodeError] bad payload"));
    }

    #[test]
    fn expect_error_code_branch_reports_missing_code() {
        let meta = QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };

        let err = evaluate_expected_error_branch(
            &meta,
            false,
            "ERROR (0.01s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: plain error",
        )
        .expect("expected branch should be active")
        .expect_err("missing code should fail");

        assert!(
            err.contains("expected engine error code \"CommitUnknown\", got None"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn sql_error_assertions_match_code_phase_and_location() {
        let meta = QueryMeta {
            expect_sql_code: Some("sql.parse.unsupported_statement".to_string()),
            expect_sql_phase: Some(SqlErrorPhase::Parse),
            expect_error_at: Some(SqlErrorLocation {
                line: 7,
                column: 11,
            }),
            expect_error_tier: Some(SqlErrorTier::Target),
            ..QueryMeta::default()
        };
        let error = "TrinoError { name=SYNTAX_ERROR type=USER_ERROR code=1 }: [sql.parse.unsupported_statement] at line 7, column 11: unsupported statement";

        assert_eq!(
            evaluate_expected_error_branch_with_sql_error_descriptors(
                &meta,
                false,
                error,
                crate::production_sql_error_descriptors(),
            ),
            Some(Ok(()))
        );
    }

    #[test]
    fn sql_error_assertions_report_code_phase_and_location_mismatches() {
        let code_meta = QueryMeta {
            expect_sql_code: Some("sql.test.fixture".to_string()),
            ..QueryMeta::default()
        };
        let error = evaluate_expected_error_branch_with_sql_error_descriptors(
            &code_meta,
            false,
            "[sql.test.analyze] wrong code",
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect("SQL assertion branch should be active")
        .expect_err("different code must fail");
        assert!(error.contains("expected SQL error code"), "{error}");

        let phase_meta = QueryMeta {
            expect_sql_code: Some("sql.test.analyze".to_string()),
            expect_sql_phase: Some(SqlErrorPhase::Parse),
            ..QueryMeta::default()
        };
        let error = evaluate_expected_error_branch_with_sql_error_descriptors(
            &phase_meta,
            false,
            "[sql.test.analyze] wrong phase",
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect("SQL assertion branch should be active")
        .expect_err("different phase must fail");
        assert!(error.contains("expected SQL error phase Parse"), "{error}");

        let location_meta = QueryMeta {
            expect_error_at: Some(SqlErrorLocation { line: 2, column: 3 }),
            ..QueryMeta::default()
        };
        let error = evaluate_expected_error_branch_with_sql_error_descriptors(
            &location_meta,
            false,
            "[sql.test.fixture] at line 2, column 4: wrong location",
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect("SQL assertion branch should be active")
        .expect_err("different location must fail");
        assert!(error.contains("expected error at 2:3"), "{error}");
    }

    #[test]
    fn sql_error_assertion_fails_when_query_succeeds() {
        let meta = QueryMeta {
            expect_sql_code: Some("sql.test.fixture".to_string()),
            ..QueryMeta::default()
        };

        let error = evaluate_expected_error_branch_with_sql_error_descriptors(
            &meta,
            true,
            "",
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect("SQL assertion branch should be active")
        .expect_err("unexpected success must fail");
        assert!(
            error.contains("expected SQL error code \"sql.test.fixture\", but query succeeded"),
            "{error}"
        );
    }

    #[test]
    fn failure_log_includes_engine_error_code_when_available() {
        let msg = "target execute failed: FAIL (0.00s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [QueryTimeout] slow query";

        assert_eq!(
            annotate_failure_with_engine_error_code(msg, msg),
            "engine_error_code=QueryTimeout target execute failed: FAIL (0.00s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [QueryTimeout] slow query"
        );
    }

    #[test]
    fn failure_log_includes_sql_error_code_when_available() {
        let msg = "target execute failed: FAIL (0.00s): TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [sql.analyze.unavailable_implementation] compiled implementation unavailable";

        assert_eq!(
            annotate_failure_with_engine_error_code(msg, msg),
            format!("sql_error_code=sql.analyze.unavailable_implementation {msg}")
        );
        assert_eq!(
            annotate_failure_with_engine_error_code(
                "target execute failed",
                "TrinoError { name=GENERIC_INTERNAL_ERROR type=INTERNAL_ERROR code=65536 }: [sql.analyze.unavailable_implementation] compiled implementation unavailable"
            ),
            "sql_error_code=sql.analyze.unavailable_implementation target execute failed"
        );
    }

    #[test]
    fn failure_log_preserves_existing_code_tags_without_duplicates() {
        for msg in [
            "engine_error_code=QueryTimeout target execute failed: [QueryTimeout] slow query",
            "sql_error_code=sql.analyze.unavailable_implementation target execute failed",
            "engine_error_code=UnsupportedCompiledShape sql_error_code=sql.analyze.unavailable_implementation target execute failed",
        ] {
            assert_eq!(annotate_failure_with_engine_error_code(msg, msg), msg);
        }
    }

    #[test]
    fn failure_log_adds_missing_code_tag_without_replacing_existing_tag() {
        let msg = "engine_error_code=UnsupportedCompiledShape target execute failed";
        let annotated = annotate_failure_with_engine_error_code(
            msg,
            "[sql.analyze.unavailable_implementation] compiled implementation unavailable",
        );
        assert_eq!(
            annotated,
            format!("sql_error_code=sql.analyze.unavailable_implementation {msg}")
        );
        assert_eq!(
            annotate_failure_with_engine_error_code(&annotated, &annotated),
            annotated
        );

        let msg = "sql_error_code=sql.analyze.unavailable_implementation target execute failed";
        assert_eq!(
            annotate_failure_with_engine_error_code(
                msg,
                "[UnsupportedCompiledShape] unsupported plan"
            ),
            format!("engine_error_code=UnsupportedCompiledShape {msg}")
        );
    }

    #[test]
    fn failure_log_leaves_plain_errors_unclassified() {
        let msg = "target execute failed: plain execution error";

        assert_eq!(annotate_failure_with_engine_error_code(msg, msg), msg);
    }

    struct MissingBeLogEvidenceServer;

    impl crate::cluster::TestClusterOwner for MissingBeLogEvidenceServer {
        fn target_host(&self) -> Option<&str> {
            Some("127.0.0.1")
        }

        fn target_port(&self) -> Option<u16> {
            Some(9030)
        }

        fn be_count(&self) -> usize {
            1
        }

        fn be_log_count(&self, _index: usize, _needle: &str) -> anyhow::Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn expected_error_be_log_directive_failure_prevents_pass_marker() {
        let step = SqlStep {
            query_number: 1,
            sql: "SELECT rejected".to_string(),
            meta: QueryMeta {
                expect_error: Some("planned rejection".to_string()),
                be_log_contains: vec!["be_log_ingress rejected".to_string()],
                ..QueryMeta::default()
            },
        };
        let cluster_owner: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(MissingBeLogEvidenceServer)));
        let mut log = String::new();

        let passed = finish_expected_error_step(
            &step,
            true,
            "planned rejection",
            &cluster_owner,
            &crate::be_log_directive::BeLogSnapshot::default(),
            &mut log,
        );

        assert!(!passed, "directive failure must fail the step");
        assert!(log.contains("BE log directive failed"), "{log}");
        assert!(!log.contains("PASS (expected error matched)"), "{log}");
    }

    struct PresentBeLogEvidenceServer(MissingBeLogEvidenceServer);

    impl crate::cluster::TestClusterOwner for PresentBeLogEvidenceServer {
        fn target_host(&self) -> Option<&str> {
            self.0.target_host()
        }

        fn target_port(&self) -> Option<u16> {
            self.0.target_port()
        }

        fn be_count(&self) -> usize {
            self.0.be_count()
        }

        fn be_log_count(&self, _index: usize, _needle: &str) -> anyhow::Result<usize> {
            Ok(1)
        }
    }

    #[test]
    fn expected_error_runs_be_log_directives_before_pass_marker() {
        let step = SqlStep {
            query_number: 1,
            sql: "SELECT rejected".to_string(),
            meta: QueryMeta {
                expect_error_code: Some("ProtocolDecodeError".to_string()),
                be_log_contains: vec!["be_log_ingress rejected".to_string()],
                ..QueryMeta::default()
            },
        };
        let cluster_owner: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(PresentBeLogEvidenceServer(
                MissingBeLogEvidenceServer,
            ))));
        let mut log = String::new();

        assert!(finish_expected_error_step(
            &step,
            true,
            "[ProtocolDecodeError] planned rejection",
            &cluster_owner,
            &crate::be_log_directive::BeLogSnapshot::default(),
            &mut log,
        ));

        let directive = log.find("@be_log_contains PASS").expect("directive PASS");
        let expected_error = log
            .find("PASS (expected error matched)")
            .expect("expected-error PASS");
        assert!(directive < expected_error, "{log}");
    }

    #[test]
    fn verified_step_cli_is_opt_in_and_requires_a_selector_and_new_output() {
        let parse = |extra: &[&str]| {
            use clap::Parser;
            crate::Cli::try_parse_from(
                ["runner", "--suite", "boundary"]
                    .into_iter()
                    .chain(extra.iter().copied()),
            )
        };
        let ordinary = parse(&[]).unwrap();
        assert!(ordinary.notify_verified_step.is_none() && ordinary.verified_step_output.is_none());
        assert!(parse(&["--notify-verified-step", "boundary/boundary/3"]).is_err());
        assert!(parse(&["--verified-step-output", "receipt"]).is_err());
        for selector in [
            "boundary",
            "/boundary/3",
            "boundary//3",
            "boundary/boundary/x",
            "boundary/boundary/3/4",
        ] {
            assert!(
                parse(&[
                    "--notify-verified-step",
                    selector,
                    "--verified-step-output",
                    "receipt"
                ])
                .is_err()
            );
        }
        let cli = parse(&[
            "--notify-verified-step",
            "boundary/boundary/3",
            "--verified-step-output",
            "receipt",
        ])
        .unwrap();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(cli.verified_step_output.unwrap());
        std::fs::write(&path, "previous run\n").unwrap();
        assert!(
            super::verified_step::VerifiedStepOutput::create(
                cli.notify_verified_step.unwrap(),
                &path
            )
            .is_err()
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), "previous run\n");
    }

    #[test]
    fn cli_allows_extension_listing_without_a_suite() {
        let cli = crate::Cli::try_parse_from(["novarocks-sql-test", "--list-extensions"])
            .expect("extension listing should not require a suite");

        assert!(cli.list_extensions);
        assert_eq!(cli.suite, None);
    }

    #[test]
    fn cli_allows_correctness_suite_listing_without_a_suite() {
        let cli = crate::Cli::try_parse_from(["novarocks-sql-test", "--list-suites"])
            .expect("suite listing should not require a suite");

        assert!(cli.list_suites);
        assert_eq!(cli.suite, None);
    }

    #[test]
    fn cli_cluster_mode_defaults_to_all_in_one() {
        let cli = crate::Cli::parse_from(["novarocks-sql-test", "--suite", "ssb"]);
        assert_eq!(cli.cluster_mode, ClusterMode::AllInOne);
    }

    #[test]
    fn target_session_sql_defaults_to_empty() {
        let cli = crate::Cli::parse_from(["novarocks-sql-test", "--suite", "ssb"]);

        assert!(cli.target_session_sql.is_empty());
        assert!(cli.rewrite_explain_contains_as_not_contains.is_empty());
    }

    #[test]
    fn rewrite_explain_contains_flag_preserves_requested_substrings() {
        let cli = crate::Cli::parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--rewrite-explain-contains-as-not-contains",
            "producer binding",
            "--rewrite-explain-contains-as-not-contains",
            "consumer binding",
        ]);

        assert_eq!(
            cli.rewrite_explain_contains_as_not_contains,
            ["producer binding", "consumer binding"]
        );
    }

    #[test]
    fn target_session_sql_repeated_arguments_preserve_order() {
        let cli = crate::Cli::parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--target-session-sql",
            "SET SESSION first = true",
            "--target-session-sql",
            "SET SESSION second = false",
        ]);

        assert_eq!(
            cli.target_session_sql,
            ["SET SESSION first = true", "SET SESSION second = false"]
        );
    }

    #[test]
    fn target_session_sql_failure_prevents_case_step() {
        let statements = vec![
            "SET SESSION first = true".to_string(),
            "SET SESSION rejected = true".to_string(),
        ];
        let mut events = Vec::new();

        let setup =
            execute_target_session_sql_with(&mut events, &statements, |events, statement| {
                events.push(statement.to_string());
                if statement.contains("rejected") {
                    Err("session override rejected".to_string())
                } else {
                    Ok(())
                }
            });
        if setup.is_ok() {
            events.push("CASE STEP".to_string());
        }

        assert_eq!(
            setup,
            Err(
                "target session SQL failed for \"SET SESSION rejected = true\": session override rejected"
                    .to_string()
            )
        );
        assert_eq!(
            events,
            ["SET SESSION first = true", "SET SESSION rejected = true"]
        );
        assert!(!events.iter().any(|event| event == "CASE STEP"));
    }

    #[test]
    fn cli_cluster_mode_accepts_cross_process() {
        let cli = crate::Cli::parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--cluster-mode",
            "cross-process",
        ]);
        assert_eq!(cli.cluster_mode, ClusterMode::CrossProcess);
    }

    #[test]
    fn cli_accepts_failure_artifact_directory_override() {
        let cli = crate::Cli::parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--failure-artifact-dir",
            "logs/custom-sql-failures",
        ]);
        assert_eq!(
            cli.failure_artifact_dir.as_deref(),
            Some("logs/custom-sql-failures")
        );
    }

    #[test]
    fn default_empty_process_diagnostics_do_not_prove_writer_exit() {
        // This owner uses the trait defaults for shutdown, residual IDs and
        // writer settlement; successful control alone grants no cleanup proof.
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ArtifactCapableServer)));
        let root = tempfile::TempDir::new().unwrap();
        let artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: root.path().join("artifacts"),
                lane: "correctness".into(),
                suites: vec!["analytic".into()],
            },
        );
        let path = root.path().join("results.jsonl");
        let results =
            crate::results_record::ResultsWriter::create(root.path(), path.to_str()).unwrap();
        let writer = AtomicBool::new(true);
        assert_eq!(
            super::finish_run_with_server_cleanup_recorded(
                server,
                Ok(0),
                &artifacts,
                Some(&results),
                false,
                Some(&writer),
            )
            .unwrap(),
            0
        );
        assert!(!writer.load(Ordering::Acquire));
        let record: serde_json::Value =
            serde_json::from_str(fs::read_to_string(path).unwrap().lines().next().unwrap())
                .unwrap();
        assert_eq!(record["cleanup"]["status"], "ok");
        assert_eq!(record["cleanup"]["residual_pids"], serde_json::json!([]));
        assert_eq!(record["cleanup"]["writer_exit_observed"], false);
    }

    struct WriterExitServer {
        observed: bool,
        shutdown_fails: bool,
        residual: bool,
        shutdown_started: bool,
    }

    impl crate::cluster::TestClusterOwner for WriterExitServer {
        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
        fn be_count(&self) -> usize {
            3
        }
        fn writer_exit_observed(&self) -> bool {
            self.shutdown_started && self.observed
        }
        fn residual_process_ids(&self) -> Vec<u32> {
            if self.residual { vec![4242] } else { vec![] }
        }
        fn shutdown(&mut self) -> anyhow::Result<()> {
            self.shutdown_started = true;
            if self.shutdown_fails {
                anyhow::bail!("original lifecycle control failure");
            }
            Ok(())
        }
    }

    #[test]
    fn writer_exit_fact_is_separate_from_original_run_and_shutdown_failures() {
        for observed in [false, true] {
            for shutdown_fails in [false, true] {
                for external in [false, true] {
                    for residual in [false, true] {
                        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
                            Arc::new(Mutex::new(Box::new(WriterExitServer {
                                observed,
                                shutdown_fails,
                                residual,
                                shutdown_started: false,
                            })));
                        let root = tempfile::TempDir::new().unwrap();
                        let artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
                            crate::failure_artifacts::FailureArtifactContext {
                                root: root.path().join("artifacts"),
                                lane: "correctness".into(),
                                suites: vec!["analytic".into()],
                            },
                        );
                        let path = root.path().join("results.jsonl");
                        let results = crate::results_record::ResultsWriter::create(
                            root.path(),
                            path.to_str(),
                        )
                        .unwrap();
                        let writer = AtomicBool::new(!observed);
                        let error = super::finish_run_with_server_cleanup_recorded(
                            server,
                            Err(anyhow::anyhow!("original SQL failure")),
                            &artifacts,
                            Some(&results),
                            external,
                            Some(&writer),
                        )
                        .unwrap_err();
                        let message = format!("{error:#}");
                        assert!(message.contains("original SQL failure"), "{message}");
                        if shutdown_fails {
                            assert!(
                                message.contains("original lifecycle control failure"),
                                "{message}"
                            );
                        }
                        let expected = observed && !external && !residual;
                        assert_eq!(writer.load(Ordering::Acquire), expected);
                        let records: Vec<serde_json::Value> = fs::read_to_string(path)
                            .unwrap()
                            .lines()
                            .map(|line| serde_json::from_str(line).unwrap())
                            .collect();
                        assert_eq!(records.len(), 1);
                        assert_eq!(records[0]["cleanup"]["writer_exit_observed"], expected);
                        let expected_status = if shutdown_fails || residual {
                            "failed"
                        } else if external {
                            "external"
                        } else {
                            "ok"
                        };
                        assert_eq!(records[0]["cleanup"]["status"], expected_status);
                    }
                }
            }
        }
    }

    struct CleanupFailureServer {
        shutdown_started: bool,
    }

    impl crate::cluster::TestClusterOwner for CleanupFailureServer {
        fn target_host(&self) -> Option<&str> {
            Some("127.0.0.1")
        }

        fn target_port(&self) -> Option<u16> {
            Some(9030)
        }

        fn residual_process_ids(&self) -> Vec<u32> {
            vec![4242]
        }

        fn be_count(&self) -> usize {
            1
        }

        fn failure_log_sources(
            &self,
            max_backend_logs: usize,
            max_history_tail_bytes: usize,
        ) -> anyhow::Result<Option<crate::cluster::ServerFailureLogSources>> {
            if self.shutdown_started {
                anyhow::bail!("runtime logs were removed during shutdown");
            }
            Ok(Some(crate::cluster::ServerFailureLogSources::from_inline(
                1,
                "FE shutdown failure".to_string(),
                (max_backend_logs > 0)
                    .then(|| "BE shutdown failure".to_string())
                    .into_iter()
                    .collect(),
                max_history_tail_bytes,
            )))
        }

        fn shutdown(&mut self) -> anyhow::Result<()> {
            self.shutdown_started = true;
            anyhow::bail!("injected shutdown failure")
        }
    }

    #[test]
    fn post_launch_cleanup_reports_primary_shutdown_and_residual_failures() {
        let server: std::sync::Arc<std::sync::Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Box::new(CleanupFailureServer {
                shutdown_started: false,
            })));
        let temp = tempfile::TempDir::new().expect("temp dir");
        let failure_artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: temp.path().join("artifacts"),
                lane: "correctness".to_string(),
                suites: vec!["analytic".to_string()],
            },
        );
        let error = super::finish_run_with_server_cleanup(
            server,
            Err(anyhow::anyhow!("injected execution failure")),
            &failure_artifacts,
        )
        .expect_err("primary and cleanup failures must be returned together");
        let message = format!("{error:#}");
        assert!(message.contains("injected execution failure"), "{message}");
        assert!(message.contains("injected shutdown failure"), "{message}");
        assert!(message.contains("4242"), "{message}");
        assert_eq!(
            fs::read_dir(temp.path().join("artifacts"))
                .expect("cleanup failure artifacts")
                .count(),
            1
        );
    }

    #[test]
    fn server_cleanup_failure_captures_a_terminal_snapshot() {
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(CleanupFailureServer {
                shutdown_started: false,
            })));
        let temp = tempfile::TempDir::new().expect("temp dir");
        let artifact_root = temp.path().join("artifacts");
        let failure_artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: artifact_root.clone(),
                lane: "correctness".to_string(),
                suites: vec!["analytic".to_string()],
            },
        );

        let results_path = temp.path().join("results.jsonl");
        let results =
            crate::results_record::ResultsWriter::create(temp.path(), results_path.to_str())
                .unwrap();
        let observed_exit = AtomicBool::new(true);
        let error = super::finish_run_with_server_cleanup_recorded(
            server,
            Ok(0),
            &failure_artifacts,
            Some(&results),
            false,
            Some(&observed_exit),
        )
        .expect_err("cleanup failure must fail a successful run");
        assert!(!observed_exit.load(Ordering::Acquire));
        let records = fs::read_to_string(results_path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["kind"], "server");
        assert_eq!(records[0]["cleanup"]["status"], "failed");
        assert!(
            records[0]["cleanup"]["error"]
                .as_str()
                .unwrap()
                .contains("injected shutdown failure")
        );
        assert_eq!(
            records[0]["cleanup"]["residual_pids"],
            serde_json::json!([])
        );
        assert!(
            format!("{error:#}").contains("injected shutdown failure"),
            "{error:#}"
        );
        let artifact_dirs = fs::read_dir(&artifact_root)
            .expect("cleanup failure artifacts")
            .map(|entry| entry.expect("artifact entry").path())
            .collect::<Vec<_>>();
        assert_eq!(artifact_dirs.len(), 1);
        assert!(
            artifact_dirs[0]
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("terminal")
        );
    }

    struct ArtifactCapableServer;

    impl crate::cluster::TestClusterOwner for ArtifactCapableServer {
        fn target_host(&self) -> Option<&str> {
            Some("127.0.0.1")
        }

        fn target_port(&self) -> Option<u16> {
            Some(9030)
        }

        fn be_count(&self) -> usize {
            1
        }

        fn failure_log_sources(
            &self,
            max_backend_logs: usize,
            max_history_tail_bytes: usize,
        ) -> anyhow::Result<Option<crate::cluster::ServerFailureLogSources>> {
            Ok(Some(crate::cluster::ServerFailureLogSources::from_inline(
                1,
                "FE log".to_string(),
                (max_backend_logs > 0)
                    .then(|| "BE log".to_string())
                    .into_iter()
                    .collect(),
                max_history_tail_bytes,
            )))
        }
    }

    struct RetentionTrackingServer {
        events: Arc<Mutex<Vec<&'static str>>>,
        fail_snapshot: bool,
    }

    impl crate::cluster::TestClusterOwner for RetentionTrackingServer {
        fn target_host(&self) -> Option<&str> {
            None
        }

        fn target_port(&self) -> Option<u16> {
            None
        }

        fn failure_log_sources(
            &self,
            max_backend_logs: usize,
            max_history_tail_bytes: usize,
        ) -> anyhow::Result<Option<crate::cluster::ServerFailureLogSources>> {
            if self.fail_snapshot {
                anyhow::bail!("injected original snapshot failure");
            }
            crate::cluster::TestClusterOwner::failure_log_sources(
                &ArtifactCapableServer,
                max_backend_logs,
                max_history_tail_bytes,
            )
        }

        fn retain_runtime_artifacts(&mut self) {
            self.events.lock().unwrap().push("retain");
        }

        fn shutdown(&mut self) -> anyhow::Result<()> {
            self.events.lock().unwrap().push("shutdown");
            Ok(())
        }
    }

    #[test]
    fn failed_run_retains_original_diagnostics_before_server_cleanup() {
        let directory = tempfile::TempDir::new().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(RetentionTrackingServer {
                events: Arc::clone(&events),
                fail_snapshot: false,
            })));
        let artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: directory.path().join("failures"),
                lane: "correctness".into(),
                suites: vec!["analytic".into()],
            },
        );
        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(1), &artifacts).unwrap(),
            1
        );
        assert_eq!(*events.lock().unwrap(), ["retain", "shutdown"]);
    }

    #[test]
    fn successful_run_does_not_retain_original_diagnostics_during_cleanup() {
        let directory = tempfile::TempDir::new().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(RetentionTrackingServer {
                events: Arc::clone(&events),
                fail_snapshot: false,
            })));
        let root = directory.path().join("must-not-exist");
        let artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: root.clone(),
                lane: "correctness".into(),
                suites: vec!["analytic".into()],
            },
        );
        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(0), &artifacts).unwrap(),
            0
        );
        assert_eq!(*events.lock().unwrap(), ["shutdown"]);
        assert!(!root.exists());
    }

    #[test]
    fn failed_terminal_candidate_retains_original_diagnostics_before_cleanup() {
        let directory = tempfile::TempDir::new().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(RetentionTrackingServer {
                events: Arc::clone(&events),
                fail_snapshot: true,
            })));
        let artifacts = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: directory.path().join("failures"),
                lane: "correctness".into(),
                suites: vec!["analytic".into()],
            },
        );
        // The staged candidate is consumed only if shutdown fails. Preserve
        // the existing successful-run verdict, while keeping its uncaptured
        // originals instead of releasing them during normal process cleanup.
        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(0), &artifacts).unwrap(),
            0
        );
        assert_eq!(*events.lock().unwrap(), ["retain", "shutdown"]);
    }

    #[test]
    fn failed_suite_init_runs_owned_cleanup_once_and_preserves_both_errors() {
        let temp = tempfile::TempDir::new().unwrap();
        let conn = ConnectionConfig {
            time_zone: "Asia/Shanghai".into(),

            host: "localhost".into(),
            port: "1".into(),
            user: "root".into(),

            catalog: None,
            db: None,
        };
        let artifacts = Arc::new(crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: temp.path().join("failures"),
                lane: "correctness".into(),
                suites: vec!["test".into()],
            },
        ));
        let ctx = super::SuiteRunContext {
            engine: crate::execution_plan::Engine::NovaRocks,
            ad_hoc: false,
            run_id: crate::fixture_context::TEST_RUN_ID.into(),
            ready_schema: None,
            shell_environment: Default::default(),
            fixture_writers_settled: Arc::new(AtomicBool::new(true)),
            namespace_catalogs: crate::namespace_guard::CatalogFacts::default(),
            fixture_manifest: super::SuiteManifest::default(),
            controls: None,
            suite_name: "test".into(),
            mode: Mode::Verify,
            convert_legacy: false,
            legacy_variant_offset_seconds: None,

            target_conn_base: conn.clone(),

            target_admin_conn: conn.clone(),

            result_dir: None,
            actual_artifact_dir: None,
            verify_enabled: true,
            query_timeout: 1,
            auto_case_db: false,
            order_sensitive_default: false,
            float_epsilon: None,
            preview_lines: 0,
            verified_step_output: None,
            update_expected: false,
            session_defaults: crate::suite_manifest::SuiteSessionDefaults::default(),
            case_input: None,
            reference: Default::default(),
            target_session_sql: vec![],
            rewrite_explain_contains_as_not_contains: vec![],
            fail_fast: false,
            cluster_owner: Arc::new(Mutex::new(Box::new(ArtifactCapableServer))),
            failure_artifacts: artifacts,
            publication_catalog_control: None,
            private_mv_rest: None,
            publication_service_control: None,
            results: None,
        };
        let hook = |name: &str| SuiteHook {
            path: temp.path().join(name),
            sql: name.into(),
            catalog: None,
            db: None,
        };
        let prepared = super::PreparedSuite {
            ctx,
            plans: Default::default(),
            reference: None,
            case_defaults: Default::default(),
            case_references: Default::default(),
            cases: vec![SqlCase {
                expected_variables: Default::default(),
                namespace_rewrites: Default::default(),
                auto_db: String::new(),
                source_file: temp.path().join("case.sql"),
                case_id: "case".into(),
                steps: vec![],
                case_dbs: vec![],
                sequential: false,
            }],
            load_failures: vec![],
            init_hook: Some(hook("init")),
            cleanup_hook: Some(hook("cleanup")),
        };
        let mut calls = Vec::new();
        let outcome = super::run_suite_with_hooks(
            &prepared,
            &std::sync::atomic::AtomicBool::new(false),
            &Mutex::new(()),
            |_, _, hook, _| {
                calls.push(hook.sql.clone());
                anyhow::bail!("injected {} failure", hook.sql)
            },
        );
        assert_eq!(calls, ["init", "cleanup"]);
        assert_eq!(outcome.outcomes[0].status, CaseStatus::Fail);
        assert!(outcome.cleanup_errors[0].contains("injected cleanup failure"));
        let snapshots = fs::read_dir(temp.path().join("failures"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect::<Vec<_>>();
        assert_eq!(snapshots.len(), 1);
        let provenance = fs::read_to_string(snapshots[0].join("provenance.json")).unwrap();
        assert!(provenance.contains("injected init failure"));
    }

    #[test]
    fn cli_accepts_repeated_features_and_exact_members_in_union() {
        let cli = Cli::try_parse_from([
            "runner",
            "--feature",
            "cte",
            "--feature",
            "limit",
            "--member",
            "sql-case:join/foo",
            "--member",
            "sql-case:limit/bar",
        ])
        .unwrap();
        assert_eq!(cli.feature, ["cte", "limit"]);
        assert_eq!(cli.member, ["sql-case:join/foo", "sql-case:limit/bar"]);
        for (selector, value) in [
            ("--suite", "all"),
            ("--only", "case"),
            ("--skip", "case"),
            ("--sql-dir", "other"),
            ("--sql-glob", "other.sql"),
            ("--limit", "1"),
        ] {
            let error =
                Cli::try_parse_from(["runner", "--feature", "limit", selector, value]).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
            let error =
                Cli::try_parse_from(["runner", "--member", "sql-case:limit/bar", selector, value])
                    .unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        }
    }

    #[test]
    fn cli_selection_groups_only_restrict_suite_selection() {
        let selection = Cli::try_parse_from([
            "runner",
            "--suite",
            "all",
            "--selection-group",
            "cross-process-core",
            "--list-suites",
        ])
        .unwrap();
        assert_eq!(
            selection.selection_group,
            Some(crate::suite_manifest::SelectionGroup::CrossProcessCore)
        );
        for args in [
            &["--selection-group", "smoke", "--list-suites"][..],
            &["--selection-group", "targeted", "--feature", "cte"],
            &[
                "--selection-group",
                "targeted",
                "--member",
                "sql-case:cte/case",
            ],
            &["--selection-group", "unknown", "--suite", "all"],
        ] {
            assert!(
                Cli::try_parse_from(["runner"].into_iter().chain(args.iter().copied())).is_err()
            );
        }
    }

    #[test]
    fn functional_selection_uses_qualified_ids_and_retains_paused_reasons() {
        let root = tempfile::tempdir().unwrap();
        for (name, manifest, files) in [
            (
                "active",
                "[conditions]\nexplicit_only = true\n\
                 [conditions.heavy]\nreason = 'cost'\ndetail = 'Explicit fixture'\n\
                 [functional]\nprimary = 'cte'\n\
                 [case_functions.same]\nprimary = 'limit'\nsecondary = ['cte']",
                &["same.sql", "default.sql"][..],
            ),
            (
                "paused",
                "disabled_reason = 'Temporarily paused'\n\
                 [functional]\nprimary = 'table-function'",
                &["same.sql"][..],
            ),
        ] {
            let suite = root.path().join("tests/sql/correctness").join(name);
            std::fs::create_dir_all(suite.join("sql")).unwrap();
            std::fs::write(suite.join("suite.toml"), manifest).unwrap();
            for file in files {
                std::fs::write(suite.join("sql").join(file), "SELECT 1;").unwrap();
            }
        }
        let suites = super::build_suite_configs(root.path()).unwrap();
        let members = super::functional_members(&suites).unwrap();
        let features =
            ["limit", "cte", "limit", "table-function", "exchange.gather"].map(ToOwned::to_owned);
        let selection = super::select_features(
            &features,
            &["sql-case:active/same".into()],
            &members,
            &suites,
        )
        .unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let declared = crate::results_record::declarations(
            root.path(),
            &suites,
            &members,
            Some(&selection),
            None,
            None,
            &meta,
            &marker,
        )
        .unwrap();
        let cases = &declared["suites"][0]["cases"];
        assert_eq!(cases[0]["case"], "default");
        assert_eq!(cases[0]["features"]["primary"], "cte");
        assert_eq!(cases[1]["case"], "same");
        assert_eq!(cases[1]["features"]["primary"], "limit");
        let report = &declared["selection"];
        assert_eq!(report["members"].as_array().unwrap().len(), 3);
        assert_eq!(report["members"][1]["id"], "sql-case:active/same");
        assert_eq!(report["members"][1]["explicit"], true);
        assert_eq!(
            report["members"][1]["reasons"],
            serde_json::json!([
                {"feature": "limit", "role": "primary"},
                {"feature": "cte", "role": "secondary"}
            ])
        );
        assert_eq!(report["paused"][0]["id"], "sql-case:paused/same");
        assert_eq!(report["paused"][0]["reason"], "Temporarily paused");
        assert_eq!(
            report["empty"],
            serde_json::json!([
                {"feature": "exchange.gather", "reason": "no members on this side"},
                {"feature": "table-function", "reason": "all members paused"}
            ])
        );
        assert!(
            super::select_features(&["unknown-s1-fixture".into()], &[], &members, &suites).is_err()
        );

        let cli = Cli::try_parse_from(["runner", "--feature", "limit"]).unwrap();
        let active_only =
            super::select_features(&cli.feature, &cli.member, &members, &suites).unwrap();
        let sources = crate::fixture_context::selected_sources(
            &cli,
            root.path(),
            &["active".into()],
            &suites,
        )
        .unwrap();
        let execution = crate::fixture_context::filter_selected_sources(
            &cli,
            &sources,
            &suites,
            Some(&active_only.cases),
            &meta,
            &marker,
        )
        .unwrap();
        assert_eq!(
            execution.files["active"],
            [suites["active"].sql_dir.join("same.sql")]
        );
        assert!(execution.load_failures["active"].is_empty());
    }

    #[test]
    fn dataset_launch_profile_is_explicit_and_incompatible_selection_fails() {
        use crate::config::FixtureStorageKind::Minio;
        use novarocks_cluster_harness::LaunchProfile::{FaultScenario, Performance};
        let req = dataset_requirement(crate::suite_manifest::DatasetName::Ssb, "1");
        assert!(super::RunVariant::bind(&req, Minio, Some(FaultScenario)).is_err());
        assert_eq!(
            super::RunVariant::bind(&req, Minio, None).unwrap().profile,
            Performance
        );
        assert!(super::RunVariant::bind(&req, Minio, Some(Performance)).is_ok());
    }

    #[test]
    fn successful_run_does_not_create_failure_artifacts() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let artifact_root = temp.path().join("must-not-exist");
        let context = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: artifact_root.clone(),
                lane: "correctness".to_string(),
                suites: vec!["analytic".to_string()],
            },
        );
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ArtifactCapableServer)));

        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(0), &context)
                .expect("successful cleanup"),
            0
        );
        assert!(!artifact_root.exists());
    }

    #[test]
    fn failed_run_persists_logs_before_server_cleanup() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let artifact_root = temp.path().join("failures");
        let context = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: artifact_root.clone(),
                lane: "correctness".to_string(),
                suites: vec!["analytic".to_string()],
            },
        );
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ArtifactCapableServer)));

        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(1), &context)
                .expect("failed test run retains its exit code"),
            1
        );
        let artifact_dirs = fs::read_dir(&artifact_root)
            .expect("artifact root")
            .map(|entry| entry.expect("artifact entry").path())
            .collect::<Vec<_>>();
        assert_eq!(artifact_dirs.len(), 1);
        assert_eq!(
            fs::read_to_string(artifact_dirs[0].join("fe.log")).unwrap(),
            "FE log"
        );
        assert_eq!(
            fs::read_to_string(artifact_dirs[0].join("be-000.log")).unwrap(),
            "BE log"
        );
    }

    #[test]
    fn failed_run_preserves_terminal_snapshot_after_a_case_snapshot() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let artifact_root = temp.path().join("failures");
        let context = crate::failure_artifacts::FailureArtifactRecorder::new(
            crate::failure_artifacts::FailureArtifactContext {
                root: artifact_root.clone(),
                lane: "correctness".to_string(),
                suites: vec!["analytic".to_string()],
            },
        );
        let server: Arc<Mutex<Box<dyn crate::cluster::TestClusterOwner>>> =
            Arc::new(Mutex::new(Box::new(ArtifactCapableServer)));

        context
            .persist_case_failure(server.as_ref(), "analytic", "case_one", Some(9))
            .expect("capture first causal snapshot")
            .expect("cross-process case snapshot");
        assert_eq!(
            super::finish_run_with_server_cleanup(server, Ok(1), &context)
                .expect("failed test run retains its exit code"),
            1
        );

        let mut artifact_dirs = fs::read_dir(&artifact_root)
            .expect("artifact root")
            .map(|entry| entry.expect("artifact entry").path())
            .collect::<Vec<_>>();
        artifact_dirs.sort();
        assert_eq!(artifact_dirs.len(), 2);
        assert!(artifact_dirs.iter().any(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("terminal")
        }));
    }

    #[test]
    fn cross_process_selects_the_checked_in_role_template() {
        let repository = crate::resolve_repo_root().expect("repo root");
        let template = resolve_role_template(&repository).expect("role template directory");

        assert_eq!(
            template,
            repository.join("tools/ci/fixtures/system-scenarios-base")
        );
        for role in ["fe", "be"] {
            assert!(template.join(role).join("config.properties").is_file());
            assert!(template.join(role).join("node.properties").is_file());
        }
    }

    #[test]
    fn discover_novarocks_binary_prefers_env_override() {
        let repo_root = crate::resolve_repo_root().expect("repo root");
        let test_root = repo_root.join("tests/sql/.runtime/unit/discover-bin");
        fs::create_dir_all(&test_root).expect("create test runtime dir");
        let fake_bin = test_root.join("novarocks-env");
        fs::write(&fake_bin, "#!/bin/sh\nexit 0\n").expect("write fake bin");

        let resolved = discover_novarocks_binary_with_override(&repo_root, Some(fake_bin.clone()))
            .expect("discover binary");
        assert_eq!(resolved, fake_bin);
        let _ = fs::remove_file(&fake_bin);
        let _ = fs::remove_dir_all(&test_root);
    }

    #[test]
    fn discover_novarocks_binary_requires_explicit_input_even_with_an_existing_target() {
        let repository = tempfile::tempdir().unwrap();
        let target = repository.path().join("target/debug");
        fs::create_dir_all(&target).unwrap();
        fs::write(target.join("novarocks"), b"old build").unwrap();
        assert!(
            discover_novarocks_binary_with_override(repository.path(), None)
                .unwrap_err()
                .to_string()
                .contains("explicit NOVAROCKS_BIN")
        );
        assert!(
            discover_novarocks_binary_with_override(
                repository.path(),
                Some(target.join("missing"))
            )
            .is_err()
        );
    }

    #[test]
    fn cross_process_command_keeps_network_fixture_and_scrubs_ambient_test_authority() {
        let command = build_novarocks_command(
            PathBuf::from("ignored-binary").as_path(),
            PathBuf::from("runtime/roles/fe").as_path(),
        );
        assert!(
            command
                .get_args()
                .zip(command.get_args().skip(1))
                .any(|(flag, value)| flag == "--etc-dir" && value == "runtime/roles/fe",),
        );
        let no_proxy = command
            .get_envs()
            .find(|(key, _)| key.to_str() == Some("NO_PROXY"))
            .and_then(|(_, value)| value)
            .and_then(|value| value.to_str());
        assert_eq!(no_proxy, Some("127.0.0.1,localhost"));

        let imv_stateless_rebuild = command
            .get_envs()
            .find(|(key, _)| key.to_str() == Some("NOVAROCKS_ENABLE_TEST_IMV_STATELESS_REBUILD"))
            .and_then(|(_, value)| value)
            .and_then(|value| value.to_str());
        assert_eq!(imv_stateless_rebuild, None);
        let removed = command
            .get_envs()
            .find(|(key, _)| key.to_str() == Some("NOVAROCKS_ENABLE_TEST_IMV_STATELESS_REBUILD"))
            .expect("legacy authority is explicitly scrubbed");
        assert!(removed.1.is_none());
        assert!(
            !command
                .get_args()
                .any(|argument| argument == "--test-session")
        );
    }

    #[test]
    fn startup_timeout_defaults_to_120_seconds() {
        assert_eq!(
            startup_timeout_from_env(None),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            startup_timeout_from_env(Some("180")),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            startup_timeout_from_env(Some(&u64::MAX.to_string())),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            startup_timeout_from_env(Some("bogus")),
            std::time::Duration::from_secs(120)
        );
    }

    #[test]
    fn cross_process_target_port_prefers_cluster_owner_port() {
        let runner_config = crate::types::RunnerConfig::default();
        let port = crate::resolve_effective_target_port(Some(12345), None, &runner_config)
            .expect("server-provided port should bypass external port resolution");
        assert_eq!(port, "12345");
    }

    #[test]
    fn write_canonical_result_file_persists_empty_document() {
        let path = temp_result_path("empty_write");
        write_result_file(&path, &BTreeMap::new(), false).expect("write empty result file");
        let content = fs::read_to_string(&path).expect("read empty result file");
        assert_eq!(content, "");
        let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").expect("marker regex");
        let loaded = load_expected_results(&path, false, &marker_re, None)
            .expect("must parse empty result file");
        assert!(
            loaded.is_empty(),
            "an empty canonical document has no invented step"
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn canonical_result_round_trip_retains_types_null_text_and_section_identity() {
        let path = temp_result_path("canonical_result");
        let section = crate::golden::Section {
            step: 3,
            blocks: vec![crate::golden::Block::Typed {
                types: vec!["bigint".into(), "varchar".into()],
                names: vec!["id".into(), "text".into()],
                rows: vec![vec!["1".into(), "\"NULL\"".into()]],
            }],
        };
        let mut set = crate::results::project_golden_blocks(&section.blocks).unwrap();
        set.golden = Some(crate::types::GoldenSection {
            source: section.clone(),
            expanded: section,
        });
        let expected = BTreeMap::from([(3, set)]);
        write_result_file(&path, &expected, false).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "-- query 3\n-- types\tbigint\tvarchar\nid\ttext\n1\t\"NULL\"\n"
        );
        let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let loaded = load_expected_results(&path, false, &marker_re, None).unwrap();
        assert_eq!(loaded, expected);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn parse_output_preserves_trailing_empty_columns() {
        let (header, rows) = parse_output(
            "Field\tType\tNull\tKey\tDefault\tExtra\nevent_day\tdate\tYES\ttrue\tNULL\t\n",
        );
        assert_eq!(
            header,
            vec![
                "Field".to_string(),
                "Type".to_string(),
                "Null".to_string(),
                "Key".to_string(),
                "Default".to_string(),
                "Extra".to_string(),
            ]
        );
        assert_eq!(
            rows,
            vec![vec![
                "event_day".to_string(),
                "date".to_string(),
                "YES".to_string(),
                "true".to_string(),
                "NULL".to_string(),
                String::new(),
            ]]
        );
    }

    #[test]
    fn selector_list_rejects_legacy_step_ids() {
        let available_cases = std::collections::HashSet::from(["foo".to_string()]);
        let err = parse_selector_list(Some("foo-2"), &available_cases, "--only")
            .expect_err("legacy step id must fail");
        assert!(err.to_string().contains("sub-query selectors"));
    }

    #[test]
    fn transient_iceberg_commit_error_matches_missing_metadata() {
        let message = "TrinoError { name=GENERIC_USER_ERROR type=USER_ERROR code=1 }: at line 11: Metadata file for version 2 is missing under file:/tmp/table/metadata";
        assert!(is_transient_iceberg_commit_error(message));
    }

    #[test]
    fn fault_query_timeout_reserves_time_for_terminal_evidence() {
        let deadline = Instant::now() + Duration::from_secs(30);

        assert!(bounded_fault_query_timeout(120, Some(deadline)) <= 28);
        assert_eq!(bounded_fault_query_timeout(5, Some(deadline)), 5);
        assert_eq!(bounded_fault_query_timeout(120, None), 120);
    }

    #[test]
    fn transient_iceberg_commit_error_ignores_regular_failures() {
        let message =
            "ERROR 5904 (42000) at line 10: Warehouse default_warehouse is not available.";
        assert!(!is_transient_iceberg_commit_error(message));
    }

    #[test]
    fn format_case_timings_lists_every_case_with_status_and_elapsed() {
        let timings = vec![
            crate::CaseTiming {
                suite_name: "aggregate".to_string(),
                case_id: "agg_fast".to_string(),
                status: crate::CaseStatus::Pass,
                elapsed: std::time::Duration::from_millis(120),
            },
            crate::CaseTiming {
                suite_name: "analytic".to_string(),
                case_id: "window_slow".to_string(),
                status: crate::CaseStatus::Fail,
                elapsed: std::time::Duration::from_millis(1234),
            },
        ];

        let rendered = crate::format_case_timings(&timings);

        assert!(rendered.contains("case timings (all):"));
        assert!(rendered.contains("  [aggregate] agg_fast PASS 0.12s"));
        assert!(rendered.contains("  [analytic] window_slow FAIL 1.23s"));
    }

    #[test]
    fn legacy_name_sequential_tag_marks_case_sequential() {
        let meta_re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").expect("meta regex");
        let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").expect("marker regex");
        let path = temp_sql_path("legacy_sequential");
        fs::write(
            &path,
            "-- query 1\nSELECT 1;\n\n-- name: legacy_agg @sequential\n-- query 2\nSELECT 2;\n",
        )
        .expect("write sql file");

        let case = load_sql_case_from_file(
            &path,
            &meta_re,
            &marker_re,
            &crate::fixture_context::test_variables(&[path.file_stem().unwrap().to_str().unwrap()]),
        )
        .expect("load sql case")
        .expect("case should be loaded");

        assert!(case.sequential);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn suite_hook_extracts_catalog_override_and_sql() {
        let meta_re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").expect("meta regex");
        let raw = "-- @catalog=iceberg_cat_${uuid0}\n-- @db=tpch\nCREATE EXTERNAL CATALOG `iceberg_cat_${uuid0}`;";
        let variables =
            std::collections::HashMap::from([("uuid0".to_string(), "abc123".to_string())]);
        let substituted =
            substitute_placeholders(raw, &variables, "test suite hook").expect("substitute");
        let lines: Vec<String> = substituted.lines().map(ToString::to_string).collect();
        let (catalog, db, sql) = extract_suite_hook(&lines, &meta_re).expect("extract hook");

        assert_eq!(catalog.as_deref(), Some("iceberg_cat_abc123"));
        assert_eq!(db.as_deref(), Some("tpch"));
        assert_eq!(sql, "CREATE EXTERNAL CATALOG `iceberg_cat_abc123`;");
    }

    #[test]
    fn explain_contains_target_body_strips_explain_prefix() {
        assert_eq!(crate::explain_contains_target_body("SELECT 1"), "SELECT 1");
        assert_eq!(
            crate::explain_contains_target_body(
                "EXPLAIN WITH SESSION novarocks_explain_detail='NORMAL' SELECT 1"
            ),
            "WITH SESSION novarocks_explain_detail='VERBOSE' SELECT 1"
        );
        assert_eq!(
            crate::explain_contains_target_body("explain analyze select 2"),
            "select 2"
        );
        assert_eq!(
            crate::explain_contains_target_body("EXPLAIN (TYPE DISTRIBUTED) SELECT 3"),
            "SELECT 3"
        );
        assert_eq!(
            crate::explain_contains_target_body("EXPLAIN SELECT 4"),
            "SELECT 4"
        );
        assert_eq!(
            crate::explain_contains_target_body("EXPLAIN REFRESH MATERIALIZED VIEW mv1"),
            "REFRESH MATERIALIZED VIEW mv1"
        );
    }

    #[test]
    fn is_select_or_with_accepts_select_with_and_refresh() {
        assert!(crate::is_select_or_with("SELECT 1"));
        assert!(crate::is_select_or_with(
            "WITH cte AS (SELECT 1) SELECT * FROM cte"
        ));
        assert!(crate::is_select_or_with("REFRESH MATERIALIZED VIEW mv1"));
        assert!(!crate::is_select_or_with("CREATE TABLE foo (a INT)"));
        assert!(!crate::is_select_or_with("INSERT INTO foo VALUES (1)"));
    }

    #[test]
    fn explain_matching_lines_reports_lines_containing_forbidden_substring() {
        let explain = "0:PhysicalScan\n1:PhysicalHashJoin\n2:PhysicalProject";
        assert_eq!(
            crate::explain_matching_lines(explain, "HashJoin"),
            vec!["1:PhysicalHashJoin".to_string()]
        );
    }

    // ---------------------------------------------------------------------------
    // CLI cluster-size parsing and validation tests
    // ---------------------------------------------------------------------------

    #[test]
    fn cli_cluster_size_defaults_to_one() {
        let cli = Cli::try_parse_from(["novarocks-sql-test", "--suite", "ssb"]).expect("parse cli");
        assert_eq!(cli.cluster_size, None);
    }

    #[test]
    fn cli_cluster_size_2_cross_process() {
        let cli = Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--cluster-mode",
            "cross-process",
            "--cluster-size",
            "2",
        ])
        .expect("parse cli");
        assert_eq!(cli.cluster_size, Some(2));
        assert_eq!(cli.cluster_mode, crate::cluster::ClusterMode::CrossProcess);
    }

    #[test]
    fn cli_cluster_size_zero_rejected() {
        let cli = Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--cluster-mode",
            "cross-process",
            "--cluster-size",
            "0",
        ])
        .expect("parse cli");
        // Parsing succeeds; validation rejects it.
        let err = validate_cluster_args(
            cli.cluster_mode,
            cli.cluster_size.expect("explicit cluster size"),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("--cluster-size must be >= 1"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn cli_all_in_one_with_cluster_size_2_rejected() {
        let cli = Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            "--cluster-size",
            "2",
        ])
        .expect("parse cli");
        assert_eq!(cli.cluster_mode, crate::cluster::ClusterMode::AllInOne);
        let err = validate_cluster_args(
            cli.cluster_mode,
            cli.cluster_size.expect("explicit cluster size"),
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("all-in-one mode requires --cluster-size 1"),
            "unexpected: {err}"
        );
    }

    fn exec(header: &[&str], rows: &[&[&str]]) -> crate::types::QueryExecution {
        use novarocks_test_trino_client::{Column, StatementResult, TrinoValue};
        crate::types::QueryExecution {
            shell_result: None,
            result_statements: Vec::new(),
            typed_results: vec![StatementResult {
                columns: header
                    .iter()
                    .map(|name| Column {
                        name: name.to_string(),
                        type_name: "varchar".into(),
                        type_signature: crate::golden::parse_type("varchar").unwrap(),
                    })
                    .collect(),
                rows: rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .map(|s| TrinoValue::Text(s.to_string()))
                            .collect()
                    })
                    .collect(),
                query_id: "query".into(),
                pages: 1,
                update_type: None,
                update_count: None,
                terminal_stats: None,
            }],
            header: header.iter().map(|s| s.to_string()).collect(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|s| s.to_string()).collect())
                .collect(),
            text_output: String::new(),
            elapsed: std::time::Duration::ZERO,
        }
    }

    #[test]
    fn imv_equivalence_failure_none_when_multiset_equal() {
        let inc = exec(&["k", "c"], &[&["a", "2"], &["b", "1"]]);
        let full = exec(&["k", "c"], &[&["b", "1"], &["a", "2"]]);
        assert!(super::imv_equivalence_failure("m", &inc, &full, None).is_none());
    }

    #[test]
    fn imv_equivalence_failure_some_when_rows_differ() {
        let inc = exec(&["k", "c"], &[&["a", "2"]]);
        let full = exec(&["k", "c"], &[&["a", "3"]]);
        let msg = super::imv_equivalence_failure("m", &inc, &full, None).expect("diff");
        assert!(
            msg.contains("incremental result != full recompute"),
            "{msg}"
        );
    }

    #[test]
    fn imv_stateless_available_level_must_cover_required_level() {
        use crate::types::ImvStatelessLevel;

        assert!(super::stateless_level_satisfies(
            ImvStatelessLevel::Package,
            ImvStatelessLevel::Baseline
        ));
        assert!(super::stateless_level_satisfies(
            ImvStatelessLevel::Package,
            ImvStatelessLevel::Package
        ));
        assert!(!super::stateless_level_satisfies(
            ImvStatelessLevel::Baseline,
            ImvStatelessLevel::Package
        ));
    }

    #[test]
    fn publication_catalog_fixture_requires_a_rest_endpoint() {
        let mut config = crate::types::RunnerConfig::default();
        config
            .values
            .insert("iceberg_rest_uri".to_string(), "".to_string());
        let result = super::start_publication_catalog_fixture(&mut config, true);
        let error = match result {
            Ok(_) => panic!("publication fixture must fail closed without a REST endpoint"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("requires iceberg_rest_uri"));
    }

    #[test]
    fn publication_proxy_overlays_all_sql_aliases_without_rebinding_connector_processes() {
        let directory = tempfile::tempdir().unwrap();
        let config_file = directory.path().join("sql-test.toml");
        std::fs::write(
            &config_file,
            r#"
[env]
iceberg_rest_uri = "http://127.0.0.1:38181"
iceberg_rest_warehouse = "s3://warehouse/private/rest"
iceberg_rest_mv_uri = "http://127.0.0.1:38182"
iceberg_rest_mv_warehouse = "s3://warehouse/private/rest-mv"
oss_endpoint = "http://127.0.0.1:38000"
oss_ak = "private-key"
oss_sk = "private-secret"
"#,
        )
        .unwrap();
        let mut config = crate::config::load_runner_config(Some(&config_file)).unwrap();
        let physical = crate::config::FixtureEndpoints::from_runner_config(&config).unwrap();
        let child_environment = physical.project(&mut config);
        let process_environment_before: std::collections::BTreeMap<_, _> = child_environment
            .keys()
            .map(|key| (key, std::env::var_os(key)))
            .collect();
        let proxy = super::start_publication_catalog_fixture(&mut config, true)
            .unwrap()
            .unwrap();
        for alias in [
            "iceberg_rest_uri",
            "env.iceberg_rest_uri",
            "env.oss.iceberg_rest_uri",
        ] {
            assert_eq!(config.values[alias], proxy.uri());
        }
        for alias in ["oss_endpoint", "env.oss_endpoint", "env.oss.oss_endpoint"] {
            assert_eq!(config.values[alias], "http://127.0.0.1:38000");
        }
        let process_environment_after: std::collections::BTreeMap<_, _> = child_environment
            .keys()
            .map(|key| (key, std::env::var_os(key)))
            .collect();
        assert_eq!(process_environment_before, process_environment_after);
        assert_eq!(
            child_environment["NOVAROCKS_ICEBERG_REST_URI"],
            "http://127.0.0.1:38181"
        );
        assert_eq!(
            child_environment["NOVAROCKS_ICEBERG_REST_STOCK_URI"],
            "http://127.0.0.1:38181"
        );
    }

    fn fixture_batches_for_tests(
        requirements: &BTreeMap<String, BTreeMap<String, crate::case_conditions::CaseRequirements>>,
    ) -> Vec<super::FixtureLaunchBatch> {
        let variants = requirements
            .iter()
            .map(|(suite, cases)| {
                let cases = cases
                    .iter()
                    .map(|(case, requirements)| {
                        let variant = super::RunVariant::bind(
                            requirements,
                            crate::config::FixtureStorageKind::Minio,
                            None,
                        )
                        .unwrap();
                        (case.clone(), variant)
                    })
                    .collect();
                (suite.clone(), cases)
            })
            .collect();
        super::fixture_launch_batches(&variants, requirements)
    }

    fn dataset_requirement(
        dataset: crate::suite_manifest::DatasetName,
        scale: &str,
    ) -> crate::case_conditions::CaseRequirements {
        use crate::preconfigured_catalogs::CatalogPurpose;
        use crate::suite_manifest::{DatasetName, PreparedDatasetRequirement};
        let mut requirement = crate::case_conditions::CaseRequirements::default();
        requirement.conditions.prepared_dataset = Some(PreparedDatasetRequirement {
            dataset,
            scale: scale.into(),
        });
        requirement.conditions.catalogs = Some(vec![match dataset {
            DatasetName::Ssb => CatalogPurpose::Ssb,
            DatasetName::TpcH => CatalogPurpose::TpcH,
            DatasetName::TpcDs => CatalogPurpose::TpcDs,
        }]);
        requirement
    }

    #[test]
    fn selected_rest_catalogs_and_plain_members_share_compatible_batch() {
        use crate::case_conditions::CaseRequirements;
        use crate::preconfigured_catalogs::CatalogPurpose;
        use crate::suite_manifest::DatasetName;
        let mut rest = CaseRequirements::default();
        rest.conditions.catalogs = Some(vec![CatalogPurpose::Rest]);
        let mut stock = CaseRequirements::default();
        stock.conditions.catalogs = Some(vec![CatalogPurpose::RestStock]);
        let requirements = BTreeMap::from([
            (
                "mixed".into(),
                BTreeMap::from([
                    ("plain".into(), CaseRequirements::default()),
                    ("rest".into(), rest),
                    ("ssb".into(), dataset_requirement(DatasetName::Ssb, "1")),
                    ("tpch".into(), dataset_requirement(DatasetName::TpcH, "1")),
                ]),
            ),
            ("other".into(), BTreeMap::from([("stock".into(), stock)])),
        ]);
        let batches = fixture_batches_for_tests(&requirements);
        assert_eq!(
            batches
                .iter()
                .map(|b| b.variant.fixture.label())
                .collect::<Vec<_>>(),
            ["shared-rest", "dataset/ssb/1", "dataset/tpc-h/1"]
        );
        assert_eq!(
            batches[0].cases["mixed"],
            std::collections::BTreeSet::from(["plain".to_owned(), "rest".to_owned()])
        );
        assert_eq!(
            batches[0].cases["other"],
            std::collections::BTreeSet::from(["stock".to_owned()])
        );
        assert_eq!(
            batches[0].catalogs,
            std::collections::BTreeSet::from([CatalogPurpose::Rest, CatalogPurpose::RestStock])
        );
    }

    #[test]
    fn mv_and_stock_rest_members_use_distinct_fixture_batches() {
        use crate::case_conditions::{CaseRequirements, RestIsolation};
        use crate::preconfigured_catalogs::CatalogPurpose;
        let mut stock = CaseRequirements::default();
        stock.conditions.catalogs = Some(vec![CatalogPurpose::RestStock]);
        let mut mv = stock.clone();
        mv.conditions.rest_isolation = Some(RestIsolation::Mv);
        mv.conditions.catalogs = Some(vec![CatalogPurpose::Rest]);
        let mut proxy = mv.clone();
        proxy.publication_proxy = true;
        let mut hooked = proxy.clone();
        hooked.mv_hook = true;
        let batches = fixture_batches_for_tests(&BTreeMap::from([
            (
                "first".into(),
                BTreeMap::from([
                    ("a".into(), stock),
                    ("b".into(), mv),
                    ("c".into(), proxy.clone()),
                    ("d".into(), hooked),
                ]),
            ),
            ("second".into(), BTreeMap::from([("proxy".into(), proxy)])),
        ]));
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.variant.fixture.label())
                .collect::<Vec<_>>(),
            [
                "shared-rest",
                "mv-rest",
                "mv-rest+publication",
                "mv-rest+publication+mv-hook"
            ]
        );
        assert_eq!(
            batches[2].cases["first"],
            std::collections::BTreeSet::from(["c".to_owned()])
        );
        assert_eq!(
            batches[2].cases["second"],
            std::collections::BTreeSet::from(["proxy".to_owned()])
        );
    }

    #[test]
    fn unloadable_case_files_become_failing_cases_of_their_own() {
        let failures = vec![
            super::CaseLoadFailure {
                case_id: "bad_meta".to_string(),
                source_file: std::path::PathBuf::from("/suite/sql/bad_meta.sql"),
                error: "unknown expect_sql_code: sql.does.not.exist".to_string(),
            },
            super::CaseLoadFailure {
                case_id: "also_bad".to_string(),
                source_file: std::path::PathBuf::from("/suite/sql/also_bad.sql"),
                error: "invalid expect_error_at: 0:0".to_string(),
            },
        ];

        let outcomes = super::load_failure_outcomes("demo", &failures);

        // Every unloadable file is one failing case, so a suite reports the
        // rest of its cases instead of aborting on the first bad one.
        assert_eq!(outcomes.len(), failures.len());
        assert!(
            outcomes
                .iter()
                .all(|outcome| outcome.status == crate::CaseStatus::Fail)
        );
        assert_eq!(
            outcomes
                .iter()
                .map(|outcome| outcome.case_id.as_str())
                .collect::<Vec<_>>(),
            vec!["bad_meta", "also_bad"],
        );
        // The log must name the file and carry the parser's own reason.
        assert!(outcomes[0].log.contains("/suite/sql/bad_meta.sql"));
        assert!(
            outcomes[0]
                .log
                .contains("unknown expect_sql_code: sql.does.not.exist")
        );
    }
    #[test]
    fn publication_conversion_preflight_keeps_ordinary_record_and_shape_rejections() {
        use crate::types::*;
        let mut case = test_case_with_meta(QueryMeta {
            publication_catalog_fault: Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell,
            }),
            publication_catalog_concurrent_shell: Some("printf companion".into()),
            ..Default::default()
        });
        case.sequential = true;
        let validate = |case: &SqlCase, mode, convert, fixture| {
            validate_publication_catalog_directives(
                std::slice::from_ref(case),
                fixture,
                false,
                ClusterMode::CrossProcess,
                mode,
                convert,
            )
        };
        assert!(validate(&case, Mode::Verify, false, true).is_ok());
        assert!(validate(&case, Mode::Record, true, true).is_ok());
        assert!(validate(&case, Mode::Record, false, true).is_err());
        assert!(validate(&case, Mode::Record, true, false).is_err());
        case.steps[0].sql = "REFRESH MATERIALIZED VIEW owned_ns.mv".into();
        let error = validate(&case, Mode::Verify, false, true).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires an exact public view target")
        );
        case.steps[0].meta.publication_catalog_fault_target = Some(
            PublicationCatalogFaultTarget::MaterializedViewStorage(IcebergViewFixtureTarget {
                catalog: None,
                namespace: "owned_ns".into(),
                view: "mv".into(),
            }),
        );
        assert!(validate(&case, Mode::Verify, false, true).is_ok());
        case.steps[0].meta.publication_catalog_concurrent_shell = None;
        assert!(validate(&case, Mode::Record, true, true).is_err());
    }

    #[test]
    fn publication_conversion_after_exit_keeps_exact_target_and_restart_contract() {
        use crate::types::*;
        let mut case = test_case_with_meta(QueryMeta {
            publication_catalog_fault: Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableLoad,
                fault: PublicationCatalogFault::CorruptPackage,
            }),
            publication_catalog_fault_target: Some(PublicationCatalogFaultTarget::Table {
                namespace: "owned_ns".into(),
                table: "a_mv".into(),
            }),
            publication_catalog_fault_timing: Some(
                PublicationCatalogFaultTiming::AfterCoordinatorExit,
            ),
            restart_fe_after_step: true,
            ..Default::default()
        });
        case.sequential = true;
        let validate = |case: &SqlCase, cluster, convert| {
            validate_publication_catalog_directives(
                std::slice::from_ref(case),
                true,
                false,
                cluster,
                Mode::Record,
                convert,
            )
        };
        assert!(validate(&case, ClusterMode::CrossProcess, true).is_ok());
        assert!(validate(&case, ClusterMode::CrossProcess, false).is_err());
        assert!(validate(&case, ClusterMode::AllInOne, true).is_err());
        case.steps[0].meta.restart_fe_after_step = false;
        assert!(validate(&case, ClusterMode::CrossProcess, true).is_err());
        case.steps[0].meta.restart_fe_after_step = true;
        case.steps[0].meta.publication_catalog_fault_target = None;
        assert!(validate(&case, ClusterMode::CrossProcess, true).is_err());
    }

    #[test]
    fn publication_conversion_service_hold_requires_its_actual_service_hook() {
        use crate::types::*;
        for actor in [PublicationServiceActor::Sql, PublicationServiceActor::Shell] {
            let mut case = test_case_with_meta(QueryMeta {
                publication_service_hold: Some(PublicationServiceHoldDirective {
                    table: "owned_ns.t".into(),
                    actor,
                }),
                publication_catalog_concurrent_shell: Some("printf companion".into()),
                retry_count: Some(1),
                ..Default::default()
            });
            case.sequential = true;
            let validate = |case: &SqlCase, service_available, convert| {
                validate_publication_catalog_directives(
                    std::slice::from_ref(case),
                    false,
                    service_available,
                    ClusterMode::CrossProcess,
                    Mode::Record,
                    convert,
                )
            };
            assert!(validate(&case, true, true).is_ok());
            assert!(validate(&case, true, false).is_err());
            assert!(validate(&case, false, true).is_err());
            case.steps[0].meta.retry_count = Some(2);
            assert!(validate(&case, true, true).is_err());
        }
    }
}
