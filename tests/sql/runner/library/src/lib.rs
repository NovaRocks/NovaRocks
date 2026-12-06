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

mod be_log_directive;
pub mod build_information;
mod catalog_symbol;
mod cluster;
mod config;
mod control_plan;
mod dataset_fixture;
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
mod parser;
mod preconfigured_catalogs;
mod publication_catalog;
mod publication_service;
mod query_stats_contract;
mod reference_binding;
mod results;
mod results_record;
mod runner;
mod session;
mod shell;
mod source_map;
mod sql_error_codes;
mod statement_controls;
mod suite_manifest;
mod types;
mod verified_step;

pub use parser::{CaseSourceDefinition, CaseSourceStep, extract_case_source_definition};
pub use types::QueryMeta;

pub use session::split_trino_sql_statements;

#[path = "../../../../../novarocks/types/src/engine_error_codes.rs"]
mod engine_error_codes;

use crate::cluster::{ClusterMode, TestClusterOwner, launch_server, validate_cluster_args};
use crate::config::{
    FixtureEndpoints, build_suite_configs, env_optional, load_runner_config, placeholder_variables,
    project_fixture_value, resolve_config_path, resolve_path, resolve_repo_root,
    resolve_target_port, suite_default_query_timeout,
};
use crate::failure_artifacts::{FailureArtifactContext, FailureArtifactRecorder};
use crate::parser::load_suite_hook;
use crate::results::{
    MismatchArtifacts, case_result_path, compare_result_sets, find_legacy_result_paths,
    normalize_explain_timing_rows, step_allows_missing_expected_result,
    step_has_implicit_skip_result, step_requires_recorded_result, step_retry_count,
    step_retry_interval, verify_text_assertions, write_mismatch_artifacts, write_result_file,
};
use crate::runner::{
    error_message_matches, extract_engine_error_code, extract_sql_error_code,
    extract_sql_error_location, summarize_connection,
};
use crate::session::TrinoCaseSession;
use crate::sql_error_codes::{
    SqlErrorDescriptor, SqlErrorPhase, is_sql_error_identity, lookup_sql_error_descriptor,
};
use crate::suite_manifest::{
    SuiteManifest, functional_members, select_features, select_suite_names,
};
use crate::types::*;
use anyhow::{Context, Result, bail, ensure};
use clap::{ArgAction, Parser, ValueEnum};
use rayon::prelude::*;
use regex::Regex;
use std::collections::{BTreeMap, HashSet};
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
    Verify,
    Record,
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
    /// Suite name(s), comma-separated. Use "all" for the default non-explicit suites.
    #[arg(long, required_unless_present_any = ["list_extensions", "list_suites", "list_declarations", "list_legacy_goldens", "feature", "member"])]
    suite: Option<String>,

    /// Run cases asserting this feature. Repeat to select the union.
    #[arg(long, value_name = "ID", conflicts_with_all = [
        "suite", "only", "skip", "limit", "sql_dir", "sql_glob",
        "list_extensions", "list_suites", "list_legacy_goldens"
    ])]
    feature: Vec<String>,

    /// Run the exact native case ID, in union with any features.
    #[arg(long, value_name = "ID", conflicts_with_all = [
        "suite", "only", "skip", "limit", "sql_dir", "sql_glob",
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
    #[arg(long, requires_all = ["external_fe_etc_dir", "external_be_etc_dir"], conflicts_with_all = ["external_fixture_proof", "dry_run"])]
    prepare_fixture_catalogs: Option<PathBuf>,

    /// Launcher-owned base FE role directory for --prepare-fixture-catalogs.
    #[arg(long, requires = "prepare_fixture_catalogs")]
    external_fe_etc_dir: Option<PathBuf>,
    /// Base BE role directories, one option per backend in index order.
    #[arg(long, requires = "prepare_fixture_catalogs")]
    external_be_etc_dir: Vec<PathBuf>,

    /// Launcher receipt binding this invocation to its live FE coordinator.
    #[arg(long, conflicts_with = "dry_run")]
    external_fixture_proof: Option<PathBuf>,

    #[arg(long)]
    config: Option<String>,

    #[arg(long, value_enum, default_value_t = Mode::Verify)]
    mode: Mode,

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

    /// Complete invocation budget, including fixture startup and cleanup reserve.
    #[arg(long, default_value_t = 3600)]
    fixture_budget_secs: u64,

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
struct SuiteRunContext {
    fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget,
    fixture_storage: Option<novarocks_cluster_harness::fixture_run::RunStorageScope>,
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
    publication_service_control: Option<PublicationServiceFixture>,
    results: Option<Arc<results_record::SuiteRecorder>>,
}

impl SuiteRunContext {
    fn work_deadline(&self) -> Instant {
        self.controls
            .as_ref()
            .map_or(self.fixture_budget.work_deadline(), |c| {
                c.deadline.min(self.fixture_budget.work_deadline())
            })
    }
    fn cleanup_deadline(&self) -> Instant {
        self.fixture_budget.deadline()
    }
    fn namespace_guard(
        &self,
        conn: &ConnectionConfig,
        cleanup: bool,
    ) -> namespace_guard::NamespaceGuard {
        namespace_guard::NamespaceGuard::new(
            self.fixture_budget.identity(),
            self.fixture_storage.as_ref(),
            self.namespace_catalogs.clone(),
            conn,
            if cleanup {
                self.cleanup_deadline()
            } else {
                self.work_deadline()
            },
        )
    }
    fn execute_shell(&self, sql: &str, deadline: Option<Instant>, cleanup: bool) -> SqlStepOutcome {
        let limit = if cleanup {
            self.cleanup_deadline()
        } else {
            self.work_deadline()
        };
        match (
            self.fixture_budget.to_json(),
            self.fixture_storage
                .as_ref()
                .map(|scope| scope.to_json())
                .transpose(),
        ) {
            (Ok(context), Ok(storage)) if self.case_input.is_some() => {
                let (raw, host_control_confirmed) = shell::execute_hms_shell_step_observed(
                    sql,
                    deadline.map_or(limit, |d| d.min(limit)),
                    Some(&context),
                    storage.as_deref(),
                    cleanup,
                    &self.fixture_writers_settled,
                );
                if host_control_confirmed {
                    SqlStepOutcome::from_shell(raw)
                } else {
                    SqlStepOutcome::infrastructure(raw)
                }
            }
            (Ok(context), Ok(storage)) => {
                SqlStepOutcome::from_shell(shell::execute_shell_step_observed_with_reference(
                    sql,
                    Some(deadline.map_or(limit, |d| d.min(limit))),
                    Some(&context),
                    storage.as_deref(),
                    cleanup,
                    Some(&self.fixture_writers_settled),
                    self.reference
                        .trino_image
                        .as_ref()
                        .map(|image| image.image_id.as_str()),
                ))
            }
            (Err(error), _) | (_, Err(error)) => SqlStepOutcome::infrastructure((
                false,
                None,
                format!("SQL run context serialization failed: {error:#}"),
            )),
        }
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
    cases: Vec<SqlCase>,
    load_failures: Vec<CaseLoadFailure>,
    suite_init_hook: Option<SuiteHook>,
    suite_cleanup_hook: Option<SuiteHook>,
}

/// Everything needed to run a suite: context + prepared cases + hooks.
struct PreparedSuite {
    ctx: SuiteRunContext,
    cases: Vec<SqlCase>,
    load_failures: Vec<CaseLoadFailure>,
    init_hook: Option<SuiteHook>,
    cleanup_hook: Option<SuiteHook>,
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
    let (same, reason) = compare_result_sets(
        &inc.header,
        &inc.rows,
        &full.header,
        &full.rows,
        false,
        epsilon,
    );
    if same {
        None
    } else {
        Some(format!(
            "@imv_equivalence_check: incremental result != full recompute for `{mv}`\n{reason}"
        ))
    }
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

/// Consume this SQL invocation's returned outcome as a single `Result`, so
/// `@imv_stateless_rebuild` call sites can use `?`.
fn execute_required_query(
    session: &mut crate::session::TrinoCaseSession,
    query_timeout: u64,
    sql: &str,
) -> Result<crate::types::QueryExecution, String> {
    let outcome = session.execute_query(query_timeout, sql, None);
    let (ok, execution, msg) = outcome.summary();
    if !ok {
        return Err(format!("query failed: {sql}\n{msg}"));
    }
    execution.ok_or_else(|| format!("query returned no result: {sql}"))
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
    let (same, reason) = compare_result_sets(
        &before.header,
        &before.rows,
        &after.header,
        &after.rows,
        false,
        epsilon,
    );
    if !same {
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
    InjectedFrontendDisconnect,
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
        &mut None,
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
    guard: &mut Option<LifecycleStatementObservationGuard>,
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
                    if let Some(mut previous) = guard.take() {
                        previous.drain()?;
                    }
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
                        *guard = Some(LifecycleStatementObservationGuard {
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
    if meta.kill_fe_after_mv_known_committed_before_projector_cas
        || meta.kill_fe_after_be_log_contains.is_some()
    {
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
        && (meta.kill_fe_after_mv_known_committed_before_projector_cas
            || meta.kill_fe_after_be_log_contains.is_some())
    {
        // Only this invocation's completed fault owner and typed transport
        // failure authorize the injected disconnect. Neither a configured
        // directive nor a diagnostic string can grant this provenance.
        result.3 = Some(ExecutionFailureOrigin::InjectedFrontendDisconnect);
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
    structured_lifecycle_observation: &'a mut Option<LifecycleStatementObservationGuard>,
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
            ExecutionFailureOrigin::InjectedFrontendDisconnect => "injected_frontend_disconnect",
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
        structured_lifecycle_observation,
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
            run_context: ctx
                .fixture_budget
                .to_json()
                .expect("admitted context serialization"),
            meta: &step.meta,
            cluster_owner: &ctx.cluster_owner,
            session_config: case_target_conn.clone(),
            session_defaults: ctx.session_defaults.clone(),
            convert_legacy: ctx.convert_legacy,
            original_deadline: Some(step_deadline),
            complete_deadline: ctx.cleanup_deadline(),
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
                run_context: ctx
                    .fixture_budget
                    .to_json()
                    .expect("admitted context serialization"),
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
            .is_some_and(|directive| directive.fault.requires_inflight_frontend_kill())
    {
        let Some(fault_guard) = publication_catalog_fault_guard.as_mut() else {
            unreachable!("in-flight publication kill requires an armed fixture guard");
        };
        let mut original_query = None;
        let outcome = execute_target_query_with_inflight_publication_frontend_kill(
            InflightPublicationFrontendKill {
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
            structured_lifecycle_observation,
        )
    }
}

struct InflightPublicationFrontendKill<'a> {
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
    run_context: String,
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
    run_context: String,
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
        run_context,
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
    let storage = std::env::var(novarocks_cluster_harness::fixture_run::RUN_STORAGE_ENV).ok();
    let (companion_ok, _, companion_error) = shell::execute_shell_step_observed(
        &format!("shell: {shell}"),
        Some(deadline),
        Some(&run_context),
        storage.as_deref(),
        false,
        Some(&writer_exit),
    );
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
        run_context,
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
        let storage = std::env::var(novarocks_cluster_harness::fixture_run::RUN_STORAGE_ENV).ok();
        shell::execute_shell_step_with_group_observation(
            &shell,
            deadline,
            complete_deadline,
            Some(&run_context),
            storage.as_deref(),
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
        run_context,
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

    let storage = std::env::var(novarocks_cluster_harness::fixture_run::RUN_STORAGE_ENV).ok();
    let (companion_ok, _, companion_error) = shell::execute_shell_step_observed(
        &format!("shell: {shell}"),
        Some(deadline),
        Some(&run_context),
        storage.as_deref(),
        false,
        Some(&writer_exit),
    );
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

fn execute_target_query_with_inflight_publication_frontend_kill(
    request: InflightPublicationFrontendKill<'_>,
) -> SqlStepOutcome {
    let InflightPublicationFrontendKill {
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
            "FAIL (runner publication hold): requires a runner-owned cross-process frontend"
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
                .context("kill frontend during publication response hold")?;
            server
                .restart_fe_until(deadline)
                .context("restart frontend after in-flight publication kill")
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
                &format!("publication in-flight frontend kill failed: {error:#}"),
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
            "FAIL (runner publication hold): statement unexpectedly survived frontend kill"
                .to_string(),
        ));
    }
    if convert_legacy && !transport_only {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            format!(
                "FAIL (runner publication hold): conversion requires the original transport-only query failure after frontend kill; original query: {query_error}"
            ),
        ));
    }
    if let Err(error) = session_to_reconnect.reconnect() {
        return SqlStepOutcome::infrastructure((
            false,
            None,
            fault_timeout_diagnostics(
                cluster_owner,
                &format!("reconnect runner session after in-flight frontend kill: {error:#}"),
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
            if ctx.convert_legacy && execution_failure_is_infrastructure(reason.failure_origin) {
                evidence.record_independent_failure(
                    Some(step.query_number),
                    "target infrastructure failure during the original domain oracle".into(),
                );
                return (false, true);
            }
        }
    }
    if let Some(directive) = step.meta.mv_rest_document_graph.as_deref() {
        let graph_result = mv_rest_document_graph::assert_graph(&ctx.suite_name, directive);
        if graph_result.is_err() {
            evidence.record(step, "mv_rest_document_graph", false, serde_json::json!({}));
        }
        match graph_result {
            Ok(report) => {
                let _ = writeln!(log, "    @mv_rest_document_graph PASS {}", report.summary);
                let mutations = (|| -> anyhow::Result<String> {
                    let expectation = mv_rest_document_graph::parse_expectation(directive)?;
                    let (namespace, table, publications) = (
                        &report.storage_namespace,
                        &report.storage_table,
                        expectation.publications,
                    );
                    let control = ctx.publication_catalog_control.as_ref()
                        .ok_or_else(|| anyhow::anyhow!(
                            "MV REST mutation oracle requires the runner-owned publication catalog proxy"
                        ))?;
                    let counts = control.mutation_counts(namespace, table);
                    let expected_commits = expectation.table_commits.unwrap_or(
                        publications + expectation.slot_changes + expectation.storage_resets + 1,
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
            if ctx.convert_legacy && execution_failure_is_infrastructure(reason.failure_origin) {
                evidence.record_independent_failure(
                    Some(step.query_number),
                    "target infrastructure failure during the original domain oracle".into(),
                );
                return (false, true);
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

fn run_case(ctx: &SuiteRunContext, case: &SqlCase, abort: &AtomicBool) -> CaseOutcome {
    let mut evidence = results_record::CaseEvidence::default();
    let work_expired = Instant::now() >= ctx.work_deadline();
    let mut outcome = if work_expired {
        CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Skipped,
            elapsed: Duration::ZERO,
            log: format!(
                "[{}] {} work deadline exhausted before case start\n",
                ctx.suite_name, case.case_id
            ),
        }
    } else {
        run_case_observed(ctx, case, abort, &mut evidence)
    };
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

fn run_case_observed(
    ctx: &SuiteRunContext,
    case: &SqlCase,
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
            match results::load_expected_results_with_variables(path, &case.expected_variables) {
                Ok(mut results) => {
                    for (query, result) in &mut results {
                        if let Some(step) =
                            case.steps.iter().find(|step| step.query_number == *query)
                            && let Err(error) = fixture_context::render_expected_result(
                                &step.sql,
                                result,
                                &case.expected_variables,
                                &case.namespace_rewrites,
                            )
                        {
                            let _ = writeln!(
                                log,
                                "    ❌ expected catalog metadata binding failed: {error:#}"
                            );
                            return CaseOutcome {
                                case_id: case.case_id.clone(),
                                status: CaseStatus::Fail,
                                elapsed: case_elapsed,
                                log,
                            };
                        }
                    }
                    Some(results)
                }
                Err(error) => {
                    let _ = writeln!(
                        log,
                        "    ❌ failed to load expected result {}: {error:#}",
                        path.display()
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
    // Databases are determined by either:
    //   (a) ${case_db} placeholder detection in SQL (new mechanism), or
    //   (b) suite-level auto_case_db flag (legacy materialized-view mechanism).
    let case_dbs: Vec<String> = if !case.case_dbs.is_empty() {
        case.case_dbs.clone()
    } else if ctx.auto_case_db {
        vec![case.auto_db.clone()]
    } else {
        vec![]
    };
    let primary_case_db: Option<&str> = case_dbs.first().map(|s| s.as_str());
    let case_catalogs = ctx
        .fixture_manifest
        .catalogs_for_case(&case.case_id)
        .map(|purpose| purpose.name().to_owned())
        .collect::<std::collections::BTreeSet<_>>();
    let case_catalog = ctx
        .target_conn_base
        .catalog
        .as_ref()
        .filter(|catalog| case_catalogs.is_empty() || case_catalogs.contains(*catalog))
        .cloned()
        .or_else(|| (case_catalogs.len() == 1).then(|| case_catalogs.first().unwrap().clone()));
    let target_case_db_admin_conn = ConnectionConfig {
        catalog: case_catalog.clone(),
        db: None,
        ..ctx.target_conn_base.clone()
    };
    let owned_case_schemas = fixture_context::case_owned_schemas(
        case,
        &case_catalogs,
        case_catalog.as_deref(),
        &case_dbs,
    );
    let add_files_targets = ctx
        .fixture_manifest
        .fixture_case_add_files_targets
        .get(&case.case_id)
        .into_iter()
        .flatten()
        .filter_map(|target| {
            let schema = primary_case_db?;
            let table = config::substitute_placeholders(
                &target.table,
                &case.expected_variables,
                "fixture ADD FILES comparison table",
            )
            .ok()?;
            Some((target.catalog.name().to_owned(), schema.to_owned(), table))
        })
        .collect::<std::collections::BTreeSet<_>>();
    let local_views = ctx
        .fixture_manifest
        .fixture_case_local_views
        .get(&case.case_id)
        .into_iter()
        .flatten()
        .filter_map(|target| {
            let schema = config::substitute_placeholders(
                &target.schema,
                &case.expected_variables,
                "fixture local view schema",
            )
            .ok()?;
            let view = config::substitute_placeholders(
                &target.view,
                &case.expected_variables,
                "fixture local view name",
            )
            .ok()?;
            Some((schema, view, target.operation))
        })
        .collect::<std::collections::BTreeSet<_>>();
    let case_guard = |connection: &ConnectionConfig, cleanup| {
        let guard = ctx.namespace_guard(connection, cleanup);
        if case_catalogs.is_empty() {
            return guard;
        }
        guard
            .with_case_scope(owned_case_schemas.clone())
            .with_add_files_targets(add_files_targets.clone())
            .with_local_views(local_views.clone())
    };
    let cleanup_guard = case_guard(&target_case_db_admin_conn, true);

    // Helper closure: drop all case databases (best-effort).
    let drop_all_case_dbs = |ctx: &SuiteRunContext, dbs: &[String], log: &mut String| {
        for db in dbs {
            for (connection, role) in [(&target_case_db_admin_conn, "target")] {
                if let Err(error) = session::drop_case_database_until(
                    connection,
                    ctx.query_timeout,
                    db,
                    role,
                    Some(ctx.cleanup_deadline()),
                    Some(cleanup_guard.clone()),
                ) {
                    let _ = writeln!(
                        log,
                        "    case cleanup failure {role} database={db}: {error:#}"
                    );
                }
            }
        }
    };

    for db_name in &case_dbs {
        if let Err(exc) = session::reset_case_database_scoped_until(
            &target_case_db_admin_conn,
            ctx.query_timeout,
            db_name,
            "target",
            Some(ctx.work_deadline()),
            Some(case_guard(&target_case_db_admin_conn, false)),
        ) {
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            drop_all_case_dbs(ctx, &case_dbs, &mut log);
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
    let case_target_conn = ConnectionConfig {
        catalog: case_catalog,
        db: primary_case_db
            .map(|db| Some(db.to_string()))
            .unwrap_or_else(|| ctx.target_conn_base.db.clone()),
        ..ctx.target_conn_base.clone()
    };

    let mut target_session = match TrinoCaseSession::new_with_session_defaults(
        &case_target_conn,
        Some(ctx.work_deadline()),
        &ctx.session_defaults,
    ) {
        Ok(s) => s,
        Err(exc) => {
            preserve_case_failure_snapshot(ctx, &case.case_id, None, &mut log);
            drop_all_case_dbs(ctx, &case_dbs, &mut log);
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
    target_session.set_namespace_guard(case_guard(&case_target_conn, false));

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
        drop_all_case_dbs(ctx, &case_dbs, &mut log);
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

    let mut cleanup_transport = false;
    for step in &case.steps {
        if cleanup_only && !step.meta.cleanup {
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
        if step.meta.cleanup && !cleanup_transport {
            cleanup_transport = true;
            for (role, result) in std::iter::once((
                "target",
                target_session.begin_cleanup(ctx.cleanup_deadline()),
            )) {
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
        let order_sensitive = query_order_sensitive(step, ctx.order_sensitive_default);
        let epsilon = query_float_epsilon(step, ctx.float_epsilon);

        let _ = writeln!(
            log,
            "  step {} (order_sensitive={}, epsilon={:?})",
            step.query_number, order_sensitive, epsilon
        );

        if let Some(directive) = &step.meta.iceberg_view_fixture {
            let installed = target_session
                .namespace_guard()
                .context("Iceberg view fixture requires a scoped case session")
                .and_then(|guard| {
                    view_fixtures.install(
                        directive,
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
        let mut structured_lifecycle_observation: Option<LifecycleStatementObservationGuard> = None;
        let query_lifecycle_fault_guard = fault_injection::query_lifecycle_fault_step_guard(
            &step.meta,
            Arc::clone(&ctx.cluster_owner),
            step.query_number,
            fault_cleanup_errors.clone(),
        );
        let cleanup_fault_guard = fault_injection::cleanup_fault_step_guard(
            &step.meta,
            Arc::clone(&ctx.cluster_owner),
            step.query_number,
            fault_cleanup_errors.clone(),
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
                break;
            }
        }
        let orphan_fixture = match step.meta.iceberg_orphan_fixture.as_deref() {
            Some(table) => match iceberg_orphan_fixture::install(
                table,
                &case_guard(&case_target_conn, step.meta.cleanup),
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
                break;
            }
            None => None,
        };
        let mut publication_catalog_fault_guard = None;
        if let Some(directive) = step.meta.publication_catalog_fault
            && step.meta.publication_catalog_fault_timing
                != Some(PublicationCatalogFaultTiming::AfterFrontendExit)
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
        match ctx.mode {
            Mode::Verify => {
                let retry_count = step_retry_count(step);
                let retry_interval = step_retry_interval(step);
                let mut matched_expected_error = false;
                let mut passed_execution: Option<QueryExecution> = None;
                let mut last_execution: Option<QueryExecution> = None;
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
                            structured_lifecycle_observation: &mut structured_lifecycle_observation,
                            log: &mut log,
                        });
                    if let Some(outcome) = &sql_outcome {
                        evidence.diagnostics.push(serde_json::json!({
                            "step":step.query_number,"outer_attempt":attempt,"kind":"sql_execution_outcome",
                            "details":outcome.evidence(),
                        }));
                    }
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
                            last_failure =
                                annotate_failure_with_engine_error_code(&reason, &err_msg);
                        } else {
                            matched_expected_error = true;
                            last_failure = err_msg.clone();
                            break;
                        }
                    } else if !ok || execution.is_none() {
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
                        } else if !ctx.verify_enabled
                            || step.meta.skip_result_check
                            || step_has_implicit_skip_result(step)
                        {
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
                                evidence.record_failure(serde_json::json!({"class":"mismatch","error_code":null,"statement_index":step.query_number,"actual_digest":results::golden_actual_digest(&actual_golden.expanded,order_sensitive).expect("rendered golden digest")}));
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
                            let (same, reason) = golden::execution::compare_blocks(
                                &expected_blocks,
                                &actual_golden.expanded.blocks,
                                order_sensitive,
                                epsilon,
                            );
                            evidence.record(step, "result_set", same, serde_json::json!({"float_epsilon":epsilon,"order_sensitive":order_sensitive,"explain_rewritten":false}));
                            if !same {
                                evidence.record_failure(
                                    serde_json::json!({"class":if pending_legacy {"error"}else{"mismatch"},"reason":if pending_legacy {Some("legacy_pending_conversion")}else{None},"error":reason,"error_code":null,"statement_index":step.query_number,"actual_digest":results::golden_actual_digest(&actual_golden.expanded,order_sensitive).expect("rendered golden has a digest")}),
                                );
                            }
                            if same {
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

                if step.meta.has_error_expectation() {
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
                        ) && let Err(exc) = write_mismatch_artifacts(MismatchArtifacts {
                            root_dir: root,
                            suite_name: &ctx.suite_name,
                            artifact_id: &artifact_id,
                            expected: &expected_golden.expanded,
                            actual: &actual_golden.expanded,
                            reason: &reason,
                        }) {
                            let _ =
                                writeln!(log, "    ⚠️ failed to write mismatch artifacts: {}", exc);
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
                            structured_lifecycle_observation: &mut structured_lifecycle_observation,
                            log: &mut log,
                        });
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
                            matched_expected_error = true;
                            last_failure = err_msg.clone();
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
                            && attempt + 1 < retry_count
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

        for (action, result) in [
            ("query lifecycle", query_lifecycle_fault_guard.finish()),
            ("connector cleanup", cleanup_fault_guard.finish()),
        ] {
            if let Err(error) = result {
                case_failed = true;
                conversion_infrastructure_failed = true;
                evidence.record_case_cleanup_failure(
                    Some(step.query_number),
                    format!("{action} fault cleanup: {error:#}"),
                );
                let _ = writeln!(log, "    ❌ {action} fault cleanup: {error:#}");
                preserve_case_failure_snapshot(
                    ctx,
                    &case.case_id,
                    Some(step.query_number),
                    &mut log,
                );
            }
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
        if case_failed && !cleanup_only && (!ctx.convert_legacy || conversion_infrastructure_failed)
        {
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

    case_failed |= !cleanup_case_view_fixtures(
        &mut view_fixtures,
        ctx.cleanup_deadline(),
        evidence,
        &mut log,
    );

    for db_name in &case_dbs {
        if let Err(exc) = session::drop_case_database_until(
            &target_case_db_admin_conn,
            ctx.query_timeout,
            db_name,
            "target",
            Some(ctx.cleanup_deadline()),
            Some(cleanup_guard.clone()),
        ) {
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

fn run_suite(ps: &PreparedSuite, abort: &AtomicBool, stdout_lock: &Mutex<()>) -> SuiteOutcome {
    run_suite_with_hooks(ps, abort, stdout_lock, |conn, timeout, hook, label| {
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
        session::run_trino_sql_scoped_until(
            conn,
            timeout,
            &hook.sql,
            Some(if cleanup {
                ps.ctx.cleanup_deadline()
            } else {
                ps.ctx.work_deadline()
            }),
            Some(namespace_guard),
        )
        .with_context(|| format!("{label} suite hook failed: {}", hook.path.display()))
        .map(|_| ())
    })
}

fn run_suite_with_hooks(
    ps: &PreparedSuite,
    abort: &AtomicBool,
    stdout_lock: &Mutex<()>,
    mut execute_hook: impl FnMut(&ConnectionConfig, u64, &SuiteHook, &str) -> Result<()>,
) -> SuiteOutcome {
    let mut init_errors = Vec::new();
    if let Some(recorder) = &ps.ctx.results {
        for failure in &ps.load_failures {
            recorder.load_failure(failure);
        }
    }
    let mut result =
        run_suite_with_hooks_observed(ps, abort, stdout_lock, |conn, timeout, hook, role| {
            let result = execute_hook(conn, timeout, hook, role);
            if ps
                .init_hook
                .as_ref()
                .is_some_and(|init| init.path == hook.path)
                && let Err(error) = &result
            {
                init_errors.push(format!("{error:#}"));
                if let Some(recorder) = &ps.ctx.results {
                    recorder.init_failed(&ps.cases);
                }
            }
            result
        });
    if !init_errors.is_empty() {
        // Init failure bypasses run_case entirely; none of these step
        // launches ran. Retire their exact originals before a later suite.
        for case in &ps.cases {
            let mut log = String::new();
            if let Err(error) = retire_unissued_case_role_launches(&ps.ctx, case, None, &mut log) {
                abort.store(true, Ordering::Relaxed);
                result.cleanup_errors.push(format!(
                    "retire unissued role launch after suite init failure: {error:#}"
                ));
                let _ = writeln!(
                    log,
                    "    ❌ retire unissued role launch after suite init failure: {error:#}"
                );
            }
            if let Some(outcome) = result
                .outcomes
                .iter_mut()
                .find(|outcome| outcome.case_id == case.case_id)
            {
                outcome.log.push_str(&log);
            }
        }
    }
    if let Some(recorder) = &ps.ctx.results {
        recorder.finish(ps, &result, abort.load(Ordering::Relaxed), &init_errors);
    }
    result
}

fn run_suite_with_hooks_observed(
    ps: &PreparedSuite,
    abort: &AtomicBool,
    stdout_lock: &Mutex<()>,
    mut execute_hook: impl FnMut(&ConnectionConfig, u64, &SuiteHook, &str) -> Result<()>,
) -> SuiteOutcome {
    let wall_start = Instant::now();
    let ctx = &ps.ctx;
    let total = ps.cases.len() + ps.load_failures.len();
    let pass_count = AtomicUsize::new(0);
    let fail_count = AtomicUsize::new(0);
    if Instant::now() >= ctx.work_deadline() {
        let outcomes = ps
            .cases
            .iter()
            .map(|case| run_case(ctx, case, abort))
            .chain(load_failure_outcomes(&ctx.suite_name, &ps.load_failures))
            .collect();
        return SuiteOutcome {
            suite_name: ctx.suite_name.clone(),
            total,
            outcomes,
            cleanup_errors: Vec::new(),
            wall_time: wall_start.elapsed(),
            work_deadline_before_start: true,
        };
    }

    // --- suite init hook ---
    if let Some(hook) = ps.init_hook.as_ref() {
        {
            let _guard = stdout_lock.lock().unwrap();
            println!(
                "[{}] running suite init on target: {}",
                ctx.suite_name,
                hook.path.display()
            );
        }
        if let Err(exc) = execute_hook(&ctx.target_admin_conn, ctx.query_timeout, hook, "target") {
            ctx.failure_artifacts.record_provenance(
                format!("suite-init/{}", ctx.suite_name),
                serde_json::json!({"role": "target", "error": format!("{exc:#}")}),
            );
            preserve_suite_failure_snapshot(ctx, "init-target", stdout_lock);
            let mut cleanup_errors = Vec::new();
            if let Some(cleanup) = ps.cleanup_hook.as_ref()
                && let Err(error) = execute_hook(
                    &ctx.target_admin_conn,
                    ctx.query_timeout,
                    cleanup,
                    "target cleanup after init failure",
                )
            {
                cleanup_errors.push(format!(
                    "[{}] target cleanup after init failure: {error:#}",
                    ctx.suite_name
                ));
            }
            let _guard = stdout_lock.lock().unwrap();
            println!("[{}] ❌ suite init failed: {exc:#}", ctx.suite_name);
            let outcomes: Vec<CaseOutcome> = ps
                .cases
                .iter()
                .map(|case| CaseOutcome {
                    case_id: case.case_id.clone(),
                    status: CaseStatus::Fail,
                    elapsed: Duration::ZERO,
                    log: format!(
                        "\n[{}] {} (steps={})\n    ❌ suite init failed\n",
                        ctx.suite_name,
                        case.case_id,
                        case.steps.len(),
                    ),
                })
                .chain(load_failure_outcomes(&ctx.suite_name, &ps.load_failures))
                .collect();
            return SuiteOutcome {
                suite_name: ctx.suite_name.clone(),
                total,
                outcomes,
                cleanup_errors,
                wall_time: wall_start.elapsed(),
                work_deadline_before_start: false,
            };
        }
    }

    // --- split cases into parallel and sequential groups ---
    let (sequential_cases, parallel_cases): (Vec<&SqlCase>, Vec<&SqlCase>) =
        ps.cases.iter().partition(|c| c.sequential);

    let report_outcome = |outcome: &CaseOutcome| {
        match outcome.status {
            CaseStatus::Pass => {
                pass_count.fetch_add(1, Ordering::Relaxed);
            }
            CaseStatus::Fail => {
                fail_count.fetch_add(1, Ordering::Relaxed);
            }
            CaseStatus::Skipped => {}
        }
        let p = pass_count.load(Ordering::Relaxed);
        let f = fail_count.load(Ordering::Relaxed);
        {
            let _guard = stdout_lock.lock().unwrap();
            print!("{}", outcome.log);
            if outcome.status != CaseStatus::Skipped {
                println!(
                    "    [{}] progress: pass={}, fail={}, total={}",
                    ctx.suite_name, p, f, total
                );
            }
        }
    };

    let outcomes: Vec<CaseOutcome> = {
        // Unloadable case files count as failures of themselves.
        let mut outcomes: Vec<CaseOutcome> =
            load_failure_outcomes(&ctx.suite_name, &ps.load_failures);
        for outcome in &outcomes {
            report_outcome(outcome);
        }

        // Run parallel cases first.
        if ctx
            .controls
            .as_ref()
            .is_some_and(|controls| controls.has_restarts)
        {
            for case in &parallel_cases {
                let outcome = run_case(ctx, case, abort);
                report_outcome(&outcome);
                outcomes.push(outcome);
            }
        } else {
            outcomes.extend(
                parallel_cases
                    .par_iter()
                    .map(|case| {
                        let outcome = run_case(ctx, case, abort);
                        report_outcome(&outcome);
                        outcome
                    })
                    .collect::<Vec<CaseOutcome>>(),
            );
        }

        // Then run sequential cases one by one.
        for case in &sequential_cases {
            let outcome = run_case(ctx, case, abort);
            report_outcome(&outcome);
            outcomes.push(outcome);
        }
        outcomes
    };

    // --- suite cleanup hook ---
    let mut cleanup_errors = Vec::new();
    if let Some(hook) = ps.cleanup_hook.as_ref() {
        {
            let _guard = stdout_lock.lock().unwrap();
            println!(
                "\n[{}] running suite cleanup on target: {}",
                ctx.suite_name,
                hook.path.display()
            );
        }
        if let Err(exc) = execute_hook(&ctx.target_admin_conn, ctx.query_timeout, hook, "target") {
            preserve_suite_failure_snapshot(ctx, "cleanup-target", stdout_lock);
            cleanup_errors.push(format!("[{}] {exc:#}", ctx.suite_name));
        }
    }

    SuiteOutcome {
        suite_name: ctx.suite_name.clone(),
        total,
        outcomes,
        cleanup_errors,
        wall_time: wall_start.elapsed(),
        work_deadline_before_start: false,
    }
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

fn cases_have_fault_directives(cases: &[SqlCase]) -> bool {
    cases.iter().flat_map(|case| case.steps.iter()).any(|step| {
        fault_injection::has_fault(&step.meta)
            || step.meta.restart_fe_after_step
            || step.meta.kill_fe_after_step
            || step.meta.imv_accelerator_wipe_restart.is_some()
    })
}

fn validate_fault_injection_jobs(cases: &[SqlCase], jobs: usize) -> Result<()> {
    if jobs != 1 && cases_have_fault_directives(cases) {
        bail!(
            "fault injection directives require -j 1 because they mutate the shared cross-process cluster"
        );
    }
    Ok(())
}

/// SQL that drives a row-level DML operation through the frontend's coordination
/// journal.
///
/// Detection is deliberately textual and generous: this gates parallelism, so a
/// false positive costs wall-clock while a false negative costs a flaky suite.
fn statement_starts_dml_operation(sql: &str) -> bool {
    let mut head = sql.trim_start();
    // Skip line comments, which every case in these suites opens with.
    while let Some(rest) = head.strip_prefix("--") {
        head = match rest.find('\n') {
            Some(idx) => rest[idx + 1..].trim_start(),
            None => "",
        };
    }
    let head = head.to_ascii_uppercase();
    ["DELETE ", "UPDATE ", "MERGE ", "INSERT ", "ALTER TABLE "]
        .iter()
        .any(|prefix| head.starts_with(prefix))
}

fn cases_start_dml_operations(cases: &[SqlCase]) -> bool {
    cases
        .iter()
        .flat_map(|case| case.steps.iter())
        .any(|step| statement_starts_dml_operation(&step.sql))
}

/// Reject parallel jobs for DML suites on a shared cross-process cluster.
///
/// One frontend owns one coordination journal. Two DML operations admitted
/// concurrently contend for the same coordination lease, and the loser surfaces
/// as `CoordinationUnresolved: OperationNotCommitted` on whichever case happened
/// to lose. That is indistinguishable from a real failure in the report, and it
/// moves between cases from run to run, so a suite that is actually stable looks
/// intermittently broken. Measured on `iceberg-dml` at 1FE+3BE: 4 to 12 failures
/// per run with the default job count and none of them reproducible, against 6
/// stable failures with `-j 1`.
///
/// This is the same reasoning as the fault-injection guard above: when a suite
/// mutates shared cluster state, serial execution is a correctness requirement
/// for the report, not a performance preference.
fn validate_dml_cluster_jobs(cases: &[SqlCase], jobs: usize, mode: ClusterMode) -> Result<()> {
    if jobs != 1 && mode == ClusterMode::CrossProcess && cases_start_dml_operations(cases) {
        bail!(
            "row-DML suites require -j 1 on a cross-process cluster because concurrent operations \
             contend for one frontend's coordination lease and report the loser as \
             CoordinationUnresolved"
        );
    }
    Ok(())
}

/// Every action a successful step asks the runner to perform on the server
/// itself: an Accelerator wipe, a frontend restart, and the operator
/// declaration that retires a restart barrier.
fn run_post_step_server_actions(
    step: &SqlStep,
    ctx: &SuiteRunContext,
    step_deadline: Instant,
    session: &mut TrinoCaseSession,
    publication_fault: &mut Option<publication_catalog::FixtureFaultGuard>,
    log: &mut String,
) -> Result<()> {
    if step.meta.publication_catalog_fault_timing
        == Some(PublicationCatalogFaultTiming::AfterFrontendExit)
    {
        ensure!(
            step.meta.restart_fe_after_step && step.meta.imv_accelerator_wipe_restart.is_none(),
            "after-frontend-exit timing requires the original explicit frontend restart"
        );
        let mut called = false;
        let namespace_guard = session.namespace_guard().cloned();
        let result = {
            let mut after_exit = || {
                ensure!(
                    !called,
                    "after-frontend-exit hook was invoked more than once"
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
            restart_frontend_after_step(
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
                "    @publication_catalog_fault armed after original frontend exit"
            );
        }
        result?;
        ensure!(
            called,
            "frontend restart did not invoke its required after-exit hook"
        );
    } else {
        restart_frontend_after_step(step, &ctx.cluster_owner, step_deadline, session, None, log)?;
    }
    resume_mv_management_after_step(step, session, log)
}

/// Retire one target's management barrier the way an operator does.
///
/// It reads the status this process issues and declares the incarnation that
/// status names isolated. Nothing is invented: a target with no barrier and no
/// challenge fails the directive, because a case that resumed nothing proves
/// nothing.
fn resume_mv_management_after_step(
    step: &SqlStep,
    session: &mut TrinoCaseSession,
    log: &mut String,
) -> Result<()> {
    let Some(resume) = step.meta.mv_resume_management.as_ref() else {
        return Ok(());
    };
    let status_sql = format!(
        "CALL novarocks_mv_management_status('{}', '{}', '{}')",
        resume.catalog, resume.database, resume.mv
    );
    let _ = writeln!(log, "    @mv_resume_management: {status_sql}");
    let status = execute_required_query(session, 60, &status_sql)
        .map_err(|reason| anyhow::anyhow!("@mv_resume_management status failed: {reason}"))?;
    let property = |name: &str| -> Option<String> {
        status
            .rows
            .iter()
            .find(|row| row.first().map(String::as_str) == Some(name))
            .and_then(|row| row.get(1))
            .filter(|value| !value.is_empty() && value.as_str() != "NULL")
            .cloned()
    };
    let challenge = property("Challenge").ok_or_else(|| {
        anyhow::anyhow!(
            "@mv_resume_management found no challenge for {}.{}.{}; management was not closed",
            resume.catalog,
            resume.database,
            resume.mv
        )
    })?;
    let old_incarnation = property("UnsettledEffect1Incarnation").ok_or_else(|| {
        anyhow::anyhow!(
            "@mv_resume_management found no unresolved effect for {}.{}.{}; there is no barrier \
             to retire",
            resume.catalog,
            resume.database,
            resume.mv
        )
    })?;
    let resume_sql = format!(
        "CALL novarocks_mv_resume_management('{}', '{}', '{}', '{challenge}', \
         '{old_incarnation}', 'sql-test-runner', \
         'the runner replaced the declared frontend process before this statement')",
        resume.catalog, resume.database, resume.mv
    );
    let result = execute_required_query(session, 60, &resume_sql)
        .map_err(|reason| anyhow::anyhow!("@mv_resume_management declaration failed: {reason}"))?;
    let settled = result
        .rows
        .iter()
        .find(|row| row.first().map(String::as_str) == Some("SettledEffects"))
        .and_then(|row| row.get(1))
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_default();
    if settled == 0 {
        bail!("@mv_resume_management settled no effect");
    }
    let _ = writeln!(
        log,
        "    @mv_resume_management PASS (settled {settled}, old incarnation {old_incarnation})"
    );
    Ok(())
}

fn restart_frontend_after_step(
    step: &SqlStep,
    cluster_owner: &Arc<Mutex<Box<dyn TestClusterOwner>>>,
    step_deadline: Instant,
    session: &mut TrinoCaseSession,
    after_exit: Option<&mut dyn FnMut() -> Result<()>>,
    log: &mut String,
) -> Result<()> {
    let Some(wipe) = step.meta.imv_accelerator_wipe_restart.as_ref() else {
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
            "{directive} requires a runner-owned cross-process frontend"
        );
        if step.meta.kill_fe_after_step {
            let receipt = server.kill_fe_until(step_deadline)?;
            let _ = writeln!(log, "    {directive} original frontend exit: {receipt:?}");
            ensure!(
                receipt.signal == Some(9)
                    && receipt.group_exit_observed
                    && receipt.cleanup_complete
                    && !receipt.owner_lost
                    && !receipt.lifetime_expired
                    && receipt.errors.is_empty(),
                "the original frontend must have a clean, observed SIGKILL exit"
            );
            server.restart_fe_until(step_deadline)
        } else {
            match after_exit {
                Some(after_exit) => server.restart_fe_with_after_exit_hook(after_exit),
                None => server.restart_fe(),
            }
        }
        .context("restart frontend after successful SQL step")?;
        drop(server);
        session
            .reconnect()
            .context("reconnect target SQL session after frontend restart")?;
        let _ = writeln!(log, "    {directive} PASS");
        return Ok(());
    };

    let catalog = wipe.catalog.as_deref().unwrap_or("ice");
    let fqn = wipe.mv.as_str();
    let call = format!(
        "CALL {catalog}.system.novarocks_imv_stateless_rebuild(\"table\" => '{fqn}', level => 'wipe')"
    );
    let _ = writeln!(log, "    @imv_accelerator_wipe_restart: {call}");
    let result = execute_required_query(session, 60, &call)
        .map_err(|reason| anyhow::anyhow!("@imv_accelerator_wipe_restart failed: {reason}"))?;
    let level = result
        .rows
        .first()
        .and_then(|row| row.first())
        .map(String::as_str);
    if !level.is_some_and(|value| value.eq_ignore_ascii_case("wipe")) {
        bail!("@imv_accelerator_wipe_restart did not confirm Accelerator wipe");
    }
    let mut server = cluster_owner
        .lock()
        .map_err(|_| anyhow::anyhow!("server handle mutex is poisoned"))?;
    if server.be_count() == 0 {
        bail!("@imv_accelerator_wipe_restart requires a runner-owned cross-process frontend");
    }
    match after_exit {
        Some(after_exit) => server.restart_fe_with_after_exit_hook(after_exit),
        None => server.restart_fe(),
    }
    .context("restart frontend after Accelerator wipe")?;
    drop(server);
    session
        .reconnect()
        .context("reconnect target SQL session after frontend restart")?;
    let _ = writeln!(log, "    @imv_accelerator_wipe_restart PASS");
    Ok(())
}

#[cfg(test)]
fn sql_text_has_query_lifecycle_fault_directive(sql: &str) -> bool {
    const DIRECTIVES: &[&str] = &[
        "kill_fe_after_mv_known_committed_before_projector_cas",
        "restart_be_after_establish_participation_index",
        "cancel_query_after_be_log_contains",
        "kill_fe_after_be_log_contains",
        "kill_be_after_be_log_contains",
        "terminal_snapshot_conflict_be_index",
        "query_lifecycle_fault",
        // Structured runtime-filter assertions read the same debug projection
        // as the lifecycle fault assertions, even when the query itself has no
        // injected fault.
        "expect_runtime_filter_available",
        "expect_runtime_filter_detail",
        "expect_runtime_filter_total_at_least",
        "kill_query_at_lifecycle_phase",
        "kill_be_at_lifecycle_phase",
    ];
    sql.lines().any(|line| {
        let line = line.trim_start();
        DIRECTIVES
            .iter()
            .any(|directive| line.starts_with(&format!("-- @{directive}=")))
            || (line.starts_with("-- @be_log")
                && novarocks_failpoint::observation_marker::markers().iter().any(|marker| {
                    matches!(marker.family, novarocks_failpoint::observation_marker::MarkerFamily::Task | novarocks_failpoint::observation_marker::MarkerFamily::Participation)
                        && line.contains(marker.name)
                }))
    })
}

fn validate_selected_suite_cluster(
    suite_names: &[String],
    mode: ClusterMode,
    cluster_size: usize,
) -> Result<()> {
    if suite_names
        .iter()
        .any(|suite| suite == "distributed-resilience")
        && (mode != ClusterMode::CrossProcess || cluster_size != 3)
    {
        bail!("distributed-resilience requires --cluster-mode cross-process --cluster-size 3");
    }
    if suite_names
        .iter()
        .any(|suite| suite == "mv-publication-v11")
        && (mode != ClusterMode::CrossProcess || cluster_size != 3)
    {
        bail!("mv-publication-v11 requires --cluster-mode cross-process --cluster-size 3");
    }
    Ok(())
}

fn validate_lake_publication_preflight(
    suite_names: &[String],
    mode: ClusterMode,
    cluster_size: usize,
    jobs: usize,
) -> Result<()> {
    let requires_lake_gate = suite_names.iter().any(|suite| {
        suite == "lake-publication" || suite == "lnp-3a-mv-rebuild" || suite == "mv-publication-v11"
    });
    if !requires_lake_gate {
        return Ok(());
    }
    if mode != ClusterMode::CrossProcess || cluster_size != 3 {
        bail!("lake publication suites require --cluster-mode cross-process --cluster-size 3");
    }
    if jobs != 1 {
        bail!(
            "lake publication suites require -j 1 because their fixtures own one destructive token"
        );
    }
    Ok(())
}

fn validate_lnp_3c_runtime_cut_preflight(
    suite_names: &[String],
    mode: ClusterMode,
    cluster_size: usize,
    jobs: usize,
) -> Result<()> {
    if !suite_names
        .iter()
        .any(|suite| suite == "lnp-3c-runtime-cut")
    {
        return Ok(());
    }
    if mode != ClusterMode::CrossProcess || cluster_size != 3 {
        bail!("lnp-3c-runtime-cut requires --cluster-mode cross-process --cluster-size 3");
    }
    if jobs != 1 {
        bail!("lnp-3c-runtime-cut requires -j 1 because it restarts the shared frontend");
    }
    Ok(())
}

fn validate_lnp_3d_mv_accelerator_preflight(
    suite_names: &[String],
    mode: ClusterMode,
    cluster_size: usize,
    jobs: usize,
) -> Result<()> {
    if !suite_names
        .iter()
        .any(|suite| suite == "lnp-3d-mv-accelerator")
    {
        return Ok(());
    }
    if mode != ClusterMode::CrossProcess || cluster_size != 3 {
        bail!("lnp-3d-mv-accelerator requires --cluster-mode cross-process --cluster-size 3");
    }
    if jobs != 1 {
        bail!(
            "lnp-3d-mv-accelerator requires -j 1 because it wipes and restarts the shared frontend"
        );
    }
    Ok(())
}

fn is_physical_occ_hold(suite_name: &str, fault: Option<PublicationCatalogFaultDirective>) -> bool {
    suite_name == "mv-storage-physical-occ"
        && matches!(
            fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell,
            })
        )
}

fn validate_publication_catalog_directives(
    suite_name: &str,
    cases: &[SqlCase],
    fixture_available: bool,
    cluster_mode: ClusterMode,
    mode: Mode,
    convert_legacy: bool,
) -> Result<()> {
    for case in cases {
        for step in &case.steps {
            if step.meta.publication_catalog_fault.is_none()
                && step.meta.publication_catalog_fault_timing.is_none()
                && step.meta.publication_catalog_fault_target.is_none()
                && step.meta.publication_service_hold.is_none()
                && step.meta.publication_catalog_concurrent_shell.is_none()
            {
                continue;
            }
            if step.meta.publication_catalog_fault_timing.is_some()
                && step.meta.publication_catalog_fault.is_none()
            {
                bail!("publication_catalog_fault_timing requires its original fault directive");
            }
            if step.meta.publication_catalog_fault_timing
                == Some(PublicationCatalogFaultTiming::AfterFrontendExit)
                && (!matches!(
                    step.meta.publication_catalog_fault,
                    Some(PublicationCatalogFaultDirective {
                        action: PublicationCatalogAction::TableLoad,
                        fault: PublicationCatalogFault::CorruptPackage,
                    })
                ) || step.meta.publication_catalog_fault_target.is_none()
                    || !step.meta.restart_fe_after_step
                    || step.meta.imv_accelerator_wipe_restart.is_some()
                    || !publication_execution_mode(mode, convert_legacy)
                    || cluster_mode != ClusterMode::CrossProcess)
            {
                bail!(
                    "after-frontend-exit timing requires an exact table-load,corrupt-package fault and explicit cross-process frontend restart in verify or strict conversion mode"
                );
            }
            let scoped_lost_response = matches!(
                step.meta.publication_catalog_fault,
                Some(PublicationCatalogFaultDirective {
                    action: PublicationCatalogAction::TableCommit,
                    fault: PublicationCatalogFault::AfterCommitBeforeResponseHideTableLoad,
                })
            );
            if scoped_lost_response
                && (step.meta.publication_catalog_fault_target.is_none()
                    || step.meta.retry_count.is_some_and(|count| count != 1))
            {
                bail!(
                    "after-commit-before-response-hide-table-load requires an exact table target and one primary query attempt"
                );
            }
            let physical_occ_hold =
                is_physical_occ_hold(suite_name, step.meta.publication_catalog_fault);
            if physical_occ_hold
                && !matches!(
                    &step.meta.publication_catalog_fault_target,
                    Some(PublicationCatalogFaultTarget::MaterializedViewStorage(_))
                )
            {
                bail!("the MV physical OCC hold requires an exact public view target");
            }
            if step.meta.publication_catalog_fault_target.is_some()
                && !scoped_lost_response
                && !physical_occ_hold
                && !matches!(
                    step.meta.publication_catalog_fault,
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
            if !publication_catalog_fixture_suite(suite_name) {
                bail!(
                    "@publication_catalog_fault is acceptance-only and is only valid in {} (found in {suite_name}/{})",
                    PUBLICATION_CATALOG_FIXTURE_SUITES.join(", "),
                    case.case_id
                );
            }
            if step.meta.publication_service_hold.is_some() && suite_name != "mv-publication-v11" {
                bail!("@publication_service_hold is only valid in mv-publication-v11");
            }
            if step.meta.publication_service_hold.is_some()
                && step.meta.retry_count.is_some_and(|count| count != 1)
            {
                bail!("@publication_service_hold permits exactly one primary query attempt");
            }
            if step.meta.publication_service_hold.is_some()
                && step.meta.publication_catalog_fault.is_some()
            {
                bail!("a REST service hold cannot share a step with a proxy fault");
            }
            if !case.sequential {
                bail!(
                    "@publication_catalog_fault requires file-level @sequential=true ({suite_name}/{})",
                    case.case_id
                );
            }
            if !fixture_available {
                bail!(
                    "@publication_catalog_fault requires the runner-owned publication catalog fixture"
                );
            }
            let requires_concurrent_shell = step
                .meta
                .publication_catalog_fault
                .is_some_and(|directive| directive.fault.requires_concurrent_shell())
                || step.meta.publication_service_hold.is_some();
            if requires_concurrent_shell != step.meta.publication_catalog_concurrent_shell.is_some()
            {
                bail!(
                    "@publication_catalog_concurrent_shell must appear exactly with a proxy or REST service publication hold"
                );
            }
            if requires_concurrent_shell && !publication_execution_mode(mode, convert_legacy) {
                bail!(
                    "@publication_catalog_concurrent_shell is acceptance-only and requires --mode verify or --mode record --convert-legacy"
                );
            }
            if step
                .meta
                .publication_catalog_fault
                .is_some_and(|directive| directive.fault.requires_inflight_frontend_kill())
                && cluster_mode != ClusterMode::CrossProcess
            {
                bail!(
                    "@publication_catalog_fault=table-commit,after-commit-hold-for-frontend-kill requires --cluster-mode cross-process"
                );
            }
        }
    }
    Ok(())
}

fn selected_meta_requires_lifecycle(meta: &QueryMeta) -> bool {
    let lifecycle_marker = |pattern: &str| {
        crate::parser::parse_observation_marker(pattern).is_ok_and(|marker| {
            matches!(
                marker.family,
                novarocks_failpoint::observation_marker::MarkerFamily::Task
                    | novarocks_failpoint::observation_marker::MarkerFamily::Participation
            )
        })
    };
    meta.kill_fe_after_mv_known_committed_before_projector_cas
        || meta
            .restart_be_after_establish_participation_index
            .is_some()
        || meta.cancel_query_after_be_log_contains.is_some()
        || meta.kill_fe_after_be_log_contains.is_some()
        || meta.kill_be_after_be_log_contains.is_some()
        || meta.terminal_snapshot_conflict_be_index.is_some()
        || meta.query_lifecycle_fault.is_some()
        || !meta.query_lifecycle_faults.is_empty()
        || meta.query_lifecycle_structured_assertion.is_some()
        || meta.kill_query_at_lifecycle_phase.is_some()
        || meta.kill_be_at_lifecycle_phase.is_some()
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
    let exit_code = match run_cli(Cli::parse()) {
        Err(error)
            if error.is::<novarocks_cluster_harness::fixture_run::FixtureBudgetRejected>() =>
        {
            eprintln!("{error:#}");
            75
        }
        result => result?,
    };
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

fn select_cluster_launch_profile(
    requested: Option<novarocks_cluster_harness::LaunchProfile>,
    query_lifecycle_faults: bool,
    cleanup_faults: bool,
) -> Result<novarocks_cluster_harness::LaunchProfile> {
    use novarocks_cluster_harness::LaunchProfile;
    let has_faults = query_lifecycle_faults || cleanup_faults;
    let profile = requested.unwrap_or(LaunchProfile::FaultScenario);
    if profile == LaunchProfile::Performance && has_faults {
        bail!("performance launch profile refuses query-lifecycle or cleanup fault directives");
    }
    Ok(profile)
}

fn validate_dataset_launch_profile(
    selected: &[String],
    suites: &BTreeMap<String, SuiteConfig>,
    profile: novarocks_cluster_harness::LaunchProfile,
) -> Result<()> {
    if profile != novarocks_cluster_harness::LaunchProfile::Performance {
        for suite in selected {
            anyhow::ensure!(
                suites[suite].manifest.prepared_dataset.is_none(),
                "suite {suite} requires the clean --cluster-launch-profile performance; selected profile is {profile:?}"
            );
        }
    }
    Ok(())
}

fn automatic_launch_profile(suite: &SuiteConfig) -> novarocks_cluster_harness::LaunchProfile {
    use novarocks_cluster_harness::LaunchProfile;
    if suite.manifest.prepared_dataset.is_some() {
        LaunchProfile::Performance
    } else {
        LaunchProfile::FaultScenario
    }
}

fn launch_profile_name(profile: novarocks_cluster_harness::LaunchProfile) -> &'static str {
    use novarocks_cluster_harness::LaunchProfile;
    match profile {
        LaunchProfile::FaultScenario => "fault-scenario",
        LaunchProfile::Performance => "performance",
    }
}

fn check_selected_run_inputs(
    cli: &Cli,
    root: &Path,
    config: &RunnerConfig,
    suites: &BTreeMap<String, SuiteConfig>,
    selected: &[String],
    batches: &[FixtureLaunchBatch],
    catalogs: &std::collections::BTreeSet<preconfigured_catalogs::CatalogPurpose>,
) -> Result<()> {
    ensure!(
        cli.dry_run || cli.cluster_mode == ClusterMode::CrossProcess || selected.is_empty(),
        "preconfigured catalogs require a live external launch proof in all-in-one mode"
    );
    if cli.cluster_mode == ClusterMode::CrossProcess && !cli.dry_run && !selected.is_empty() {
        cluster::discover_novarocks_binary(root)?;
        let template = cluster::resolve_role_template(root)?;
        novarocks_cluster_harness::role_template_digest(&template)
            .with_context(|| format!("digest SQL role template {}", template.display()))?;
    }
    if batches.iter().any(|batch| !batch.private_rest) {
        let endpoints = FixtureEndpoints::from_runner_config(config)?;
        if !catalogs.is_empty() {
            endpoints.role_local_catalog_access()?;
        }
    }
    if catalogs.contains(&preconfigured_catalogs::CatalogPurpose::Hms) {
        preconfigured_catalogs::hms_fixture_uri(config)?;
    }
    let budget = fixture_context::admit(config, root, cli.fixture_budget_secs)?;
    fixture_context::storage_scope(config, &budget)?;
    let mut references = std::collections::BTreeSet::new();
    for name in selected {
        budget.check_work()?;
        let manifest = &suites[name].manifest;
        results_record::environment(manifest)?;
        if let Some(requirement) = &manifest.prepared_dataset {
            dataset_fixture::bind_prepared_dataset_with_budget(requirement, config, root, &budget)?;
        }
        references.extend(manifest.reference_inputs.iter().copied());
    }
    novarocks_cluster_harness::reference_inputs::check_static_inputs(root, &references)?;
    Ok(())
}

pub(crate) fn run_cli(cli: Cli) -> Result<i32> {
    let base_dir = resolve_repo_root()?;
    let corpus_session = config::load_corpus_session(&base_dir)?;
    let suite_configs = build_suite_configs(&base_dir)?;
    if suite_configs.is_empty() {
        println!(
            "❌ ERROR: no suite directories found under {}",
            base_dir.join("tests/sql/correctness").display()
        );
        return Ok(1);
    }
    let members = functional_members(&suite_configs)?;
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

    if cli.list_declarations {
        let mut declarations = results_record::declarations(
            &base_dir,
            &suite_configs,
            &members,
            feature_selection.as_ref(),
        )?;
        if let Some(selection) = &feature_selection {
            declarations["batch_requirements"] = serde_json::to_value(
                selection.cases.iter()
                    .filter(|(suite, _)| suite_configs[*suite].manifest.disabled_reason.is_none())
                    .map(|(suite, cases)| serde_json::json!({
                        "suite": suite,
                        "profile": launch_profile_name(cli.cluster_launch_profile.unwrap_or_else(
                            || automatic_launch_profile(&suite_configs[suite])
                        )),
                        "cases": cases,
                        "fixture": fixture_requirement(suite, &suite_configs[suite], cases),
                    }))
                    .collect::<Vec<_>>(),
            )?;
        }
        println!("{}", serde_json::to_string_pretty(&declarations)?);
        return Ok(0);
    }

    if cli.list_suites {
        let listed = if let Some(requested) = cli.suite.as_deref() {
            select_suite_names(requested, &suite_configs)?
        } else {
            suite_configs
                .iter()
                .filter(|(_, suite)| suite.manifest.disabled_reason.is_none())
                .map(|(name, _)| name.clone())
                .collect()
        };
        for suite_name in listed {
            println!("{suite_name}");
        }
        return Ok(0);
    }

    if cli.list_extensions {
        let meta_re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$")?;
        let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$")?;
        let entries =
            extension_manifest::derive_extension_manifest(&suite_configs, &meta_re, &marker_re)?;
        print!(
            "{}",
            extension_manifest::render_extension_manifest(&entries)
        );
        return Ok(0);
    }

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
    if cli.list_legacy_goldens {
        return golden_commands::inventory(&cli, &suite_configs);
    }
    let suite_names = if let Some(selected) = &feature_selection {
        println!("{}", serde_json::json!({"selection": selected.report}));
        let suites: Vec<_> = selected
            .cases
            .keys()
            .filter(|suite| suite_configs[*suite].manifest.disabled_reason.is_none())
            .cloned()
            .collect();
        if suites.is_empty() {
            return Ok(0);
        }
        suites
    } else {
        let suite = cli
            .suite
            .as_deref()
            .expect("clap requires --suite, --feature or --member");
        match select_suite_names(suite, &suite_configs) {
            Ok(suite_names) => suite_names,
            Err(error) => {
                println!("❌ ERROR: {error}");
                return Ok(1);
            }
        }
    };
    let config_path = resolve_config_path(cli.config.as_deref(), &base_dir);
    let mut runner_config = load_runner_config(config_path.as_deref())?;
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
    let external_binding =
        cli.prepare_fixture_catalogs.is_some() || cli.external_fixture_proof.is_some();
    let validation_mode = if external_binding {
        ClusterMode::CrossProcess
    } else {
        selected_cluster_mode
    };
    if let Err(error) = validate_cluster_args(validation_mode, selected_cluster_size) {
        println!("❌ ERROR: {error}");
        return Ok(1);
    }
    let multi_suite = suite_names.len() > 1;
    if multi_suite && (cli.sql_dir.is_some() || cli.result_dir.is_some() || cli.sql_glob.is_some())
    {
        println!(
            "❌ ERROR: --sql-dir, --result-dir, --sql-glob cannot be used with multiple suites"
        );
        return Ok(1);
    }
    if cli.float_epsilon.is_some_and(|epsilon| epsilon <= 0.0) {
        println!("❌ ERROR: --float-epsilon must be > 0");
        return Ok(1);
    }
    let mut naming_sources =
        fixture_context::selected_sources(&cli, &base_dir, &suite_names, &suite_configs)?;
    if let Some(selection) = &feature_selection {
        for (suite, files) in &mut naming_sources {
            files.retain(|path| {
                path.file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|case| selection.cases[suite].contains(case))
            });
        }
    }
    let meta_re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$")?;
    let marker_re = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$")?;
    let mut selected_sources = fixture_context::filter_selected_sources(
        &cli,
        &naming_sources,
        &suite_configs,
        feature_selection.as_ref().map(|selected| &selected.cases),
        &meta_re,
        &marker_re,
    )?;
    let verified_step_output = if let (Some(selector), Some(path)) =
        (&cli.notify_verified_step, &cli.verified_step_output)
    {
        ensure!(
            cli.mode == Mode::Verify,
            "--notify-verified-step requires verify mode"
        );
        let selected = selected_sources
            .files
            .get(&selector.suite)
            .is_some_and(|files| {
                files
                    .iter()
                    .any(|file| file.file_stem() == Some(std::ffi::OsStr::new(&selector.case)))
            });
        let failed_to_load = selected_sources
            .load_failures
            .get(&selector.suite)
            .is_some_and(|failures| {
                failures
                    .iter()
                    .any(|failure| failure.case_id == selector.case)
            });
        ensure!(
            selected || failed_to_load,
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
    let selected_suites = suite_names
        .iter()
        .filter(|name| !selected_sources.files[*name].is_empty())
        .cloned()
        .collect::<Vec<_>>();
    let validate_selected_topology = (|| -> Result<()> {
        validate_selected_suite_cluster(
            &selected_suites,
            selected_cluster_mode,
            selected_cluster_size,
        )?;
        validate_lake_publication_preflight(
            &selected_suites,
            selected_cluster_mode,
            selected_cluster_size,
            cli.jobs,
        )?;
        validate_lnp_3c_runtime_cut_preflight(
            &selected_suites,
            selected_cluster_mode,
            selected_cluster_size,
            cli.jobs,
        )?;
        validate_lnp_3d_mv_accelerator_preflight(
            &selected_suites,
            selected_cluster_mode,
            selected_cluster_size,
            cli.jobs,
        )
    })();
    if let Err(error) = validate_selected_topology {
        println!("❌ ERROR: {error}");
        if cli.prepare_fixture_catalogs.is_some() && selected_cluster_mode == ClusterMode::AllInOne
        {
            return Ok(75);
        }
        return Ok(1);
    }
    let catalog_purposes_by_suite: BTreeMap<_, std::collections::BTreeSet<_>> = selected_suites
        .iter()
        .map(|name| {
            let manifest = &suite_configs[name].manifest;
            let purposes = selected_sources.files[name]
                .iter()
                .filter_map(|file| file.file_stem().and_then(|stem| stem.to_str()))
                .flat_map(|case| manifest.catalogs_for_case(case))
                .collect();
            (name.clone(), purposes)
        })
        .collect();
    let needs_rest = |suite: &str| {
        catalog_purposes_by_suite
            .get(suite)
            .is_some_and(|purposes| purposes.iter().any(|purpose| purpose.uses_rest()))
    };
    let prepared_dataset = |suite: &str| suite_configs[suite].manifest.prepared_dataset.is_some();
    ensure!(
        !selected_suites.iter().any(|suite| prepared_dataset(suite))
            || FixtureEndpoints::storage_kind(&runner_config)? == config::FixtureStorageKind::Minio,
        "READY benchmark registration requires MinIO and a private REST catalog; the shared OSS REST catalog is unsupported"
    );
    FixtureEndpoints::preflight_cloud(&runner_config, &selected_suites)?;
    FixtureEndpoints::reject_unsupported_sources(&runner_config, &selected_sources.files)?;
    let launch_profiles = suite_names
        .iter()
        .map(|name| {
            let requested = cli.cluster_launch_profile.or_else(|| {
                feature_selection
                    .as_ref()
                    .map(|_| automatic_launch_profile(&suite_configs[name]))
            });
            if feature_selection.is_none() && !cli.check_run_inputs {
                return Ok((name.clone(), requested.unwrap_or_default()));
            }
            let profile = select_cluster_launch_profile(
                requested,
                !cli.dry_run && selected_sources.fault_suites.contains(name),
                false,
            )
            .with_context(|| format!("select launch profile for SQL suite {name}"))?;
            validate_dataset_launch_profile(std::slice::from_ref(name), &suite_configs, profile)?;
            Ok((name.clone(), profile))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let batches = fixture_launch_batches(
        &runner_config,
        &suite_names,
        &selected_suites,
        &launch_profiles,
        needs_rest,
        prepared_dataset,
    )?;
    if cli.check_run_inputs {
        check_selected_run_inputs(
            &cli,
            &base_dir,
            &runner_config,
            &suite_configs,
            &selected_suites,
            &batches,
            &catalog_purposes_by_suite
                .values()
                .flatten()
                .copied()
                .collect(),
        )?;
        return Ok(0);
    }
    let external_proof = cli
        .external_fixture_proof
        .as_deref()
        .map(preconfigured_catalogs::ExternalFixtureProof::load)
        .transpose()?;
    let prepare_external = cli.prepare_fixture_catalogs.as_deref();
    if prepare_external.is_some() || external_proof.is_some() {
        ensure!(
            selected_cluster_mode == ClusterMode::AllInOne,
            "external fixture binding requires --cluster-mode all-in-one"
        );
        for suite in &selected_suites {
            if uses_private_rest(&runner_config, suite, needs_rest(suite))?
                || publication_catalog_fixture_suite(suite)
                || prepared_dataset(suite)
                || suite_configs[suite].manifest.case_input.is_some()
            {
                if prepare_external.is_some() {
                    return Ok(75);
                }
                bail!(
                    "selected suite {suite} requires a runner-owned fixture and cross-process launch"
                );
            }
        }
    }
    ensure!(
        cli.dry_run
            || selected_cluster_mode != ClusterMode::AllInOne
            || selected_suites.is_empty()
            || prepare_external.is_some()
            || external_proof.is_some(),
        "preconfigured catalogs require a live external launch proof in all-in-one mode"
    );
    let external_selection = if prepare_external.is_some() || external_proof.is_some() {
        Some(fixture_context::external_selection_digest(
            &selected_sources,
            &naming_sources,
            &suite_configs,
        )?)
    } else {
        None
    };
    let owns_fixture_run =
        std::env::var_os(novarocks_cluster_harness::fixture_run::RUN_CONTEXT_ENV).is_none();
    let original_fixture_env = runner_config
        .values
        .get("fixture_env_file")
        .map(PathBuf::from);
    let fixture_writers_settled = Arc::new(AtomicBool::new(true));
    let fixture_budget =
        fixture_context::admit(&runner_config, &base_dir, cli.fixture_budget_secs)?;
    let fixture_storage = fixture_context::storage_scope(&runner_config, &fixture_budget)?;
    let mut original_fixture_material = match (&original_fixture_env, &fixture_storage) {
        (Some(env_file), Some(storage)) => {
            let material = failure_artifacts.persist_original_fixture_run(
                &fixture_budget.to_json()?,
                &storage.to_json()?,
                env_file,
                owns_fixture_run,
            )?;
            eprintln!(
                "Original fixture run recovery material: {}",
                material.path().display()
            );
            Some(material)
        }
        _ => None,
    };
    let mut case_input_units = std::collections::BTreeSet::new();
    for (name, suite) in &suite_configs {
        if suite.manifest.case_input.is_some() && suite_names.contains(name) {
            ensure!(
                name == hms_case_input::SUITE
                    && suite
                        .manifest
                        .catalogs_for_case(hms_case_input::CASE)
                        .any(|purpose| purpose == preconfigured_catalogs::CatalogPurpose::Hms),
                "HMS input recipe requires its preconfigured catalog and original suite"
            );
            let files = &naming_sources[name];
            ensure!(
                files.len() == 1
                    && files[0].file_stem().and_then(|v| v.to_str()) == Some(hms_case_input::CASE),
                "HMS recipe requires its exact single source case"
            );
            case_input_units.insert((name.clone(), hms_case_input::CASE.to_string()));
        }
    }
    let fixture_names = fixture_context::RunNames::prepare_with_case_inputs(
        &fixture_budget,
        &naming_sources,
        &case_input_units,
    )?;
    runner_config.fixture_names = Some(Arc::new(fixture_names));
    if prepare_external.is_none() && external_proof.is_none() {
        fixture_context::startup_sweep(&runner_config, &base_dir, &fixture_budget)?;
    }
    // Before the proxy: it forwards to whatever REST Catalog this run uses, and
    // an isolated one has to exist first.
    let results_writer =
        results_record::ResultsWriter::create(&base_dir, cli.results_file.as_deref())?;
    let multiple_launches = batches.len() > 1;
    let fixture_root = batches
        .iter()
        .any(|batch| batch.private_rest)
        .then(|| base_dir.join("tests/sql/.runtime/isolated-rest"));
    let effective_config = results_writer.capture_configuration(&cli, &base_dir, &runner_config)?;
    let mut run_record = results_record::run_record(
        &cli,
        &base_dir,
        Some(&effective_config),
        &suite_names,
        fixture_root.as_deref(),
    )?;
    if let Some(selected) = &feature_selection {
        run_record["selection"]["functional"] = serde_json::to_value(&selected.report)?;
    }
    run_record["fixture_run"] = serde_json::to_value(fixture_budget.context())?;
    run_record["fixture_budget_request"] = serde_json::json!({
        "seconds": cli.fixture_budget_secs,
        "inherited": !owns_fixture_run,
    });
    run_record["selection"]["cases"] = serde_json::to_value(
        selected_sources
            .files
            .iter()
            .map(|(suite, files)| {
                let cases = files
                    .iter()
                    .filter_map(|file| file.file_stem().and_then(|stem| stem.to_str()))
                    .chain(
                        selected_sources.load_failures[suite]
                            .iter()
                            .map(|failure| failure.case_id.as_str()),
                    )
                    .collect::<std::collections::BTreeSet<_>>();
                (suite, cases)
            })
            .collect::<BTreeMap<_, _>>(),
    )?;
    run_record["selection"]["launch_batches"] = serde_json::to_value(
        batches
            .iter()
            .map(|batch| &batch.suites)
            .collect::<Vec<_>>(),
    )?;
    let batch_plan = batches
        .iter()
        .enumerate()
        .map(|(index, batch)| batch.record(index, &run_record["selection"]["cases"]))
        .collect::<Vec<_>>();
    run_record["selection"]["batches"] = serde_json::json!(batch_plan);
    if let Some(first) = batches.first() {
        let profile = if batches.iter().all(|batch| batch.profile == first.profile) {
            launch_profile_name(first.profile)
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
    let mut batch_cleanup_ok = true;
    let mut server_launch_attempted = false;
    let original_config = &runner_config;
    let fixture_primary = (|| -> Result<i32> {
        for (index, batch) in batches.into_iter().enumerate() {
            if cli.fail_fast && suite_exit != 0 {
                break;
            }
            let launch_profile = batch.profile;
            let mut runner_config = original_config.clone();
            let suite_names = batch.suites;
            let selected_suites = suite_names
                .iter()
                .filter(|name| !selected_sources.files[*name].is_empty())
                .cloned()
                .collect::<Vec<_>>();
            let catalog_purposes = selected_suites
                .iter()
                .flat_map(|suite| catalog_purposes_by_suite[suite].iter().copied())
                .collect();
            let fixture_root = fixture_root.as_ref().filter(|_| batch.private_rest);
            results_writer.select_batch(if multiple_launches {
                (index + 1) as u64
            } else {
                0
            });
            if let Err(error) = fixture_budget.check_work() {
                if feature_selection.is_some() {
                    results_writer.write(serde_json::json!({
                        "kind": "batch_unstarted",
                        "planned": batch_plan[index],
                        "reason": "fixture_work_deadline",
                        "error": error.to_string(),
                    }))?;
                }
                return Err(error);
            }
            if feature_selection.is_some() {
                results_writer.write(serde_json::json!({
                    "kind": "batch_start",
                    "planned": batch_plan[index],
                    "remaining_work_millis": fixture_budget.work_deadline().saturating_duration_since(Instant::now()).as_millis(),
                }))?;
            }
            let resources_before = match fixture_root {
                Some(root) => novarocks_cluster_harness::resource_registration::list(root)?,
                None => Default::default(),
            };
            let server_writers_exited = AtomicBool::new(false);
            let mut original_environment = BTreeMap::new();
            let (mut isolated_rest_catalog, publication_control_uri) =
                results_record::fixture_start(
                    &results_writer,
                    fixture_root.map(PathBuf::as_path),
                    &resources_before,
                    || {
                        start_isolated_rest_catalog(
                            batch.private_rest,
                            &selected_suites,
                            selected_suites.iter().any(|suite| prepared_dataset(suite)),
                            &fixture_budget,
                        )
                    },
                )
                .inspect_err(|_| batch_cleanup_ok = false)?;
            let selection_written = AtomicBool::new(false);
            let server_recorded = AtomicBool::new(false);
            let totals = Mutex::new((0usize, 0usize, 0usize));
            let mut suite_facts = BTreeMap::new();
            let namespace_catalogs = namespace_guard::CatalogFacts::default();
            let mut publication_catalog_fixture: Option<
                publication_catalog::PublicationCatalogFixture,
            > = None;
            let mut hms_case_inputs = Vec::new();
            let hms_consumers_may_exist = AtomicBool::new(false);
            let fixture_primary_unwind = hms_case_input::capture_unwind(|| -> Result<i32> {
                if let Some(fixture) = isolated_rest_catalog.as_ref() {
                    namespace_catalogs.bind_fixture_storage(&fixture.rest_storage_binding())?;
                }
                let fixture_endpoints = if let Some(fixture) = isolated_rest_catalog.as_ref() {
                    let endpoints = FixtureEndpoints::from_isolated(
                        fixture.endpoints(),
                        &fixture.static_s3_identity(),
                        fixture.runtime_env_file()?,
                    )?;
                    if selected_suites
                        .iter()
                        .any(|suite| isolated_rest_catalog_suite(suite))
                    {
                        endpoints.with_primary_rest_mv()
                    } else {
                        endpoints
                    }
                } else {
                    FixtureEndpoints::from_runner_config(&runner_config)?
                };
                let mut subprocess_environment = fixture_endpoints.project(&mut runner_config);
                if let Some(storage) = &fixture_storage {
                    subprocess_environment.insert(
                        novarocks_cluster_harness::fixture_run::RUN_STORAGE_ENV.into(),
                        storage.to_json()?,
                    );
                    if isolated_rest_catalog.is_none() {
                        runner_config.values.insert(
                            "__shared_rest_run_root".into(),
                            fixture_budget.identity().scope_root.clone(),
                        );
                    }
                }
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
                let mut dataset_bindings = BTreeMap::new();
                for suite_name in &selected_suites {
                    if let Some(requirement) = &suite_configs[suite_name].manifest.prepared_dataset
                    {
                        let benchmark_rest = isolated_rest_catalog
                            .as_ref()
                            .context("READY benchmark requires a private REST catalog")?;
                        let storage = fixture_storage
                            .as_ref()
                            .context("READY benchmark requires an original shared MinIO binding")?;
                        let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(
                            benchmark_rest
                                .runtime_env_file()?
                                .with_file_name("manifest.json"),
                        )?)?;
                        storage.validate_against(
                            fixture_budget.identity(),
                            &manifest["runtime"]["machine"],
                        )?;
                        let binding = dataset_fixture::bind_prepared_dataset_with_budget(
                            requirement,
                            original_config,
                            &base_dir,
                            &fixture_budget,
                        )?;
                        binding.register_in_private_rest(
                            &benchmark_rest.endpoints().rest_uri,
                            &fixture_budget,
                        )?;
                        failure_artifacts.record_provenance(
                            format!("dataset/{suite_name}"),
                            serde_json::to_value(&binding)?,
                        );
                        dataset_bindings.insert(suite_name.clone(), binding);
                    }
                }
                let publication_service_control = if let Some(control_uri) = publication_control_uri
                {
                    let fixture = isolated_rest_catalog
                        .as_ref()
                        .context("MV V11 requires a private REST Catalog")?;
                    let identity = fixture.runtime_identity()?;
                    let service = fixture
                        .publication_hook_service()
                        .context("publication fixture has no hooked service")?;
                    let image = identity
                        .images
                        .get(service)
                        .context("publication hook image identity is absent")?;
                    println!(
                        "  V11 post-requirements REST hook image={} id={}",
                        image.image_reference, image.image_id
                    );
                    Some(PublicationServiceFixture {
                        control: publication_service::Control::new(control_uri)?,
                        rest_uri: fixture.endpoints().rest_mv_uri.clone(),
                    })
                } else {
                    None
                };
                let publication_downstream = runner_config.values.get("iceberg_rest_uri").cloned();
                publication_catalog_fixture =
                    start_publication_catalog_fixture(&mut runner_config, &selected_suites)?;
                if isolated_rest_catalog.is_some()
                    && let Some(proxy) = publication_catalog_fixture.as_ref()
                {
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
                if let Some(control) = &publication_catalog_control {
                    let path = results_writer.publication_request_log(index + 1);
                    control.begin_request_recording(&path)?;
                    results_writer.write(serde_json::json!({
                        "kind": "publication_rest_observations",
                        "path": path,
                    }))?;
                }
                let fixture_catalogs = (!selected_suites.is_empty())
                    .then(|| {
                        preconfigured_catalogs::FixtureCatalogs::prepare(
                            catalog_purposes,
                            &fixture_endpoints,
                            &runner_config,
                            &fixture_budget.identity().scope_root,
                            &namespace_catalogs,
                            &dataset_bindings,
                            prepare_external,
                        )
                    })
                    .transpose()?;
                if let Some(directory) = prepare_external {
                    preconfigured_catalogs::prepare_external_fixture(
                        directory,
                        cli.external_fe_etc_dir
                            .as_deref()
                            .context("external base FE role directory absent")?,
                        &cli.external_be_etc_dir,
                        &fixture_budget,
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
                        &fixture_budget,
                        external_selection
                            .as_deref()
                            .context("external selected inputs absent")?,
                        fixture_catalogs.as_ref(),
                        selected_cluster_size,
                    )?;
                }

                let verify_enabled_override = verify_override(&cli);
                let actual_artifact_dir = resolve_path(cli.write_actual_dir.as_deref(), &base_dir);

                // Configure thread pool
                let jobs = if cli.jobs == 0 {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(4)
                } else {
                    cli.jobs
                };

                let mut prepared_inputs: Vec<PreparedSqlInputs> = Vec::new();
                for suite_name in &suite_names {
                    let suite = suite_configs
                        .get(suite_name)
                        .expect("suite already validated");

                    let sql_dir = if !multi_suite {
                        resolve_path(cli.sql_dir.as_deref(), &base_dir)
                            .unwrap_or_else(|| suite.sql_dir.clone())
                    } else {
                        suite.sql_dir.clone()
                    };
                    let result_dir = if !multi_suite {
                        resolve_path(cli.result_dir.as_deref(), &base_dir)
                            .or_else(|| suite.result_dir.clone())
                    } else {
                        suite.result_dir.clone()
                    };
                    let sql_glob = if !multi_suite {
                        cli.sql_glob
                            .clone()
                            .unwrap_or_else(|| suite.sql_glob.clone())
                    } else {
                        suite.sql_glob.clone()
                    };

                    let mut snapshot_config = suite.clone();
                    snapshot_config.sql_dir = sql_dir.clone();
                    snapshot_config.result_dir = result_dir.clone();
                    snapshot_config.sql_glob = sql_glob.clone();
                    let input_cases = feature_selection
                        .as_ref()
                        .map(|selected| &selected.cases[suite_name]);
                    let parse_start =
                        results_record::suite_inputs_for_cases(&snapshot_config, input_cases)?;
                    let mut placeholder_vars = placeholder_variables(&runner_config, &suite.name)?;
                    if let Some(binding) = dataset_bindings.get(suite_name) {
                        placeholder_vars.insert(
                            "dataset_iceberg_catalog_warehouse".to_string(),
                            binding.exact_warehouse.clone(),
                        );
                        println!(
                            "dataset_binding suite={} ready={} publication={} warehouse={}",
                            suite_name,
                            binding.ready_uri,
                            binding.publication_identity,
                            binding.exact_warehouse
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

                    let catalog = suite_init_hook
                        .as_ref()
                        .and_then(|hook| hook.catalog.clone())
                        .or_else(|| {
                            suite
                                .manifest
                                .fixture_catalogs
                                .first()
                                .map(|purpose| purpose.name().into())
                        })
                        .unwrap_or_else(|| suite.default_catalog.clone());
                    let suite_catalog_override = Some(catalog);
                    let suite_db_override =
                        suite_init_hook.as_ref().and_then(|hook| hook.db.clone());

                    let target_db_default = suite_db_override
                        .clone()
                        .unwrap_or_else(|| suite.default_db.clone());

                    let verify_enabled = verify_enabled_override.unwrap_or(suite.verify_default);
                    let query_timeout = cli.query_timeout.unwrap_or_else(|| {
                        env_optional("NOVAROCKS_SQL_TEST_TIMEOUT")
                            .and_then(|raw| raw.parse().ok())
                            .unwrap_or_else(|| suite_default_query_timeout(&suite.name))
                    });

                    // Load and filter cases
                    if !sql_dir.exists() {
                        println!(
                            "❌ ERROR: SQL directory not found for suite {}: {}",
                            suite.name,
                            sql_dir.display()
                        );
                        return Ok(1);
                    }

                    if naming_sources[suite_name].is_empty() {
                        println!(
                            "❌ ERROR: no SQL files found in {} with pattern {} (suite {})",
                            sql_dir.display(),
                            sql_glob,
                            suite.name,
                        );
                        return Ok(1);
                    }

                    let mut cases: Vec<SqlCase> = Vec::new();
                    let mut input_definitions = Vec::new();
                    let mut load_failures = selected_sources
                        .load_failures
                        .remove(suite_name)
                        .unwrap_or_default();
                    for sql_file in selected_sources.files[suite_name].iter().cloned() {
                        if suite.manifest.case_input.is_some() {
                            match hms_case_input::Definition::load(&sql_file, &meta_re, &marker_re)
                            {
                                Ok(definition) => input_definitions.push(definition),
                                Err(error) => load_failures.push(CaseLoadFailure {
                                    case_id: hms_case_input::CASE.into(),
                                    source_file: sql_file,
                                    error: format!("HMS input definition: {error:#}"),
                                }),
                            }
                            continue;
                        }
                        let loaded = parser::load_sql_case_from_file(
                            &sql_file,
                            &meta_re,
                            &marker_re,
                            &placeholder_vars,
                        );
                        match loaded {
                            Ok(Some(case)) => cases.push(case),
                            Ok(None) => {
                                load_failures.push(CaseLoadFailure {
                                    case_id: sql_file
                                        .file_stem()
                                        .and_then(|s| s.to_str())
                                        .unwrap_or("<unnamed>")
                                        .to_owned(),
                                    source_file: sql_file.clone(),
                                    error: "SQL case contains no executable steps".to_owned(),
                                });
                            }
                            // An unparseable case file is that case failing, not a
                            // suite-level abort: keep loading so the remaining cases
                            // still run and still report.
                            Err(exc) => {
                                let case_id = sql_file
                                    .file_stem()
                                    .and_then(|stem| stem.to_str())
                                    .unwrap_or("<unnamed>")
                                    .to_string();
                                println!("❌ ERROR: {}", exc);
                                load_failures.push(CaseLoadFailure {
                                    case_id,
                                    source_file: sql_file.clone(),
                                    error: format!("{exc:#}"),
                                });
                            }
                        }
                    }

                    for definition in input_definitions {
                        let source = sql_dir.join(format!("{}.sql", definition.case_id()));
                        if cli.dry_run {
                            load_failures.push(CaseLoadFailure {case_id: hms_case_input::CASE.into(),
                        source_file: source, error: "HMS runtime input is unresolved in dry-run; no producer started; use resource-free declarations for the template".into()});
                            continue;
                        }
                        let storage = fixture_storage
                            .as_ref()
                            .context("HMS input requires original run storage")?;
                        let expected = result_dir
                            .as_ref()
                            .context("HMS input expected directory absent")?
                            .join(format!("{}.result", hms_case_input::CASE));
                        let manifest = suite
                            .sql_dir
                            .parent()
                            .context("HMS suite directory absent")?
                            .join("suite.toml");
                        hms_case_inputs.push(hms_case_input::Custody::register(
                            &base_dir,
                            definition,
                            &placeholder_vars,
                            hms_case_input::Registration {
                                manifest,
                                expected,
                                budget: &fixture_budget,
                                storage,
                                invocation: run_record.clone(),
                            },
                        )?);
                        let owner = hms_case_inputs
                            .last_mut()
                            .context("registered HMS input absent")?;
                        match owner.prepare_and_bind(
                            &meta_re,
                            &marker_re,
                            &placeholder_vars,
                            &results_writer,
                        ) {
                            Ok(case) => cases.push(case),
                            Err(error) => load_failures.push(CaseLoadFailure {
                                case_id: hms_case_input::CASE.into(),
                                source_file: source,
                                error: format!("HMS prepared input: {error:#}"),
                            }),
                        }
                    }
                    if cases.is_empty() && load_failures.is_empty() {
                        println!("⚠️ WARNING: no queries selected for suite {}", suite.name);
                        continue;
                    }

                    for case in &cases {
                        for step in &case.steps {
                            parser::validate_test_capability_tags(&step.meta.tags)?;
                            if let Some(directive) = &step.meta.iceberg_view_fixture {
                                results_writer.track_file(&iceberg_view_fixture::sample_path(
                                    &base_dir,
                                    directive.sample,
                                ))?;
                            }
                            if step.meta.cleanup_fault.is_some()
                                || step.meta.kill_query_at_lifecycle_phase.is_some()
                                || step.meta.kill_be_at_lifecycle_phase.is_some()
                            {
                                bail!(
                                    "suite {} case {} step {} requests an internal cleanup/FE-phase control with no current product owner",
                                    suite.name,
                                    case.case_id,
                                    step.query_number
                                );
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
                                    !step.meta.restart_fe_after_step
                                        && step.meta.imv_accelerator_wipe_restart.is_none(),
                                    "@kill_fe_after_step already restarts the frontend"
                                );
                            }
                        }
                    }

                    if let Err(exc) = validate_fault_injection_jobs(&cases, jobs) {
                        println!("❌ ERROR: {}", exc);
                        return Ok(1);
                    }

                    if let Err(exc) = validate_dml_cluster_jobs(&cases, jobs, selected_cluster_mode)
                    {
                        println!("❌ ERROR: {}", exc);
                        return Ok(1);
                    }

                    if let Err(error) = validate_publication_catalog_directives(
                        &suite.name,
                        &cases,
                        publication_catalog_control.is_some(),
                        selected_cluster_mode,
                        cli.mode,
                        cli.convert_legacy,
                    ) {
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

                    let parse_end =
                        results_record::suite_inputs_for_cases(&snapshot_config, input_cases)?;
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
                        cases,
                        load_failures,
                        suite_init_hook,
                        suite_cleanup_hook,
                    });
                }

                for input in &prepared_inputs {
                    let mut effective = suite_configs[&input.suite_name].clone();
                    effective.sql_dir = input.sql_dir.clone();
                    effective.result_dir = input.result_dir.clone();
                    effective.sql_glob = input.sql_glob.clone();
                    let mut fact = suite_facts[&input.suite_name].1.clone();
                    let input_cases = feature_selection
                        .as_ref()
                        .map(|selected| &selected.cases[&input.suite_name]);
                    ensure!(
                        fact["inputs_sha256"]
                            == results_record::suite_inputs_for_cases(&effective, input_cases)?["inputs_sha256"],
                        "suite {} inputs changed before selection",
                        input.suite_name
                    );
                    let selected_ids = input
                        .cases
                        .iter()
                        .map(|c| c.case_id.as_str())
                        .chain(input.load_failures.iter().map(|c| c.case_id.as_str()))
                        .collect::<HashSet<_>>();
                    for case in fact["cases"].as_array_mut().expect("suite case array") {
                        let id = case["case"].as_str().unwrap();
                        let failure = input.load_failures.iter().find(|f| f.case_id == id);
                        case["loadable"] = serde_json::json!(failure.is_none());
                        case["load_error"] = serde_json::json!(failure.map(|f| f.error.clone()));
                    }
                    fact["cases"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|c| selected_ids.contains(c["case"].as_str().unwrap()));
                    fact["verify_enabled"] = serde_json::json!(input.verify_enabled);
                    fact["query_timeout_secs"] = serde_json::json!(input.query_timeout);
                    suite_facts.insert(input.suite_name.clone(), (effective, fact));
                }
                let suite_references = reference_binding::bind_selected(
                    cli.dry_run,
                    prepared_inputs.iter().map(|input| {
                        (
                            input.suite_name.clone(),
                            !input.cases.is_empty(),
                            suite_configs[&input.suite_name]
                                .manifest
                                .reference_inputs
                                .clone(),
                        )
                    }),
                    |needed| {
                        novarocks_cluster_harness::reference_inputs::resolve_until(
                            &base_dir,
                            needed,
                            &fixture_budget,
                        )
                    },
                )?;
                for (name, reference) in &suite_references {
                    let fact = &mut suite_facts.get_mut(name).expect("selected suite facts").1;
                    fact["reference"] = serde_json::to_value(reference)?;
                    failure_artifacts.record_provenance(
                        format!("reference:{name}"),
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
            "isolated_runtime":isolated_rest_catalog.as_ref().map(|f| f.runtime_identity()).transpose()?, "datasets":dataset_bindings},
        "suites":selected_suites, "preconfigured_catalogs": fixture_catalogs.as_ref().map(|catalogs| catalogs.evidence()),
        "unresolved_only":cli.only.as_deref().unwrap_or("").split(',').map(str::trim).filter(|id|!id.is_empty() && !all_available_case_ids.contains(*id)).collect::<Vec<_>>(),
        "unresolved_skip":cli.skip.as_deref().unwrap_or("").split(',').map(str::trim).filter(|id|!id.is_empty() && !all_available_case_ids.contains(*id)).collect::<Vec<_>>()}))?;
                selection_written.store(true, Ordering::Relaxed);

                let query_lifecycle_faults_enabled = !cli.dry_run
                    && prepared_inputs
                        .iter()
                        .flat_map(|input| &input.cases)
                        .flat_map(|case| &case.steps)
                        .any(|step| selected_meta_requires_lifecycle(&step.meta));
                let cleanup_faults_enabled = !cli.dry_run
                    && prepared_inputs
                        .iter()
                        .flat_map(|input| &input.cases)
                        .flat_map(|case| &case.steps)
                        .any(|step| step.meta.cleanup_fault.is_some());
                let selected_load_failure_count: usize = prepared_inputs
                    .iter()
                    .map(|input| input.load_failures.len())
                    .sum();
                select_cluster_launch_profile(
                    Some(launch_profile),
                    query_lifecycle_faults_enabled,
                    cleanup_faults_enabled,
                )?;

                validate_dataset_launch_profile(&suite_names, &suite_configs, launch_profile)?;
                failure_artifacts.record_build_provenance(
                    &run_record,
                    launch_profile,
                    selected_cluster_mode,
                    selected_cluster_size,
                );

                let launch_cluster_mode = if cli.dry_run {
                    ClusterMode::AllInOne
                } else {
                    selected_cluster_mode
                };
                let launch_cluster_size = if cli.dry_run {
                    1
                } else {
                    selected_cluster_size
                };
                let (test_sessions, controls) = if !cli.dry_run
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
                        launch_cluster_size,
                        cluster::startup_timeout(),
                        &auto_case_db,
                        &cli.target_session_sql,
                        Some(fixture_budget.work_deadline()),
                    )? {
                        Some((plan, execution)) => {
                            failure_artifacts.record_provenance("selected-control-intents".into(),serde_json::json!({
                    "role_launches":plan.planned_launch_summaries(),
                    "remaining_original_budget_millis":execution.deadline.saturating_duration_since(Instant::now()).as_millis(),
                    "serial_role_order":execution.has_restarts,
                    "status":"frozen-intents-not-action-evidence",
                    "mysql_cumulative_slow_progress_handshake":"excluded-by-explicit-user-decision"}));
                            (Some(plan), Some(Arc::new(execution)))
                        }
                        None => (None, None),
                    }
                } else {
                    (None, None)
                };
                ensure!(
                    controls
                        .as_ref()
                        .is_none_or(|controls| !controls.has_restarts || jobs == 1),
                    "selected role restart/wipe controls require -j 1"
                );
                let fixture_budget = controls.as_ref().map_or_else(
                    || fixture_budget.clone(),
                    |controls| {
                        fixture_budget
                            .clone()
                            .with_work_deadline_limit(controls.deadline)
                    },
                );
                if !cli.dry_run {
                    hms_consumers_may_exist.store(true, Ordering::Release);
                }
                let cluster_owner = launch_server(
                    launch_cluster_mode,
                    launch_cluster_size,
                    &base_dir,
                    &runner_config,
                    launch_profile,
                    test_sessions,
                    &fixture_budget,
                    fixture_catalogs.as_ref().filter(|_| {
                        !cli.dry_run && selected_cluster_mode == ClusterMode::CrossProcess
                    }),
                )?;
                let launched_target_port = cluster_owner.target_port();
                let launched_target_host = cluster_owner.target_host().map(ToOwned::to_owned);
                let cluster_owner = Arc::new(Mutex::new(cluster_owner));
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
                    let target_port = resolve_effective_target_port(
                        launched_target_port,
                        cli.trino_port.as_deref(),
                        &runner_config,
                    )?;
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
                    if let Some(proof) = &external_proof {
                        proof.require_serving(&fixture_conn, fixture_budget.work_deadline())?;
                    }
                    if let Some(catalogs) = fixture_catalogs.as_ref().filter(|_| !cli.dry_run) {
                        catalogs.require_serving(&fixture_conn, fixture_budget.work_deadline())?;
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
                            cases,
                            load_failures,
                            suite_init_hook,
                            suite_cleanup_hook,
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
                            db: if target_db_default.is_empty() {
                                None
                            } else {
                                Some(target_db_default)
                            },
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
                        println!("{}", summarize_connection("target", &target_conn_base));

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
                            fixture_budget: fixture_budget.clone(),
                            fixture_storage: fixture_storage.clone(),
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

                            auto_case_db: suite.auto_case_db,
                            order_sensitive_default: cli.order_sensitive_default,
                            float_epsilon: cli.float_epsilon,
                            preview_lines: cli.preview_lines,
                            verified_step_output: verified_step_output.clone(),
                            update_expected: cli.update_expected,
                            session_defaults: suite.manifest.session.clone(),
                            case_input: suite.manifest.case_input,
                            reference: suite_references
                                .get(&suite.name)
                                .cloned()
                                .unwrap_or_default(),
                            target_session_sql: cli.target_session_sql.clone(),
                            rewrite_explain_contains_as_not_contains: cli
                                .rewrite_explain_contains_as_not_contains
                                .clone(),
                            fail_fast: cli.fail_fast,
                            cluster_owner: Arc::clone(&cluster_owner),
                            failure_artifacts: Arc::clone(&failure_artifacts),
                            publication_catalog_control: publication_catalog_control.clone(),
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

                        prepared_suites.push(PreparedSuite {
                            ctx,
                            cases,
                            load_failures,
                            init_hook: suite_init_hook,
                            cleanup_hook: suite_cleanup_hook,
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

                    // Run suites (parallel via rayon thread pool)
                    let suite_outcomes: Vec<SuiteOutcome> = pool.install(|| {
                        if controls.is_some() && jobs == 1 {
                            // Frozen role generations follow the selected serial suite order.
                            prepared_suites
                                .iter()
                                .map(|ps| run_suite(ps, &abort, &stdout_lock))
                                .collect()
                        } else {
                            prepared_suites
                                .par_iter()
                                .map(|ps| run_suite(ps, &abort, &stdout_lock))
                                .collect()
                        }
                    });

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
                    if grand_failed > 0
                        || grand_skipped > 0
                        || !all_cleanup_errors.is_empty()
                        || Instant::now() >= fixture_budget.deadline()
                    {
                        return Ok(1);
                    }

                    Ok(0)
                })();
                let result = finish_run_with_server_cleanup_recorded(
                    cluster_owner,
                    primary_result,
                    failure_artifacts.as_ref(),
                    Some(&results_writer),
                    selected_cluster_mode == ClusterMode::AllInOne,
                    Some(&server_writers_exited),
                );
                server_recorded.store(true, Ordering::Relaxed);
                result
            });
            let fixture_primary = match fixture_primary_unwind {
                Ok(result) => result,
                Err(payload) if hms_case_inputs.is_empty() => std::panic::resume_unwind(payload),
                Err(_) => Err(anyhow::anyhow!(
                    "runner panicked after HMS input registration; original panic diagnostics retained"
                )),
            };
            let mut fixture_failures = Vec::new();
            for owner in &mut hms_case_inputs {
                match owner.finish(
                    (!hms_consumers_may_exist.load(Ordering::Acquire)
                        || server_writers_exited.load(Ordering::Acquire))
                        && fixture_writers_settled.load(Ordering::Acquire),
                ) {
                    Ok(receipt) => failure_artifacts
                        .record_provenance("hms-case-input-cleanup".into(), receipt),
                    Err(error) => {
                        fixture_failures.push(format!("HMS input owner cleanup: {error:#}"))
                    }
                }
            }
            if let Some(fixture) = publication_catalog_fixture.as_mut()
                && let Err(error) = fixture.shutdown()
            {
                fixture_failures.push(format!("join publication fixture: {error:#}"));
            }
            // Consumers and proxy actors have actually exited before the physical fixture is reclaimed.
            if let Some(fixture) = isolated_rest_catalog.as_mut() {
                let workspace = fixture.workspace_root().to_path_buf();
                match fixture.shutdown() {
                    Ok(()) => {
                        if let Err(error) = fs::remove_dir_all(&workspace)
                            && error.kind() != std::io::ErrorKind::NotFound
                        {
                            fixture_failures.push(format!(
                                "remove isolated fixture workspace {}: {error}",
                                workspace.display()
                            ));
                        }
                    }
                    Err(error) => {
                        fixture_failures.push(format!("stop isolated fixture: {error:#}"))
                    }
                }
            }
            let launch_attempted = hms_consumers_may_exist.load(Ordering::Acquire);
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
            let resources = match &fixture_root {
                Some(root) => novarocks_cluster_harness::resource_registration::collect(
                    root,
                    &resources_before,
                    std::process::id(),
                )?,
                None => Vec::new(),
            };
            results_writer.write(serde_json::json!({"kind":"fixture","start":if isolated_rest_catalog.is_some(){"ok"}else{"not_needed"},"error":null,
        "shutdown":{"status":if fixture_failures.is_empty(){"ok"}else{"failed"},"errors":fixture_failures},"resources":resources}))?;
            results_writer.check()?;
            let (pass, fail, not_run) = *totals.lock().unwrap();
            run_totals.0 += pass;
            run_totals.1 += fail;
            run_totals.2 += not_run;
            server_launch_attempted |= launch_attempted;
            all_writers_exited &=
                !launch_attempted || server_writers_exited.load(Ordering::Acquire);
            if !fixture_failures.is_empty() {
                batch_cleanup_ok = false;
                failure_artifacts.record_provenance(
                    "fixture-cleanup".into(),
                    serde_json::json!(&fixture_failures),
                );
                bail!("fixture cleanup failed: {}", fixture_failures.join("; "));
            }
            let code = fixture_primary?;
            if feature_selection.is_some() {
                results_writer.write(serde_json::json!({
                    "kind": "batch_end",
                    "index": index + 1,
                    "exit_code": code,
                    "work_deadline_reached": Instant::now() >= fixture_budget.work_deadline(),
                }))?;
            }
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
    results_writer.select_batch(0);
    let mut fixture_failures = Vec::new();
    let mut scratch_cleanup = "not_needed";
    if let (Some(storage), Some(env_file)) = (&fixture_storage, &original_fixture_env) {
        if owns_fixture_run && !cli.dry_run && selected_cluster_mode != ClusterMode::AllInOne {
            if all_writers_exited
                && fixture_writers_settled.load(Ordering::Acquire)
                && batch_cleanup_ok
            {
                match fixture_context::cleanup_run(&base_dir, env_file, &fixture_budget, storage) {
                    Ok(report) => {
                        scratch_cleanup = "ok";
                        failure_artifacts
                            .record_provenance("fixture-scratch-cleanup".into(), report);
                        if let Some(material) = original_fixture_material.take() {
                            let path = material.path().to_path_buf();
                            let removed = material.release_after_cleanup();
                            failure_artifacts.record_provenance(
                                "original-fixture-run-material-retirement".into(),
                                serde_json::json!({"directory": path, "removed": removed}),
                            );
                            if !removed {
                                eprintln!(
                                    "Original run cleanup succeeded; private recovery material remains at {}",
                                    path.display()
                                );
                            }
                        }
                    }
                    Err(error) => {
                        scratch_cleanup = "failed";
                        fixture_failures.push(format!("run scratch cleanup: {error:#}"));
                    }
                }
            } else if server_launch_attempted {
                scratch_cleanup = "failed";
                fixture_failures.push("run scratch files retained: writer exit or private/proxy cleanup was not confirmed".into());
            }
        } else {
            scratch_cleanup = "deferred";
            failure_artifacts.record_provenance("fixture-scratch-cleanup".into(), serde_json::json!({
                "status":"deferred", "owner":if cli.dry_run {"dry-run"} else if !owns_fixture_run {"original-outer-run"} else {"external-server"}, "objects_reclaimed":false
            }));
        }
    }

    let exit_code = if fixture_failures.is_empty() {
        fixture_primary.as_ref().copied().unwrap_or(1)
    } else {
        1
    };
    let (pass, fail, not_run) = run_totals;
    results_writer.write(serde_json::json!({"kind":"end","completed":true,"exit_code":exit_code,"totals":{"pass":pass,"fail":fail,"not_run":not_run},"scratch_cleanup":{"status":scratch_cleanup,"errors":&fixture_failures},"ended_at":results_record::now()}))?;
    if fixture_failures.is_empty() {
        return fixture_primary;
    }
    failure_artifacts.record_provenance(
        "fixture-cleanup".into(),
        serde_json::json!(&fixture_failures),
    );
    let cleanup = fixture_failures.join("; ");
    match fixture_primary {
        Ok(code) => Err(anyhow::anyhow!(
            "run exited with code {code}; fixture cleanup failed: {cleanup}"
        )),
        Err(primary) => Err(anyhow::anyhow!(
            "{primary:#}; fixture cleanup failed: {cleanup}"
        )),
    }
}

/// The suites that must not share the ordinary `docker/iceberg-rest`
/// environment.
///
/// Worktrees bound to the same runtime contract share one REST Catalog
/// container and therefore one catalog database.
/// Isolation there reaches the object-store prefix and the generated names,
/// but not the namespace listing: every attachment enumerates every worktree's
/// tables. A suite that restarts the frontend and lets it rediscover its own
/// materialized views from the lake cannot tolerate that -- it adopts the other
/// worktrees' views as well, which is correct behaviour against a catalog that
/// really does hold them. Even without a restart, the catalog-drop guard sees
/// those foreign MV references and refuses cleanup. Such a suite gets its own
/// REST Catalog so its outcome does not depend on other worktrees.
const ISOLATED_REST_CATALOG_SUITES: &[&str] = &[
    "materialized-view",
    "iceberg-ivm",
    "iceberg-mv-apply",
    "lnp-3a-mv-rebuild",
    "lnp-3d-mv-accelerator",
    "mv-storage-contract",
    "mv-storage-physical-occ",
    "mv-publication-v11",
    "mv-rewrite",
];

fn isolated_rest_catalog_suite(suite: &str) -> bool {
    ISOLATED_REST_CATALOG_SUITES.contains(&suite)
}

fn uses_private_rest(config: &RunnerConfig, suite: &str, requires_rest: bool) -> Result<bool> {
    use crate::config::FixtureStorageKind;
    Ok(isolated_rest_catalog_suite(suite)
        || (FixtureEndpoints::storage_kind(config)? == FixtureStorageKind::Minio && requires_rest))
}

fn fixture_requirement<'a>(
    suite: &str,
    config: &SuiteConfig,
    cases: impl IntoIterator<Item = &'a String>,
) -> &'static str {
    if publication_catalog_fixture_suite(suite) {
        "publication"
    } else if isolated_rest_catalog_suite(suite) || config.manifest.prepared_dataset.is_some() {
        "private-rest"
    } else if cases.into_iter().any(|case| {
        config
            .manifest
            .catalogs_for_case(case)
            .any(|purpose| purpose.uses_rest())
    }) {
        "private-rest-on-minio"
    } else {
        "shared-rest"
    }
}

struct FixtureLaunchBatch {
    private_rest: bool,
    profile: novarocks_cluster_harness::LaunchProfile,
    suites: Vec<String>,
}

impl FixtureLaunchBatch {
    fn record(&self, index: usize, cases: &serde_json::Value) -> serde_json::Value {
        let members = self
            .suites
            .iter()
            .flat_map(|suite| {
                cases[suite]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(move |case| {
                        format!(
                            "sql-case:{suite}/{}",
                            case.as_str().expect("native SQL case ID")
                        )
                    })
            })
            .collect::<Vec<_>>();
        let fixture = if self
            .suites
            .iter()
            .any(|suite| publication_catalog_fixture_suite(suite))
        {
            "publication"
        } else if self.private_rest {
            "private-rest"
        } else {
            "shared-rest"
        };
        serde_json::json!({
            "index": index + 1,
            "profile": launch_profile_name(self.profile),
            "fixture": fixture,
            "suites": self.suites,
            "members": members,
        })
    }
}

fn fixture_launch_batches(
    config: &RunnerConfig,
    suite_names: &[String],
    executable_suites: &[String],
    profiles: &BTreeMap<String, novarocks_cluster_harness::LaunchProfile>,
    needs_rest: impl Fn(&str) -> bool,
    prepared_dataset: impl Fn(&str) -> bool,
) -> Result<Vec<FixtureLaunchBatch>> {
    #[derive(PartialEq, Eq)]
    enum DiscoveryDomain {
        Shared { private: bool, mv_primary: bool },
        Publication(String),
        PreparedDataset(String),
    }
    let mut batches: Vec<(DiscoveryDomain, FixtureLaunchBatch)> = Vec::new();
    let mut without_executable_input = Vec::new();
    for suite in suite_names {
        if !executable_suites.contains(suite) {
            without_executable_input.push(suite.clone());
            continue;
        }
        let prepared_dataset = prepared_dataset(suite);
        let private_rest = prepared_dataset || uses_private_rest(config, suite, needs_rest(suite))?;
        let domain = if prepared_dataset {
            DiscoveryDomain::PreparedDataset(suite.clone())
        } else if publication_catalog_fixture_suite(suite) {
            DiscoveryDomain::Publication(suite.clone())
        } else {
            DiscoveryDomain::Shared {
                private: private_rest,
                mv_primary: isolated_rest_catalog_suite(suite),
            }
        };
        let profile = profiles[suite];
        if let Some((_, batch)) = batches
            .iter_mut()
            .find(|(key, batch)| *key == domain && batch.profile == profile)
        {
            batch.suites.push(suite.clone());
        } else {
            batches.push((
                domain,
                FixtureLaunchBatch {
                    private_rest,
                    profile,
                    suites: vec![suite.clone()],
                },
            ));
        }
    }
    let mut batches = batches
        .into_iter()
        .map(|(_, batch)| batch)
        .collect::<Vec<_>>();
    for suite in without_executable_input {
        let profile = profiles[&suite];
        if let Some(batch) = batches.iter_mut().find(|batch| batch.profile == profile) {
            batch.suites.push(suite);
        } else {
            batches.push(FixtureLaunchBatch {
                private_rest: false,
                profile,
                suites: vec![suite],
            });
        }
    }
    Ok(batches)
}

/// Starts a private REST catalog for the selected suites. READY datasets use
/// the original MinIO so REST can load the admitted metadata in place.
///
/// Returning no fixture or control URI is the ordinary shared-runtime case.
fn start_isolated_rest_catalog(
    private_rest: bool,
    selected_suites: &[String],
    prepared_dataset: bool,
    budget: &novarocks_cluster_harness::fixture_run::RunBudget,
) -> Result<(
    Option<novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture>,
    Option<String>,
)> {
    use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
    if !private_rest {
        return Ok((None, None));
    }
    let scenario_root = resolve_repo_root()?.join("tests/sql/.runtime/isolated-rest");
    std::fs::create_dir_all(&scenario_root).with_context(|| {
        format!(
            "create isolated REST catalog root {}",
            scenario_root.display()
        )
    })?;
    println!("→ starting an isolated Iceberg REST catalog for this run");
    let (fixture, control_uri) = if prepared_dataset {
        (
            IsolatedIcebergRestFixture::start_with_shared_minio(&scenario_root, budget)?,
            None,
        )
    } else if selected_suites
        .iter()
        .any(|suite| suite == "mv-publication-v11")
    {
        let (fixture, uri) = IsolatedIcebergRestFixture::start_with_mv_publication_hook(
            &scenario_root,
            Some(budget),
        )?;
        (fixture, Some(uri))
    } else if selected_suites
        .iter()
        .any(|suite| isolated_rest_catalog_suite(suite))
    {
        (
            IsolatedIcebergRestFixture::start_private_mv_with_budget(&scenario_root, budget)?,
            None,
        )
    } else {
        IsolatedIcebergRestFixture::start_private_with_budget(&scenario_root, budget, false)?
    };
    println!(
        "  isolated REST catalog {} (compose project {})",
        if selected_suites
            .iter()
            .any(|suite| isolated_rest_catalog_suite(suite))
        {
            &fixture.endpoints().rest_mv_uri
        } else {
            &fixture.endpoints().rest_uri
        },
        fixture.endpoints().compose_project
    );
    Ok((Some(fixture), control_uri))
}

/// The suites the transparent publication-catalog fixture serves.
///
/// It can consume one bounded fault token at a REST stage-create or
/// table-commit boundary, which is an acceptance-only capability: a suite that
/// uses it owns a runner-owned cluster and cannot share a run with an ordinary
/// suite.
const PUBLICATION_CATALOG_FIXTURE_SUITES: &[&str] = &[
    "lake-publication",
    "lnp-3d-mv-accelerator",
    "mv-storage-contract",
    "mv-storage-physical-occ",
    "mv-publication-v11",
];

fn publication_catalog_fixture_suite(suite: &str) -> bool {
    PUBLICATION_CATALOG_FIXTURE_SUITES.contains(&suite)
}

fn start_publication_catalog_fixture(
    runner_config: &mut RunnerConfig,
    selected_suites: &[String],
) -> Result<Option<publication_catalog::PublicationCatalogFixture>> {
    if !selected_suites
        .iter()
        .any(|suite| publication_catalog_fixture_suite(suite.as_str()))
    {
        return Ok(None);
    }
    if let Some(disallowed) = selected_suites
        .iter()
        .find(|suite| !publication_catalog_fixture_suite(suite.as_str()))
    {
        bail!(
            "publication catalog fixture is acceptance-only; selected suite {disallowed} cannot run with a lake publication acceptance suite"
        );
    }
    let downstream = runner_config
        .values
        .get("iceberg_rest_uri")
        .cloned()
        .filter(|uri| !uri.trim().is_empty())
        .context("lake publication acceptance requires iceberg_rest_uri")?;
    let fixture = publication_catalog::PublicationCatalogFixture::start(downstream)?;
    // This fault proxy overlays SQL/engine transport only. Provider subprocesses
    // keep the physical publication's environment and container-side Spark URI.
    project_fixture_value(runner_config, "iceberg_rest_uri", fixture.uri());
    Ok(Some(fixture))
}

#[cfg(test)]
mod tests {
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
        sql_text_has_query_lifecycle_fault_directive, statement_starts_dml_operation,
        validate_dml_cluster_jobs, validate_fault_injection_jobs,
        validate_lake_publication_preflight, validate_lnp_3d_mv_accelerator_preflight,
        validate_publication_catalog_directives, validate_selected_suite_cluster,
        verify_runtime_filter_structured_assertion,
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
                PublicationCatalogFaultTiming::AfterFrontendExit,
            ),
            ..Default::default()
        });
        case.sequential = true;
        let valid = |case: &SqlCase, cluster_mode, mode| {
            validate_publication_catalog_directives(
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(case),
                true,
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
                "lake-publication",
                std::slice::from_ref(case),
                true,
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

    fn test_case_with_sql(sql: &str) -> SqlCase {
        SqlCase {
            expected_variables: Default::default(),
            namespace_rewrites: Default::default(),
            auto_db: String::new(),
            source_file: PathBuf::from("dml.sql"),
            case_id: "dml_case".to_string(),
            steps: vec![SqlStep {
                query_number: 1,
                sql: sql.to_string(),
                meta: QueryMeta::default(),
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
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(&case),
                true,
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
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(&case),
                true,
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
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(&case),
                true,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_ok()
        );
        assert!(
            validate_publication_catalog_directives(
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(&case),
                false,
                ClusterMode::CrossProcess,
                Mode::Verify,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn dml_statements_are_recognized_through_leading_comments() {
        for sql in [
            "DELETE FROM t WHERE id = 1",
            "  update t set v = 1",
            "-- a comment\nMERGE INTO t USING s ON t.id = s.id",
            "-- one\n-- two\nINSERT INTO t VALUES (1)",
            "ALTER TABLE t EXECUTE add_equality_delete(columns => ARRAY['id'], rows => ARRAY[ROW(1)])",
        ] {
            assert!(
                statement_starts_dml_operation(sql),
                "should be treated as DML: {sql}"
            );
        }
        for sql in [
            "SELECT 1",
            "-- delete is only mentioned here\nSELECT * FROM t",
            "CREATE TABLE t (id INT)",
            "DROP TABLE IF EXISTS t",
        ] {
            assert!(
                !statement_starts_dml_operation(sql),
                "should not be treated as DML: {sql}"
            );
        }
    }

    #[test]
    fn dml_suites_require_serial_jobs_on_a_cross_process_cluster() {
        let dml = vec![test_case_with_sql("DELETE FROM t WHERE id = 1")];

        let err = validate_dml_cluster_jobs(&dml, 4, ClusterMode::CrossProcess)
            .expect_err("parallel DML on a shared cluster must be rejected");
        assert!(
            err.to_string().contains("CoordinationUnresolved"),
            "the error should name the symptom it prevents: {err}"
        );

        validate_dml_cluster_jobs(&dml, 1, ClusterMode::CrossProcess)
            .expect("serial jobs are the supported way to run a DML suite");
        // Only the shared cross-process cluster has one coordination journal to
        // contend over; all-in-one runs get their own.
        validate_dml_cluster_jobs(&dml, 4, ClusterMode::AllInOne)
            .expect("all-in-one has no shared journal to contend over");
        validate_dml_cluster_jobs(
            &[test_case_with_sql("SELECT 1")],
            8,
            ClusterMode::CrossProcess,
        )
        .expect("read-only suites stay parallel");
    }

    #[test]
    fn fault_directives_require_serial_jobs() {
        let cases = vec![test_case_with_meta(QueryMeta {
            kill_be_index: Some(0),
            ..QueryMeta::default()
        })];

        let err = validate_fault_injection_jobs(&cases, 2)
            .expect_err("fault directives should reject parallel jobs");
        assert!(
            err.to_string().contains(
                "fault injection directives require -j 1 because they mutate the shared cross-process cluster"
            ),
            "unexpected error: {err}"
        );

        validate_fault_injection_jobs(&cases, 1).expect("serial jobs should be accepted");
        validate_fault_injection_jobs(&[test_case_with_meta(QueryMeta::default())], 8)
            .expect("cases without fault directives should allow parallel jobs");
    }

    #[test]
    fn lifecycle_fault_preflight_matches_faults_and_lifecycle_evidence() {
        assert!(sql_text_has_query_lifecycle_fault_directive(
            "-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,1\nSELECT 1;"
        ));
        assert!(sql_text_has_query_lifecycle_fault_directive(&format!(
            "-- @cancel_query_after_be_log_contains={}\nSELECT 1;",
            novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
        )));
        assert!(sql_text_has_query_lifecycle_fault_directive(
            "-- @restart_be_after_establish_participation_index=1\nSELECT 1;"
        ));
        assert!(sql_text_has_query_lifecycle_fault_directive(&format!(
            "-- @be_log_be_count_at_least={},3\nSELECT 1;",
            novarocks_failpoint::observation_marker::TASK_TERMINAL_RETAINED
        )));
        for directive in [
            "expect_runtime_filter_available=available",
            "expect_runtime_filter_detail=completed-channel",
            "expect_runtime_filter_total_at_least=transport_acked_count,1",
        ] {
            assert!(
                sql_text_has_query_lifecycle_fault_directive(&format!(
                    "-- @{directive}\nSELECT 1;"
                )),
                "structured runtime-filter directive must enable lifecycle debug scope: {directive}"
            );
        }
        assert!(!sql_text_has_query_lifecycle_fault_directive(
            "-- query-control-heartbeat-loss is only a case name\nSELECT 1;"
        ));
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
            worker_participations_converged: false,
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
    fn distributed_resilience_requires_exact_three_be_topology() {
        let suites = vec!["distributed-resilience".to_string()];
        validate_selected_suite_cluster(&suites, ClusterMode::CrossProcess, 3)
            .expect("canonical distributed topology");
        for (mode, size) in [
            (ClusterMode::CrossProcess, 2),
            (ClusterMode::CrossProcess, 4),
            (ClusterMode::AllInOne, 1),
        ] {
            let error = validate_selected_suite_cluster(&suites, mode, size)
                .expect_err("distributed-resilience must reject noncanonical topology");
            assert!(
                error.to_string().contains(
                    "distributed-resilience requires --cluster-mode cross-process --cluster-size 3"
                ),
                "unexpected error: {error}"
            );
        }
        validate_selected_suite_cluster(&["join".to_string()], ClusterMode::AllInOne, 1)
            .expect("other suites retain their own topology");
    }

    #[test]
    fn lake_publication_suites_require_serial_selection() {
        for suite in ["lake-publication", "lnp-3a-mv-rebuild"] {
            let suites = vec![suite.to_string()];
            validate_lake_publication_preflight(&suites, ClusterMode::CrossProcess, 3, 1)
                .expect("canonical native selection");
            for (mode, size, jobs) in [
                (ClusterMode::AllInOne, 1, 1),
                (ClusterMode::CrossProcess, 2, 1),
                (ClusterMode::CrossProcess, 3, 2),
            ] {
                assert!(
                    validate_lake_publication_preflight(&suites, mode, size, jobs).is_err(),
                    "noncanonical {suite} selection must fail"
                );
            }
        }
    }

    #[test]
    fn lnp_3d_mv_accelerator_requires_serial_selection() {
        let suites = vec!["lnp-3d-mv-accelerator".to_string()];
        validate_lnp_3d_mv_accelerator_preflight(&suites, ClusterMode::CrossProcess, 3, 1)
            .expect("canonical native selection");
        for (mode, size, jobs) in [
            (ClusterMode::AllInOne, 1, 1),
            (ClusterMode::CrossProcess, 2, 1),
            (ClusterMode::CrossProcess, 3, 2),
        ] {
            assert!(
                validate_lnp_3d_mv_accelerator_preflight(&suites, mode, size, jobs).is_err(),
                "noncanonical selection must fail"
            );
        }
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
    fn correctness_cli_refuses_retired_measurement_options() {
        let help = <crate::Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();

        assert!(!help.contains("--no-auto-bootstrap-benchmark-data"));
        assert!(!help.contains("--benchmark-scale <BENCHMARK_SCALE>"));
        assert!(!help.contains("--benchmark-bootstrap-rebuild"));
        assert!(help.contains("--list-suites"));
        for option in [
            "--case-timing-output",
            "--process-resource-output",
            "--benchmark-warehouse",
            "--benchmark-profile-dir",
            "--benchmark-external-cluster",
            "--benchmark-skip-init",
            "--benchmark-skip-cleanup",
            "--benchmark-cleanup-only",
            "--benchmark-run-id",
            "--no-auto-bootstrap-benchmark-data",
            "--benchmark-scale",
            "--benchmark-bootstrap-rebuild",
        ] {
            let error =
                crate::Cli::try_parse_from(["novarocks-sql-test", "--suite", "decimal", option])
                    .expect_err("retired measurement options must fail during argument parsing");
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{option}"
            );
        }
    }

    #[test]
    fn retired_physical_wire_candidate_cli_is_rejected() {
        use clap::Parser;
        let ordinary = crate::Cli::try_parse_from(["runner", "--suite", "filter"]);
        assert!(ordinary.is_ok());
        let error = crate::Cli::try_parse_from([
            "runner",
            "--suite",
            "filter",
            "--physical-wire-candidate-binary",
            "/retired",
            "--cluster-mode",
            "cross-process",
            "--mode",
            "verify",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
    }

    #[test]
    fn help_includes_cluster_mode_option() {
        let help = <crate::Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();

        assert!(help.contains("--cluster-mode <CLUSTER_MODE>"));
        assert!(help.contains("cross-process"));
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
    fn release_cluster_launch_profile_preserves_fault_gates() {
        use novarocks_cluster_harness::LaunchProfile;
        let cli = crate::Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "decimal",
            "--cluster-launch-profile",
            "performance",
        ])
        .expect("parse release-compatible launch profile");
        assert_eq!(cli.cluster_launch_profile, Some(LaunchProfile::Performance));
        assert_eq!(
            super::select_cluster_launch_profile(cli.cluster_launch_profile, false, false,)
                .unwrap(),
            LaunchProfile::Performance
        );
        for (query_faults, cleanup_faults) in [(true, false), (false, true), (true, true)] {
            assert!(
                super::select_cluster_launch_profile(
                    cli.cluster_launch_profile,
                    query_faults,
                    cleanup_faults,
                )
                .is_err()
            );
        }
        assert_eq!(
            super::select_cluster_launch_profile(None, false, false).unwrap(),
            LaunchProfile::FaultScenario
        );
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
    fn help_excludes_retired_wire_selector_option() {
        let help = <crate::Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();
        let retired_option = ["--plan", "wire", "format"].join("-");

        assert!(!help.contains(&retired_option));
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
    fn cli_rejects_removed_mysql_and_reference_arguments() {
        for (flag, value) in [
            ("--mode", "diff"),
            ("--port", "9030"),
            ("--mysql", "mysql"),
            ("--password", "secret"),
            ("--record-from", "target"),
            ("--ref-host", "localhost"),
            ("--ref-port", "9030"),
            ("--ref-user", "root"),
            ("--ref-password", "secret"),
            ("--ref-mysql", "mysql"),
        ] {
            assert!(
                Cli::try_parse_from(["novarocks-sql-test", "--suite", "join", flag, value])
                    .is_err(),
                "{flag}"
            );
        }
        let cli = Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "join",
            "--trino-port",
            "8080",
        ])
        .unwrap();
        assert_eq!(cli.trino_port.as_deref(), Some("8080"));
    }

    #[test]
    fn cli_rejects_retired_wire_selector_option() {
        let retired_option = ["--plan", "wire", "format"].join("-");
        let err = crate::Cli::try_parse_from([
            "novarocks-sql-test",
            "--suite",
            "ssb",
            retired_option.as_str(),
            "proto",
        ])
        .expect_err("runner must reject the retired wire selector option");

        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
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
            fixture_storage: None,
            fixture_writers_settled: Arc::new(AtomicBool::new(true)),
            namespace_catalogs: crate::namespace_guard::CatalogFacts::default(),
            fixture_manifest: super::SuiteManifest::default(),
            fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget::from_environment(
                3600,
            )
            .unwrap(),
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
    fn listing_returns_before_invalid_runtime_configuration() {
        for args in [
            vec![
                "novarocks-sql-test",
                "--list-suites",
                "--config",
                "/no/runtime/config",
            ],
            vec![
                "novarocks-sql-test",
                "--list-suites",
                "--suite",
                "all",
                "--config",
                "/no/runtime/config",
            ],
            vec![
                "novarocks-sql-test",
                "--list-declarations",
                "--feature",
                "limit",
                "--config",
                "/no/runtime/config",
            ],
        ] {
            assert_eq!(super::run_cli(Cli::parse_from(args)).unwrap(), 0);
        }
    }

    #[test]
    fn read_only_preflight_reports_bad_config_and_leaves_requested_output_absent() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("sql-config.toml");
        let results = temp.path().join("results.jsonl");
        std::fs::write(&config, "[broken").unwrap();
        let error = super::run_cli(Cli::parse_from([
            "novarocks-sql-test",
            "--feature",
            "limit",
            "--check-run-inputs",
            "--config",
            config.to_str().unwrap(),
            "--results-file",
            results.to_str().unwrap(),
        ]))
        .unwrap_err();
        assert!(format!("{error:#}").contains("invalid TOML configuration"));
        assert!(!results.exists());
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
    fn functional_selection_uses_qualified_ids_and_retains_paused_reasons() {
        let root = tempfile::tempdir().unwrap();
        for (name, manifest, files) in [
            (
                "active",
                "explicit_only = true\n\
                 [heavy]\nreason = 'cost'\ndetail = 'Explicit fixture'\n\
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
        let declared =
            crate::results_record::declarations(root.path(), &suites, &members, Some(&selection))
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
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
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
    fn mixed_clean_dataset_and_fault_profiles_get_separate_batches() {
        use novarocks_cluster_harness::LaunchProfile::{FaultScenario, Performance};
        let cli = Cli::try_parse_from([
            "runner",
            "--feature",
            "query.recovery",
            "--member",
            "sql-case:tpc-h/q2",
        ])
        .unwrap();
        let root = super::resolve_repo_root().unwrap();
        let configs = super::build_suite_configs(&root).unwrap();
        let members = super::functional_members(&configs).unwrap();
        let selection =
            super::select_features(&cli.feature, &cli.member, &members, &configs).unwrap();
        let suites = selection.cases.keys().cloned().collect::<Vec<_>>();
        let sources =
            crate::fixture_context::selected_sources(&cli, &root, &suites, &configs).unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let selected = crate::fixture_context::filter_selected_sources(
            &cli,
            &sources,
            &configs,
            Some(&selection.cases),
            &meta,
            &marker,
        )
        .unwrap();
        assert_eq!(selected.files["distributed-resilience"].len(), 3);
        assert_eq!(
            selected.files["tpc-h"],
            [configs["tpc-h"].sql_dir.join("q2.sql")]
        );
        assert!(selected.fault_suites.contains("distributed-resilience"));
        let profiles = suites
            .iter()
            .map(|suite| {
                let profile = super::select_cluster_launch_profile(
                    Some(super::automatic_launch_profile(&configs[suite])),
                    selected.fault_suites.contains(suite),
                    false,
                )
                .unwrap();
                (suite.clone(), profile)
            })
            .collect();
        let batches = super::fixture_launch_batches(
            &crate::types::RunnerConfig::default(),
            &suites,
            &suites,
            &profiles,
            |suite| {
                selection.cases[suite].iter().any(|case| {
                    configs[suite]
                        .manifest
                        .catalogs_for_case(case)
                        .any(|purpose| purpose.uses_rest())
                })
            },
            |suite| configs[suite].manifest.prepared_dataset.is_some(),
        )
        .unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].suites, ["distributed-resilience"]);
        assert_eq!(batches[0].profile, FaultScenario);
        assert_eq!(batches[1].suites, ["tpc-h"]);
        assert_eq!(batches[1].profile, Performance);
        let plan = batches[1].record(1, &serde_json::json!({"tpc-h":["q2"]}));
        assert_eq!(plan["members"], serde_json::json!(["sql-case:tpc-h/q2"]));
        assert_eq!(plan["profile"], "performance");
    }

    #[test]
    fn dataset_launch_profile_is_explicit_and_incompatible_selection_fails() {
        let suites =
            crate::config::build_suite_configs(&crate::config::resolve_repo_root().unwrap())
                .unwrap();
        let selected = vec!["ssb".to_string()];
        assert!(
            super::validate_dataset_launch_profile(
                &selected,
                &suites,
                novarocks_cluster_harness::LaunchProfile::FaultScenario
            )
            .is_err()
        );
        assert!(
            super::validate_dataset_launch_profile(
                &selected,
                &suites,
                novarocks_cluster_harness::LaunchProfile::Performance
            )
            .is_ok()
        );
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
            "fe",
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
                "EXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1"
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
        crate::types::QueryExecution {
            shell_result: None,
            result_statements: Vec::new(),
            typed_results: Vec::new(),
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
    fn publication_catalog_fixture_rejects_mixed_suite_selection() {
        let mut config = crate::types::RunnerConfig::default();
        config.values.insert(
            "iceberg_rest_uri".to_string(),
            "http://127.0.0.1:8181".to_string(),
        );
        let result = super::start_publication_catalog_fixture(
            &mut config,
            &[
                "lake-publication".to_string(),
                "iceberg-compatibility".to_string(),
            ],
        );
        let error = match result {
            Ok(_) => {
                panic!("non-publication compatibility suite must not use the publication fixture")
            }
            Err(error) => error,
        };
        assert!(error.to_string().contains("acceptance-only"));
    }

    #[test]
    fn publication_catalog_fixture_requires_a_rest_endpoint() {
        let mut config = crate::types::RunnerConfig::default();
        config
            .values
            .insert("iceberg_rest_uri".to_string(), "".to_string());
        let result = super::start_publication_catalog_fixture(
            &mut config,
            &["lake-publication".to_string()],
        );
        let error = match result {
            Ok(_) => panic!("publication fixture must fail closed without a REST endpoint"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("requires iceberg_rest_uri"));
    }

    #[test]
    fn publication_proxy_overlays_all_sql_aliases_without_rebinding_provider_processes() {
        let directory = tempfile::tempdir().unwrap();
        let env_file = directory.path().join("env.sh");
        std::fs::write(&env_file, "export NOVA_ENV_READY=true\n").unwrap();
        let config_file = directory.path().join("sql-test.toml");
        std::fs::write(
            &config_file,
            format!(
                r#"
[env]
fixture_env_file = {env_file:?}
iceberg_rest_uri = "http://127.0.0.1:38181"
iceberg_rest_warehouse = "s3://warehouse/private/rest"
iceberg_rest_mv_uri = "http://127.0.0.1:38182"
iceberg_rest_mv_warehouse = "s3://warehouse/private/rest-mv"
oss_endpoint = "http://127.0.0.1:38000"
oss_ak = "private-key"
oss_sk = "private-secret"
"#
            ),
        )
        .unwrap();
        let mut config = crate::config::load_runner_config(Some(&config_file)).unwrap();
        let physical = crate::config::FixtureEndpoints::from_runner_config(&config).unwrap();
        let child_environment = physical.project(&mut config);
        let process_environment_before: std::collections::BTreeMap<_, _> = child_environment
            .keys()
            .map(|key| (key, std::env::var_os(key)))
            .collect();
        let proxy = super::start_publication_catalog_fixture(
            &mut config,
            &["lake-publication".to_string()],
        )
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
            PathBuf::from(&child_environment["NOVA_ENV_REST_ENV_FILE"]),
            env_file.canonicalize().unwrap()
        );
    }

    fn test_fixture_budget() -> novarocks_cluster_harness::fixture_run::RunBudget {
        use novarocks_cluster_harness::fixture_run::{FixturePolicy, RunBudget, ScratchIdentity};
        RunBudget::admit(
            FixturePolicy::default(),
            ScratchIdentity::create("s3://novarocks/sql-test").unwrap(),
            600,
            None,
        )
        .unwrap()
    }

    #[test]
    fn selected_rest_catalogs_and_plain_suites_get_separate_batches() {
        let config = crate::types::RunnerConfig::default();
        let suites = ["aggregate", "plain_a", "analytic", "plain_b", "ssb"].map(str::to_owned);
        let batches = super::fixture_launch_batches(
            &config,
            &suites,
            &suites,
            &suites
                .iter()
                .map(|suite| (suite.clone(), Default::default()))
                .collect(),
            |name| matches!(name, "aggregate" | "analytic" | "ssb"),
            |name| name == "ssb",
        )
        .unwrap();
        assert_eq!(batches.len(), 3);
        assert!(batches[2].private_rest);
        assert_eq!(batches[2].suites, ["ssb"]);
        assert!(batches[0].private_rest);
        assert_eq!(batches[0].suites, ["aggregate", "analytic"]);
        assert!(!batches[1].private_rest);
        assert_eq!(batches[1].suites, ["plain_a", "plain_b"]);
    }

    #[test]
    fn mv_positive_and_stock_rest_suites_use_distinct_fixture_batches() {
        let config = crate::types::RunnerConfig::default();
        let suites = [
            "materialized-view",
            "iceberg-rest",
            "mv-rewrite",
            "mv-publication-v11",
            "lake-publication",
        ]
        .map(str::to_owned);
        let batches = super::fixture_launch_batches(
            &config,
            &suites,
            &suites,
            &suites
                .iter()
                .map(|suite| (suite.clone(), Default::default()))
                .collect(),
            |_| true,
            |_| false,
        )
        .unwrap();
        let observed = batches
            .iter()
            .map(|batch| batch.suites.as_slice())
            .collect::<Vec<_>>();
        assert_eq!(
            observed,
            [
                &["materialized-view", "mv-rewrite"][..],
                &["iceberg-rest"][..],
                &["mv-publication-v11"][..],
                &["lake-publication"][..],
            ]
        );
    }

    #[test]
    fn suites_that_want_the_shared_environment_start_no_container() {
        let mut config = crate::types::RunnerConfig::default();
        config.values.insert(
            "iceberg_rest_uri".to_string(),
            "http://127.0.0.1:8181".to_string(),
        );
        let (fixture, control_uri) = super::start_isolated_rest_catalog(
            false,
            &[
                "without_fixture_one".to_string(),
                "without_fixture_two".to_string(),
            ],
            false,
            &test_fixture_budget(),
        )
        .expect("an ordinary selection is not an error");

        assert!(fixture.is_none());
        assert!(control_uri.is_none());
        assert_eq!(
            config.values.get("iceberg_rest_uri").map(String::as_str),
            Some("http://127.0.0.1:8181"),
            "the shared endpoint must survive untouched"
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
                "lake-publication",
                std::slice::from_ref(case),
                fixture,
                ClusterMode::CrossProcess,
                mode,
                convert,
            )
        };
        assert!(validate(&case, Mode::Verify, false, true).is_ok());
        assert!(validate(&case, Mode::Record, true, true).is_ok());
        assert!(validate(&case, Mode::Record, false, true).is_err());
        assert!(validate(&case, Mode::Record, true, false).is_err());
        case.sequential = false;
        assert!(validate(&case, Mode::Record, true, true).is_err());
        case.sequential = true;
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
                PublicationCatalogFaultTiming::AfterFrontendExit,
            ),
            restart_fe_after_step: true,
            ..Default::default()
        });
        case.sequential = true;
        let validate = |case: &SqlCase, cluster, convert| {
            validate_publication_catalog_directives(
                "lnp-3d-mv-accelerator",
                std::slice::from_ref(case),
                true,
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
    fn publication_conversion_service_hold_keeps_actor_retry_and_suite_contract() {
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
            let validate = |case: &SqlCase, suite, convert| {
                validate_publication_catalog_directives(
                    suite,
                    std::slice::from_ref(case),
                    true,
                    ClusterMode::CrossProcess,
                    Mode::Record,
                    convert,
                )
            };
            assert!(validate(&case, "mv-publication-v11", true).is_ok());
            assert!(validate(&case, "mv-publication-v11", false).is_err());
            assert!(validate(&case, "lake-publication", true).is_err());
            case.steps[0].meta.retry_count = Some(2);
            assert!(validate(&case, "mv-publication-v11", true).is_err());
        }
    }
}
