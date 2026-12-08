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

//! Append-only execution facts. Interpretation belongs to the verification consumer.
use crate::suite_manifest::{EnvInput, EnvInputKind};
use crate::types::{SqlCase, SqlStep, SuiteConfig};
use anyhow::{Context, Result};
use novarocks_cluster_harness::role_template_digest;
use novarocks_test_functional_catalog::{InputKind as OwnedInputKind, OwnedInput};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);
pub(crate) fn now() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}
pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(crate) fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path).with_context(|| format!("read input {}", path.display()))?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub(crate) fn optional_hash(path: Option<&Path>) -> Result<Option<String>> {
    path.filter(|p| p.exists()).map(hash_file).transpose()
}
pub(crate) fn environment_for_inputs(inputs: &[EnvInput]) -> Result<Value> {
    let mut env = BTreeMap::new();
    for input in inputs {
        let value = match std::env::var_os(&input.name) {
            None => "unset".to_owned(),
            Some(value) => match input.kind {
                EnvInputKind::Value => digest(value.as_encoded_bytes()),
                EnvInputKind::FileContent => hash_file(Path::new(&value)).with_context(|| {
                    format!("read file-content environment input {}", input.name)
                })?,
            },
        };
        env.insert(input.name.clone(), value);
    }
    Ok(serde_json::to_value(env)?)
}

fn capture_environment_references(
    reference: &regex::bytes::Regex,
    text: &[u8],
    environment: &mut BTreeMap<String, String>,
) {
    for capture in reference.captures_iter(text) {
        let name = std::str::from_utf8(&capture[1]).expect("ASCII environment reference");
        let state = if std::env::var_os(name).is_some() {
            "set"
        } else {
            "unset"
        };
        environment.insert(name.to_owned(), state.to_owned());
    }
}

fn capture_template_environment(
    root: &Path,
    reference: &regex::bytes::Regex,
    environment: &mut BTreeMap<String, String>,
) -> Result<()> {
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory)
            .with_context(|| format!("read role template {}", directory.display()))?
        {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                directories.push(path);
            } else {
                anyhow::ensure!(
                    kind.is_file(),
                    "invalid role template input {}",
                    path.display()
                );
                capture_environment_references(reference, &fs::read(&path)?, environment);
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputKind {
    File,
    RoleTemplate,
}

impl InputKind {
    fn hash(self, path: &Path) -> Result<String> {
        match self {
            Self::File => hash_file(path),
            Self::RoleTemplate => role_template_digest(path),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct TrackedInput {
    kind: InputKind,
    sha256: String,
    batch: u64,
}

pub(crate) struct ResultsWriter {
    path: PathBuf,
    file: Mutex<File>,
    error: Mutex<Option<String>>,
    inputs: Mutex<BTreeMap<PathBuf, TrackedInput>>,
    batch: AtomicU64,
}
impl ResultsWriter {
    pub fn create(root: &Path, explicit: Option<&str>) -> Result<Arc<Self>> {
        let path = explicit.map(PathBuf::from).unwrap_or_else(|| {
            root.join("logs/sql-test-results").join(format!(
                "sql-results-{:020}-{}-{:04}.jsonl",
                now().parse::<u128>().unwrap(),
                std::process::id(),
                SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ))
        });
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let mut builder = fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(parent)?;
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(&path)
            .with_context(|| format!("create SQL results {}", path.display()))?;
        eprintln!("sql results: {}", path.display());
        Ok(Arc::new(Self {
            path,
            file: Mutex::new(file),
            error: Mutex::new(None),
            inputs: Mutex::new(BTreeMap::new()),
            batch: AtomicU64::new(0),
        }))
    }
    pub(crate) fn publication_request_log(&self, batch: usize) -> PathBuf {
        self.path
            .with_extension(format!("batch-{batch}.publication-rest.jsonl"))
    }

    pub fn capture_configuration(
        &self,
        cli: &crate::Cli,
        root: &Path,
        config: &crate::types::RunnerConfig,
    ) -> Result<PathBuf> {
        let mut source_hashes = BTreeMap::new();
        let mut env = BTreeMap::new();
        let reference = regex::bytes::Regex::new(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")?;
        if let Some(path) = &config.path {
            source_hashes.insert("runner", self.track_file(path)?);
            capture_environment_references(&reference, &fs::read(path)?, &mut env);
        }
        if cli.cluster_mode == crate::ClusterMode::CrossProcess && !cli.dry_run {
            let template = crate::cluster::resolve_role_template(root)?;
            source_hashes.insert(
                "harness",
                self.track_input(&template, InputKind::RoleTemplate)?,
            );
            capture_template_environment(&template, &reference, &mut env)?;
        }
        for name in [
            "NOVAROCKS_SQL_TEST_HOST",
            "NOVAROCKS_SQL_TEST_TRINO_PORT",
            "NOVAROCKS_SQL_TEST_USER",
            "NOVAROCKS_SQL_TEST_TIMEOUT",
            "NOVAROCKS_STARTUP_TIMEOUT_SECS",
        ] {
            env.insert(
                name.to_owned(),
                std::env::var_os(name)
                    .map(|v| digest(v.as_encoded_bytes()))
                    .unwrap_or_else(|| "unset".into()),
            );
        }
        let configured_values = config
            .values
            .iter()
            .map(|(k, v)| {
                let name = k.to_ascii_lowercase();
                let private = [
                    "secret",
                    "password",
                    "credential",
                    "access_key",
                    "token",
                    "private_key",
                ]
                .iter()
                .any(|tag| name.contains(tag));
                (
                    k,
                    if private {
                        "redacted".to_owned()
                    } else {
                        digest(v.as_bytes())
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let cluster_values = config
            .cluster
            .iter()
            .map(|(k, v)| (k, digest(v.as_bytes())))
            .collect::<BTreeMap<_, _>>();
        let corpus_path = root.join("tests/sql/correctness/corpus.toml");
        let corpus_session = crate::config::load_corpus_session(root)?;
        source_hashes.insert("corpus_session", self.track_file(&corpus_path)?);
        let value = json!({"schema":1,"source_hashes":source_hashes,"configured_values":configured_values,"cluster_values":cluster_values,"environment":env,
            "client_capabilities":novarocks_test_trino_client::CLIENT_CAPABILITIES,
            "corpus_session":corpus_session,
            "cli":{"host":cli.host,"trino_port":cli.trino_port,"user":cli.user,
                "convert_legacy":cli.convert_legacy,"legacy_variant_offset_seconds":cli.legacy_variant_offset_seconds}});
        let path = self.path.with_extension("effective-config.json");
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&path)?;
        serde_json::to_writer(&mut file, &value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        self.track_file(&path)?;
        Ok(path)
    }
    pub fn track_file(&self, path: &Path) -> Result<String> {
        self.track_input(path, InputKind::File)
    }

    fn track_input(&self, path: &Path, kind: InputKind) -> Result<String> {
        let sha256 = kind.hash(path)?;
        let mut inputs = self.inputs.lock().unwrap();
        let batch = self.batch.load(Ordering::Relaxed);
        if let Some(previous) = inputs.get_mut(path) {
            anyhow::ensure!(
                previous.kind == kind && previous.sha256 == sha256,
                "execution input {} changed before launch",
                path.display()
            );
            if previous.batch != 0 {
                previous.batch = batch;
            }
        } else {
            inputs.insert(
                path.to_path_buf(),
                TrackedInput {
                    kind,
                    sha256: sha256.clone(),
                    batch,
                },
            );
        }
        Ok(sha256)
    }

    fn inputs_stable(&self) -> bool {
        let batch = self.batch.load(Ordering::Relaxed);
        self.inputs.lock().unwrap().iter().all(|(path, tracked)| {
            (tracked.batch != 0 && tracked.batch != batch)
                || tracked
                    .kind
                    .hash(path)
                    .is_ok_and(|value| value == tracked.sha256)
        })
    }
    pub fn select_batch(&self, batch: u64) {
        self.batch.store(batch, Ordering::Relaxed);
    }

    pub fn write(&self, mut record: Value) -> Result<()> {
        let batch = self.batch.load(Ordering::Relaxed);
        if batch != 0 {
            record["batch"] = json!(batch);
        }
        let mut bytes = serde_json::to_vec(&record)?;
        bytes.push(b'\n');
        let mut file = self
            .file
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL results lock poisoned"))?;
        file.write_all(&bytes)?;
        file.flush()?;
        if matches!(
            record["kind"].as_str(),
            Some(
                "suite"
                    | "server"
                    | "fixture"
                    | "batch_start"
                    | "batch_end"
                    | "batch_unstarted"
                    | "end"
            )
        ) {
            file.sync_all()?;
        }
        Ok(())
    }
    /// Workers cannot return an I/O error through a CaseOutcome. Retain it and
    /// fail the invocation before its end record instead of claiming complete evidence.
    pub fn observe(&self, record: Value) {
        if let Err(error) = self.write(record) {
            self.error
                .lock()
                .unwrap()
                .get_or_insert_with(|| format!("{error:#}"));
        }
    }
    pub fn check(&self) -> Result<()> {
        let error = self.error.lock().unwrap().clone();
        anyhow::ensure!(error.is_none(), "SQL results write failed: {error:?}");
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn suite_inputs(suite: &SuiteConfig) -> Result<Value> {
    suite_inputs_for_cases(suite, None)
}

pub(crate) fn suite_inputs_for_cases(
    suite: &SuiteConfig,
    selected: Option<&BTreeSet<String>>,
) -> Result<Value> {
    let manifest_path = suite
        .sql_dir
        .parent()
        .context("suite directory has no parent")?
        .join("suite.toml");
    let mut cases = Vec::new();
    let mut environment_by_member = BTreeMap::new();
    let mut environment_inputs = BTreeMap::<String, EnvInput>::new();
    for source in crate::config::list_sql_files(&suite.sql_dir, &suite.sql_glob)? {
        let id = source
            .file_stem()
            .and_then(|stem| stem.to_str())
            .context("invalid SQL case name")?;
        if selected.is_some_and(|selected| !selected.contains(id)) {
            continue;
        }
        let expected = suite
            .result_dir
            .as_ref()
            .map(|dir| crate::results::case_result_path(dir, id));
        let conditions = suite.manifest.requirements(&manifest_path, id).conditions;
        if let Some(inputs) = conditions.env_inputs {
            for input in &inputs {
                let merged = environment_inputs
                    .entry(input.name.clone())
                    .or_insert_with(|| input.clone());
                anyhow::ensure!(
                    merged == input,
                    "conflicting selected environment declarations for {}",
                    input.name
                );
            }
            environment_by_member.insert(id.to_owned(), inputs);
        }
        let mut member = json!({
            "case": id,
            "source": source,
            "source_sha256": hash_file(&source).ok(),
            "expected": expected,
            "expected_sha256": optional_hash(expected.as_deref())?
        });
        if let Some(session) = conditions.session {
            member["session"] = json!(session);
        }
        cases.push(member);
    }
    let environment_inputs = environment_inputs.into_values().collect::<Vec<_>>();
    let mut facts = json!({
        "manifest_sha256": optional_hash(Some(&manifest_path))?,
        "init_sha256": optional_hash(suite.init_sql.as_deref())?,
        "cleanup_sha256": optional_hash(suite.cleanup_sql.as_deref())?,
        "env": environment_for_inputs(&environment_inputs)?,
        "cases": cases
    });
    if !environment_by_member.is_empty() {
        facts["env_inputs"] = json!(environment_inputs);
        facts["env_inputs_by_member"] = json!(environment_by_member);
    }
    if let Some(cases) = selected {
        facts["input_cases"] = json!(cases);
    }
    let mut value = facts.clone();
    value["inputs_sha256"] = json!(digest(&serde_json::to_vec(&facts)?));
    value["suite"] = json!(suite.name);
    Ok(value)
}

fn owned_input(root: &Path, path: &Path, kind: OwnedInputKind) -> Result<OwnedInput> {
    let path = path
        .strip_prefix(root)
        .with_context(|| {
            format!(
                "SQL test input is outside the repository: {}",
                path.display()
            )
        })?
        .to_str()
        .context("SQL test input path is not UTF-8")?;
    Ok(OwnedInput {
        path: path.to_owned(),
        kind,
    })
}

pub(crate) fn declarations(
    root: &Path,
    suites: &BTreeMap<String, SuiteConfig>,
    members: &crate::suite_manifest::FunctionalMembers<'_>,
    feature_selection: Option<&crate::suite_manifest::FeatureSelection>,
    selected: Option<&crate::fixture_context::SelectedSources>,
    profile: Option<novarocks_cluster_harness::LaunchProfile>,
    meta_re: &regex::Regex,
    marker_re: &regex::Regex,
) -> Result<Value> {
    use crate::run_variant::{default_profile, fixture_by_storage, offline_fixture_label};
    if let Some(selection) = selected {
        let errors = selection.load_errors();
        anyhow::ensure!(
            errors.is_empty(),
            "cannot list SQL members whose conditions could not be resolved\n{}",
            errors.join("\n")
        );
    }
    let mut entries = Vec::new();
    let mut batches = BTreeMap::<_, Vec<_>>::new();
    for suite in suites.values() {
        if selected.is_some_and(|selection| !selection.files.contains_key(&suite.name))
            || feature_selection.is_some_and(|selection| !selection.cases.contains_key(&suite.name))
        {
            continue;
        }
        let suite_dir = suite
            .sql_dir
            .parent()
            .context("SQL suite directory has no parent")?;
        let containers = ["suite.toml", "init.sql", "cleanup.sql"]
            .into_iter()
            .map(|name| owned_input(root, &suite_dir.join(name), OwnedInputKind::Container))
            .collect::<Result<Vec<_>>>()?;
        let sources = if let Some(selection) = selected {
            selection.files[&suite.name].clone()
        } else {
            crate::config::list_sql_files(&suite.sql_dir, &suite.sql_glob)?
        };
        let mut cases = Vec::new();
        for source in sources {
            let case = source
                .file_stem()
                .and_then(|stem| stem.to_str())
                .context("invalid SQL case name")?;
            if feature_selection
                .is_some_and(|selection| !selection.cases[&suite.name].contains(case))
            {
                continue;
            }
            let features = members[suite.name.as_str()]
                .get(case)
                .with_context(|| format!("undeclared SQL case {}/{case}", suite.name))?;
            let expected = suite
                .result_dir
                .as_ref()
                .map(|dir| crate::results::case_result_path(dir, case));
            let mut inputs = vec![owned_input(root, &source, OwnedInputKind::Member)?];
            if let Some(path) = &expected {
                inputs.push(owned_input(root, path, OwnedInputKind::Member)?);
            }
            inputs.extend(containers.iter().cloned());
            let manifest = &suite.manifest;
            let explicit_only = manifest.case_is_explicit(case);
            let mut value = json!({
                "case": case,
                "id": format!("sql-case:{}/{case}", suite.name),
                "source": source,
                "expected": expected,
                "owned_inputs": inputs,
                "features": features,
                "selection_groups": manifest.selection_groups_for_case(case),
                "explicit_only": explicit_only,
                "disabled_reason": manifest.disabled_reason,
                "tier": if explicit_only { "full" } else { "admission" }
            });
            let owned_requirements;
            let requirements = if let Some(selection) = selected {
                &selection.requirements[&suite.name][case]
            } else {
                owned_requirements = crate::fixture_context::case_requirements(
                    suite, case, &source, meta_re, marker_re,
                )
                .with_context(|| format!("resolve SQL member {}/{case}", suite.name))?
                .0;
                &owned_requirements
            };
            value["conditions"] = json!(requirements);
            if selected.is_some() && manifest.disabled_reason.is_none() {
                let key = (
                    suite.name.clone(),
                    crate::launch_profile_name(
                        profile.unwrap_or_else(|| default_profile(requirements)),
                    ),
                    offline_fixture_label(requirements),
                    fixture_by_storage(requirements),
                );
                batches.entry(key).or_default().push(case.to_owned());
            }
            cases.push(value);
        }
        if selected.is_some() && cases.is_empty() {
            continue;
        }
        let declarations = &suite.manifest.conditions;
        let all_explicit =
            !cases.is_empty() && cases.iter().all(|case| case["explicit_only"] == true);
        let mut facts = json!({
            "name": suite.name,
            "cases": cases,
            "functional": suite.manifest.functional,
            "explicit_only": all_explicit,
            "disabled_reason": suite.manifest.disabled_reason,
            "heavy": declarations.heavy,
            "prepared_dataset": declarations.prepared_dataset,
            "tier": if all_explicit { "full" } else { "admission" }
        });
        if let Some(inputs) = &declarations.reference_inputs {
            facts["reference_inputs"] = json!(inputs);
        }
        if let Some(session) = &declarations.session {
            facts["session"] = json!(session);
        }
        if let Some(inputs) = &declarations.env_inputs {
            facts["env_inputs"] = json!(inputs);
        }
        entries.push(facts);
    }
    let mut result = json!({"schema":1,"suites":entries});
    if let Some(feature_selection) = feature_selection {
        result["selection"] = json!(feature_selection.report);
    }
    if let Some(selection) = selected {
        result["batch_requirements"] = json!(
            batches
                .into_iter()
                .map(|((suite, profile, fixture, storage), cases)| json!({
                    "suite": suite, "profile": profile, "fixture": fixture,
                    "cases": cases, "fixture_by_storage": storage,
                }))
                .collect::<Vec<_>>()
        );
        if entries.is_empty() && !selection.files.is_empty() {
            result["empty_reason"] = json!(selection.empty_reason());
        }
    }
    Ok(result)
}

/// Every requirement comes from the parsed native case, independent of CLI policy.
pub(crate) fn required(step: &SqlStep) -> Vec<&'static str> {
    let m = &step.meta;
    let mut kinds = Vec::new();
    if m.has_error_expectation() {
        kinds.push("expected_error");
    }
    if m.expect_update_count.is_some() {
        kinds.push("update_count");
    }
    for scope in [
        crate::statement_stats_directive::StatementStatsScope::Query,
        crate::statement_stats_directive::StatementStatsScope::Stage,
    ] {
        if m.statement_stats
            .iter()
            .any(|directive| directive.scope == scope)
        {
            kinds.push(scope.directive_name());
        }
    }
    if !m.statement_detail.is_empty() {
        kinds.push(crate::statement_detail_directive::StatementDetailDirective::NAME);
    }
    if !m.has_error_expectation() && crate::results::step_requires_recorded_result(step) {
        kinds.push("result_set");
    }
    if !m.explain_contains.is_empty() {
        kinds.push("explain_contains");
    }
    if !m.explain_not_contains.is_empty() {
        kinds.push("explain_not_contains");
    }
    if m.has_be_log_directives() {
        kinds.push("be_log");
    }
    if m.query_lifecycle_structured_assertion.is_some() {
        kinds.push("runtime_lifecycle");
    }
    if !m.result_contains.is_empty()
        || !m.result_not_contains.is_empty()
        || !m.result_contains_any.is_empty()
        || m.query_stats_contract.is_some()
        || m.result_rows_count.is_some()
        || !m.result_rows_expect.is_empty()
    {
        kinds.push("text_assertions");
    }
    if m.imv_equivalence_check.is_some() {
        kinds.push("imv_equivalence");
    }
    if m.imv_stateless_rebuild.is_some() {
        kinds.push("imv_stateless_rebuild");
    }
    if m.mv_rest_document_graph.is_some() {
        kinds.push("mv_rest_document_graph");
    }
    if m.iceberg_orphan_fixture_absent {
        kinds.push("iceberg_orphan_absent");
    }
    if m.iceberg_view_fixture.is_some() {
        kinds.push("iceberg_view_fixture");
    }
    if m.iceberg_view_fixture_unchanged.is_some() {
        kinds.push("iceberg_view_fixture_unchanged");
    }
    kinds
}

#[derive(Default)]
pub(crate) struct CaseEvidence {
    pub schedule: Option<crate::case_schedule::ScheduleEvidence>,
    pub artifacts: Vec<PathBuf>,
    pub diagnostics: Vec<Value>,
    pub executed: Vec<Value>,
    pub failure: Option<Value>,
    statement: Option<usize>,
    candidate_failure: Option<Value>,
    cleanup_step: bool,
}
impl CaseEvidence {
    pub fn begin_step(&mut self, statement: usize, previous_failed: bool) {
        if previous_failed {
            self.freeze_failure();
        }
        self.statement = Some(statement);
        self.candidate_failure = None;
        self.cleanup_step = false;
    }
    pub fn begin_attempt(&mut self) {
        // Only the last unresolved retry can describe this statement's failure.
        self.candidate_failure = None;
    }
    pub fn mark_cleanup_step(&mut self) {
        self.cleanup_step = true;
    }
    pub fn record_failure(&mut self, mut failure: Value) {
        if self.cleanup_step {
            failure["class"] = json!("error");
            failure["cleanup"] = json!(true);
        }
        if failure["class"] == "error_code" && failure["error_code"].is_null() {
            failure["class"] = json!("error");
        }
        self.candidate_failure = Some(failure);
    }
    fn append_failure(&mut self, additional: Value) {
        self.failure = Some(match self.failure.take() {
            None => additional,
            Some(mut primary) if primary.get("additional_failures").is_some() => {
                primary["additional_failures"]
                    .as_array_mut()
                    .expect("failure diagnostics array")
                    .push(additional);
                primary
            }
            Some(primary) => json!({
                "class":"error", "error_code":null, "statement_index":null,
                "actual_digest":null, "primary_failure":primary,
                "additional_failures":[additional]
            }),
        });
    }
    fn freeze_failure(&mut self) {
        if let Some(candidate) = self.candidate_failure.take() {
            self.append_failure(candidate);
        } else if self.failure.is_none() {
            self.failure = Some(json!({"class":"error","error_code":null,
                "statement_index":self.statement,"actual_digest":null}));
        }
    }
    fn record_distinct_failure(&mut self, statement: Option<usize>, error: String, cleanup: bool) {
        // Preserve unresolved statement facts before recording a distinct failure.
        if self.candidate_failure.is_some() {
            self.freeze_failure();
        }
        let mut failure = json!({"class":"error", "error_code":null,
            "statement_index":statement,"actual_digest":null,"error":error});
        if cleanup {
            failure["cleanup"] = json!(true);
        }
        self.append_failure(failure);
    }
    pub fn record_independent_failure(&mut self, statement: Option<usize>, error: String) {
        self.record_distinct_failure(statement, error, false);
    }
    pub fn record_case_cleanup_failure(&mut self, statement: Option<usize>, error: String) {
        self.record_distinct_failure(statement, error, true);
    }
    pub fn finish_execution(&mut self, failed: bool) {
        if failed {
            self.freeze_failure();
        }
        self.statement = None;
        self.candidate_failure = None;
    }
    pub fn finish_case(&mut self, failed: bool) {
        // A session/database cleanup failure after successful statements is a
        // case failure, not an error from the last successful SQL statement.
        if failed {
            self.freeze_failure();
        }
    }
    pub fn record_expected_error_log(&mut self, step: &SqlStep, matched: bool, passed: bool) {
        // The expected-error helper returns before checking logs when the
        // query did not match its required error.
        if matched && step.meta.has_be_log_directives() {
            self.record(step, "be_log", passed, json!({}));
        }
    }
    pub fn record(&mut self, step: &SqlStep, kind: &str, passed: bool, policy: Value) {
        // Retry loops record the last observation for each required oracle.
        self.executed
            .retain(|v| !(v["step"] == step.query_number && v["kind"] == kind));
        self.executed.push(json!({"step":step.query_number,"kind":kind,"outcome":if passed {"pass"} else {"fail"},"policy":policy}));
    }
    pub fn oracle(&self, case: &SqlCase, expected: Option<&Path>) -> Value {
        let required = case
            .steps
            .iter()
            .flat_map(|step| {
                required(step)
                    .into_iter()
                    .map(move |kind| json!({"step":step.query_number,"kind":kind}))
            })
            .collect::<Vec<_>>();
        json!({"required":required,"executed":self.executed,"expected_source":expected})
    }
}

pub(crate) struct SuiteRecorder {
    pub writer: Arc<ResultsWriter>,
    pub config: SuiteConfig,
    pub lifecycle: String,
    pub start: Value,
    seen: Mutex<std::collections::BTreeSet<String>>,
}
impl SuiteRecorder {
    pub fn new(writer: Arc<ResultsWriter>, config: SuiteConfig, start: Value) -> Self {
        Self {
            writer,
            config,
            start,
            lifecycle: format!("{}-{}", now(), SEQUENCE.fetch_add(1, Ordering::Relaxed)),
            seen: Mutex::new(Default::default()),
        }
    }
    pub fn case(
        &self,
        case: &SqlCase,
        outcome: &crate::CaseOutcome,
        evidence: &CaseEvidence,
        reason: Option<&str>,
    ) {
        let expected = self
            .config
            .result_dir
            .as_ref()
            .map(|dir| crate::results::case_result_path(dir, &case.case_id));
        self.write_case(
            outcome,
            {
                let mut oracle = evidence.oracle(case, expected.as_deref());
                oracle["artifacts"] = json!(evidence.artifacts);
                oracle
            },
            evidence.failure.clone(),
            &evidence.diagnostics,
            reason,
            evidence.schedule.as_ref(),
        );
    }
    fn write_case(
        &self,
        outcome: &crate::CaseOutcome,
        oracle: Value,
        failure: Option<Value>,
        diagnostics: &[Value],
        reason: Option<&str>,
        schedule: Option<&crate::case_schedule::ScheduleEvidence>,
    ) {
        if !self.seen.lock().unwrap().insert(outcome.case_id.clone()) {
            return;
        }
        let artifacts = oracle
            .get("artifacts")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let (status, reason) = match outcome.status {
            crate::CaseStatus::Pass => ("pass", reason),
            crate::CaseStatus::Fail => ("fail", reason),
            crate::CaseStatus::Skipped => ("not_run", reason.or(Some("aborted"))),
        };
        let failure = if status == "fail" {
            Some(failure.unwrap_or_else(|| json!({"class":"error", "error_code":null,"statement_index":null,"actual_digest":null})))
        } else {
            None
        };
        self.writer.observe(json!({"kind":"case","suite":self.config.name,"case":outcome.case_id,
            "lifecycle_id":self.lifecycle,"status":status,"reason":reason,"elapsed_ms":outcome.elapsed.as_millis(),
            "oracle":oracle,"failure":failure,"artifacts":artifacts,"diagnostics":diagnostics,"schedule":schedule}));
    }
    pub fn load_failure(&self, failure: &crate::CaseLoadFailure) {
        let outcome = crate::CaseOutcome {
            case_id: failure.case_id.clone(),
            status: crate::CaseStatus::Fail,
            elapsed: Default::default(),
            log: String::new(),
        };
        self.write_case(&outcome,json!({"required":[],"executed":[],"expected_source":null}),Some(json!({"class":"load","error_code":null,"statement_index":null,"actual_digest":null,"error":failure.error})),&[],Some("load_failed"),None);
    }
    pub fn init_failed(&self, cases: &[SqlCase]) {
        for case in cases {
            let outcome = crate::CaseOutcome {
                case_id: case.case_id.clone(),
                status: crate::CaseStatus::Fail,
                elapsed: Default::default(),
                log: String::new(),
            };
            let expected = self
                .config
                .result_dir
                .as_ref()
                .map(|dir| crate::results::case_result_path(dir, &case.case_id));
            self.write_case(
                &outcome,
                CaseEvidence::default().oracle(case, expected.as_deref()),
                None,
                &[],
                Some("suite_init_failed"),
                None,
            );
        }
    }
    pub fn finish(
        &self,
        ps: &crate::PreparedSuite,
        outcome: &crate::SuiteOutcome,
        aborted: bool,
        init_errors: &[String],
    ) {
        for item in &outcome.outcomes {
            if let Some(load) = ps.load_failures.iter().find(|f| f.case_id == item.case_id) {
                self.write_case(item,json!({"required":[],"executed":[],"expected_source":null}),Some(json!({"class":"load","error_code":null,"statement_index":null,"actual_digest":null,"error":load.error})),&[],Some("load_failed"),None);
            } else if let Some(case) = ps.cases.iter().find(|c| c.case_id == item.case_id) {
                let expected = self
                    .config
                    .result_dir
                    .as_ref()
                    .map(|dir| crate::results::case_result_path(dir, &case.case_id));
                self.write_case(
                    item,
                    CaseEvidence::default().oracle(case, expected.as_deref()),
                    None,
                    &[],
                    (!init_errors.is_empty()).then_some("suite_init_failed"),
                    None,
                );
            }
        }
        let end = self
            .start
            .get("input_cases")
            .cloned()
            .map(serde_json::from_value::<BTreeSet<String>>)
            .transpose()
            .map_err(anyhow::Error::from)
            .and_then(|selected| suite_inputs_for_cases(&self.config, selected.as_ref()));
        let (end_hash, stable) = match end {
            Ok(ref end) => (
                end["inputs_sha256"].clone(),
                end["inputs_sha256"] == self.start["inputs_sha256"] && self.writer.inputs_stable(),
            ),
            Err(_) => (Value::Null, false),
        };
        let init_status = if outcome.work_deadline_before_start {
            "not_run"
        } else if init_errors.is_empty() {
            "ok"
        } else {
            "failed"
        };
        let mut record = json!({"kind":"suite","suite":self.config.name,"lifecycle_id":self.lifecycle,
            "executed_cases":outcome.outcomes.iter().filter(|o| init_errors.is_empty() && o.status != crate::CaseStatus::Skipped).map(|o|o.case_id.clone()).collect::<Vec<_>>(),
            "inputs_end_sha256":end_hash,"inputs_stable":stable,
            "init":{"status":init_status,"error":if init_errors.is_empty(){Value::Null}else{json!(init_errors.join("; "))}},
            "cleanup":{"status":if outcome.cleanup_errors.is_empty(){"ok"}else{"failed"},"errors":outcome.cleanup_errors},"aborted":aborted});
        if let Some(reference) = self.start.get("reference") {
            record["reference"] = reference.clone();
        }
        self.writer.observe(record);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tracked_inputs_follow_the_lifetime_of_their_batch() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("results.jsonl");
        let writer = ResultsWriter::create(dir.path(), output.to_str()).unwrap();
        let shared = dir.path().join("shared.conf");
        let private = dir.path().join("private.conf");
        fs::write(&shared, "shared").unwrap();
        fs::write(&private, "private").unwrap();
        writer.track_file(&shared).unwrap();
        writer.select_batch(1);
        writer.track_file(&private).unwrap();
        assert!(writer.inputs_stable());
        fs::remove_file(&private).unwrap();
        assert!(!writer.inputs_stable());
        writer.select_batch(2);
        assert!(writer.inputs_stable());
        fs::write(&shared, "changed").unwrap();
        assert!(!writer.inputs_stable());
    }

    #[test]
    fn writer_is_exclusive_and_parallel_lines_are_complete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("results.jsonl");
        let writer = ResultsWriter::create(dir.path(), path.to_str()).unwrap();
        assert!(ResultsWriter::create(dir.path(), path.to_str()).is_err());
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let w = &writer;
                scope.spawn(move || {
                    for n in 0..40 {
                        w.write(json!({"kind":"case","worker":worker,"n":n}))
                            .unwrap();
                    }
                });
            }
        });
        writer
            .write(json!({"kind":"end","completed":true}))
            .unwrap();
        let text = fs::read_to_string(path).unwrap();
        assert!(text.ends_with('\n'));
        let rows = text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 321);
        assert_eq!(rows.last().unwrap()["kind"], "end");
    }
    #[test]
    fn pure_error_and_explain_assertions_do_not_require_result_sets() {
        let mut step = SqlStep {
            query_number: 1,
            sql: "SELECT missing".into(),
            meta: Default::default(),
        };
        step.meta.expect_error_code = Some("NR-1".into());
        assert_eq!(required(&step), vec!["expected_error"]);
        step.meta.expect_error_code = None;
        step.meta.expect_error = Some("missing".into());
        assert_eq!(required(&step), vec!["expected_error"]);
        step.meta.expect_error = None;
        step.meta.skip_result_check = true;
        step.meta.explain_contains.push("Scan".into());
        assert_eq!(required(&step), vec!["explain_contains"]);
    }
    #[test]
    fn unresolved_final_retry_supplies_the_failure_feature() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(7, false);
        evidence.begin_attempt();
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-RETRY","statement_index":7}),
        );
        evidence.begin_attempt();
        evidence.record_failure(json!({"class":"mismatch","error_code":null,"statement_index":7,"actual_digest":"final-result"}));
        evidence.finish_execution(true);
        evidence.finish_case(true);
        assert_eq!(evidence.failure.as_ref().unwrap()["class"], "mismatch");
        assert_eq!(
            evidence.failure.as_ref().unwrap()["actual_digest"],
            "final-result"
        );
    }
    #[test]
    fn successful_retry_followed_by_case_cleanup_failure_has_no_statement_feature() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(3, false);
        evidence.begin_attempt();
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-RETRY","statement_index":3}),
        );
        evidence.begin_attempt();
        evidence.finish_execution(false);
        evidence.finish_case(true);
        let failure = evidence.failure.unwrap();
        assert_eq!(failure["class"], "error");
        assert_eq!(failure["error_code"], Value::Null);
        assert_eq!(failure["statement_index"], Value::Null);
    }
    #[test]
    fn an_error_without_a_code_cannot_publish_an_error_code_feature() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(2, false);
        evidence.begin_attempt();
        evidence
            .record_failure(json!({"class":"error_code","error_code":null,"statement_index":2}));
        evidence.finish_execution(true);
        assert_eq!(evidence.failure.unwrap()["class"], "error");
    }
    #[test]
    fn independent_failure_keeps_both_facts_and_cannot_match_the_first_known_code() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}),
        );
        evidence.begin_step(2, true);
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-NEW","statement_index":2}),
        );
        evidence.finish_execution(true);
        evidence.finish_case(true);
        let failure = evidence.failure.unwrap();
        assert_eq!(failure["class"], "error");
        assert_eq!(failure["error_code"], Value::Null);
        assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
        assert_eq!(failure["additional_failures"].as_array().unwrap().len(), 1);
        assert_eq!(failure["additional_failures"][0]["error_code"], "NR-NEW");
    }
    #[test]
    fn case_cleanup_records_the_actual_error_after_a_known_primary_and_pending_failure() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}),
        );
        evidence.begin_step(2, true);
        evidence.record_failure(
            json!({"class":"mismatch","statement_index":2,"actual_digest":"changed"}),
        );
        evidence.record_case_cleanup_failure(None, "session close failed".into());
        evidence.finish_execution(true);
        evidence.finish_case(true);
        let failure = evidence.failure.unwrap();
        assert_eq!(failure["class"], "error");
        assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
        let additional = failure["additional_failures"].as_array().unwrap();
        assert_eq!(additional.len(), 2);
        assert_eq!(additional[0]["actual_digest"], "changed");
        assert_eq!(additional[1]["error"], "session close failed");
        assert_eq!(additional[1]["cleanup"], true);
        assert_eq!(additional[1]["statement_index"], Value::Null);
    }
    #[test]
    fn independent_control_failure_preserves_primary_without_a_cleanup_label() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}),
        );
        evidence.record_independent_failure(Some(1), "control installation failed".into());
        evidence.record_case_cleanup_failure(None, "session close failed".into());
        evidence.finish_execution(true);
        evidence.finish_case(true);
        let failure = evidence.failure.unwrap();
        assert_eq!(failure["class"], "error");
        assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
        let additional = failure["additional_failures"].as_array().unwrap();
        assert_eq!(additional.len(), 2);
        assert_eq!(additional[0]["class"], "error");
        assert_eq!(additional[0]["error"], "control installation failed");
        assert_eq!(additional[0]["statement_index"], 1);
        assert!(additional[0].get("cleanup").is_none());
        assert_eq!(additional[1]["error"], "session close failed");
        assert_eq!(additional[1]["cleanup"], true);
    }
    #[test]
    fn cleanup_marker_is_per_step_and_cleanup_only_codes_are_diagnostic() {
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.mark_cleanup_step();
        evidence.record_failure(json!({"class":"error_code","error_code":"NR-CLEANUP"}));
        evidence.finish_execution(true);
        assert_eq!(evidence.failure.as_ref().unwrap()["class"], "error");
        assert_eq!(
            evidence.failure.as_ref().unwrap()["error_code"],
            "NR-CLEANUP"
        );
        evidence.begin_step(2, false);
        evidence.record_failure(json!({"class":"error_code","error_code":"NR-LATER"}));
        assert_eq!(
            evidence.candidate_failure.as_ref().unwrap()["class"],
            "error_code"
        );
    }
    #[test]
    fn expected_error_log_records_only_executed_checks_and_keeps_the_last_result() {
        let step = SqlStep {
            query_number: 1,
            sql: "select rejected".into(),
            meta: crate::types::QueryMeta {
                expect_error: Some("planned rejection".into()),
                be_log_contains: vec!["boundary".into()],
                ..Default::default()
            },
        };
        let mut evidence = CaseEvidence::default();
        evidence.record_expected_error_log(&step, false, false);
        assert!(evidence.executed.is_empty());
        evidence.record_expected_error_log(&step, true, true);
        evidence.record_expected_error_log(&step, true, false);
        assert_eq!(evidence.executed.len(), 1);
        assert_eq!(evidence.executed[0]["kind"], "be_log");
        assert_eq!(evidence.executed[0]["outcome"], "fail");
    }
    #[test]
    fn session_statement_digests_distinguish_contents() {
        assert_ne!(digest(b"SET a=1"), digest(b"SET a=2"));
    }
}

fn execution_platform() -> Result<Value> {
    let uname = |flag: &str| -> Result<String> {
        let output = std::process::Command::new("uname").arg(flag).output()?;
        anyhow::ensure!(
            output.status.success(),
            "platform observation failed: uname {flag}"
        );
        let value = String::from_utf8(output.stdout)?.trim().to_owned();
        anyhow::ensure!(
            !value.is_empty(),
            "platform observation was empty: uname {flag}"
        );
        Ok(value)
    };
    Ok(json!({"system":uname("-s")?,"machine":uname("-m")?,"release":uname("-r")?}))
}

fn verification_run() -> Result<Option<Value>> {
    let read = |name| match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(Some(value)),
        Ok(_) => anyhow::bail!("verification binding field {name} is empty"),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    };
    // A SQL runner started by a test can inherit the containing run and
    // attempt, while the invocation ID comes from its direct CI owner.
    let Some(invocation_id) = read("NOVA_VERIFY_INVOCATION_ID")? else {
        return Ok(None);
    };
    match (read("NOVA_VERIFY_RUN_ID")?, read("NOVA_VERIFY_ATTEMPT_ID")?) {
        (Some(run_id), Some(attempt_id)) => Ok(Some(json!({
            "run_id": run_id,
            "attempt_id": attempt_id,
            "invocation_id": invocation_id,
        }))),
        _ => anyhow::bail!("verification run, attempt and invocation binding must be complete"),
    }
}

pub(crate) fn run_record(
    cli: &crate::Cli,
    root: &Path,
    config: Option<&Path>,
    suites: &[String],
    fixture_root: Option<&Path>,
) -> Result<Value> {
    let git = |args: &[&str]| -> Result<String> {
        let result = std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()?;
        anyhow::ensure!(result.status.success(), "git source observation failed");
        Ok(String::from_utf8(result.stdout)?.trim().to_owned())
    };
    let runner = std::env::current_exe()?;
    let binary = if cli.cluster_mode == crate::ClusterMode::AllInOne || cli.dry_run {
        None
    } else {
        Some(crate::cluster::discover_novarocks_binary(root)?)
    };
    Ok(
        json!({"kind":"run","schema":2,"attempt_id":format!("sql-{}-{}",now(),std::process::id()),"started_at":now(),
        "verification_run":verification_run()?,
        "source":{"commit":git(&["rev-parse","HEAD"])?,"dirty":!git(&["status","--porcelain","--untracked-files=all"])?.is_empty()},
        "platform":execution_platform()?,
        "runner":{"path":runner},
        "server":{"path":binary,"launched":if binary.is_none(){"external"}else{"novarocks-bin"}},
        "config":{"path":config,"sha256":optional_hash(config)?},"fixture_root":fixture_root,
        "topology":{"cluster_mode":match cli.cluster_mode {crate::ClusterMode::AllInOne=>"all-in-one",crate::ClusterMode::CrossProcess=>"cross-process"},"cluster_size":cli.cluster_size.unwrap_or(1),"launch_profile":match cli.cluster_launch_profile.unwrap_or(novarocks_cluster_harness::LaunchProfile::FaultScenario){novarocks_cluster_harness::LaunchProfile::FaultScenario=>"fault-scenario",novarocks_cluster_harness::LaunchProfile::Performance=>"performance"}},
        "mode":crate::mode_name(cli.mode),
        "convert_legacy":cli.convert_legacy,
        "legacy_variant_offset_seconds":cli.legacy_variant_offset_seconds,
        "client_capabilities":novarocks_test_trino_client::CLIENT_CAPABILITIES,
        "corpus_session":crate::config::load_corpus_session(root)?,
        "verification":{"verify_enabled":!cli.no_verify,"update_expected":cli.update_expected,"float_epsilon":cli.float_epsilon,
            "order_sensitive_default":cli.order_sensitive_default,"rewrite_explain_contains_as_not_contains":cli.rewrite_explain_contains_as_not_contains,
            "target_session_sql":cli.target_session_sql.iter().map(|sql|json!({"sha256":digest(sql.as_bytes())})).collect::<Vec<_>>(),"dry_run":cli.dry_run,"query_timeout_secs":cli.query_timeout},
        "selection":{"suites":suites,"group":cli.selection_group,"only":cli.only.as_deref().unwrap_or("").split(',').filter(|s|!s.is_empty()).collect::<Vec<_>>(),"skip":cli.skip.as_deref().unwrap_or("").split(',').filter(|s|!s.is_empty()).collect::<Vec<_>>(),"sql_glob":cli.sql_glob,"limit":cli.limit,"fail_fast":cli.fail_fast,"jobs":cli.jobs}}),
    )
}

pub(crate) fn fixture_start<T>(
    writer: &ResultsWriter,
    root: Option<&Path>,
    before: &novarocks_cluster_harness::resource_registration::RegistrationSnapshot,
    start: impl FnOnce() -> Result<T>,
) -> Result<T> {
    match start() {
        Ok(fixture) => Ok(fixture),
        Err(error) => {
            let resources = match root {
                Some(root) => novarocks_cluster_harness::resource_registration::collect(
                    root,
                    before,
                    std::process::id(),
                )?,
                None => Vec::new(),
            };
            writer.write(json!({"kind":"fixture","start":"failed","error":format!("{error:#}"),"shutdown":{"status":"not_called","errors":[]},"resources":resources}))?;
            Err(error)
        }
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use crate::types::*;
    use crate::{CaseStatus, PreparedSuite, SuiteRunContext};
    use std::sync::atomic::AtomicBool;
    struct NoServer;
    impl crate::cluster::TestClusterOwner for NoServer {
        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
    }
    fn prepared(root: &Path) -> (PreparedSuite, Arc<ResultsWriter>) {
        let sql_dir = root.join("sql");
        let result_dir = root.join("result");
        fs::create_dir(&sql_dir).unwrap();
        fs::create_dir(&result_dir).unwrap();
        fs::write(sql_dir.join("one.sql"), "select 1;").unwrap();
        fs::write(
            result_dir.join("one.result"),
            "-- query 1\n-- types\tbigint\nid\n1\n",
        )
        .unwrap();
        let writer = ResultsWriter::create(root, root.join("results.jsonl").to_str()).unwrap();
        let config = SuiteConfig {
            name: "unit".into(),
            sql_dir: sql_dir.clone(),
            result_dir: Some(result_dir.clone()),
            sql_glob: "*.sql".into(),
            default_catalog: "default_catalog".into(),
            auto_case_db: false,
            verify_default: true,
            init_sql: None,
            cleanup_sql: None,
            manifest: Default::default(),
        };
        let fact = suite_inputs(&config).unwrap();
        let recorder = Arc::new(SuiteRecorder::new(Arc::clone(&writer), config, fact));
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
                root: root.join("failures"),
                lane: "correctness".into(),
                suites: vec!["unit".into()],
            },
        ));
        let ctx = SuiteRunContext {
            case_input: None,
            reference: Default::default(),
            fixture_storage: None,
            fixture_writers_settled: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            namespace_catalogs: crate::namespace_guard::CatalogFacts::default(),
            fixture_manifest: crate::suite_manifest::SuiteManifest::default(),
            fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget::from_environment(
                3600,
            )
            .unwrap(),
            suite_name: "unit".into(),
            controls: None,
            mode: crate::Mode::Verify,
            convert_legacy: false,
            legacy_variant_offset_seconds: None,
            target_conn_base: conn.clone(),
            target_admin_conn: conn.clone(),
            result_dir: Some(result_dir),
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
            target_session_sql: vec![],
            rewrite_explain_contains_as_not_contains: vec![],
            fail_fast: false,
            cluster_owner: Arc::new(Mutex::new(Box::new(NoServer))),
            failure_artifacts: artifacts,
            publication_catalog_control: None,
            private_mv_rest_uri: None,
            publication_service_control: None,
            results: Some(recorder),
        };
        let case = SqlCase {
            expected_variables: Default::default(),
            namespace_rewrites: Default::default(),
            auto_db: String::new(),
            source_file: sql_dir.join("one.sql"),
            case_id: "one".into(),
            steps: vec![SqlStep {
                query_number: 1,
                sql: "select 1".into(),
                meta: Default::default(),
            }],
            case_dbs: vec![],
            sequential: false,
        };
        (
            PreparedSuite {
                ctx,
                case_defaults: Default::default(),
                case_references: Default::default(),
                cases: vec![case],
                load_failures: vec![],
                init_hook: None,
                cleanup_hook: None,
            },
            writer,
        )
    }
    #[test]
    fn normal_and_failed_suite_settlements_retain_the_bound_reference() {
        for failed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (mut ps, _) = prepared(dir.path());
            let reference = json!({"trino_image":{"alias":"reference","image_id":"sha256:original","version":"declared-version"}});
            Arc::get_mut(ps.ctx.results.as_mut().unwrap())
                .unwrap()
                .start["reference"] = reference.clone();
            let outcome = crate::SuiteOutcome {
                suite_name: "unit".into(),
                total: 0,
                outcomes: vec![],
                cleanup_errors: if failed {
                    vec!["original cleanup failure".into()]
                } else {
                    vec![]
                },
                wall_time: Default::default(),
                work_deadline_before_start: false,
            };
            ps.ctx
                .results
                .as_ref()
                .unwrap()
                .finish(&ps, &outcome, false, &[]);
            let record = &rows(dir.path())[0];
            assert_eq!(record["kind"], "suite");
            assert_eq!(record["reference"], reference);
            assert_eq!(
                record["cleanup"]["status"],
                if failed { "failed" } else { "ok" }
            );
        }
    }

    #[test]
    fn case_diagnostics_are_retained_outside_correctness_oracles() {
        let dir = tempfile::tempdir().unwrap();
        let (prepared, _) = prepared(dir.path());
        let case = &prepared.cases[0];
        let mut evidence = CaseEvidence::default();
        evidence.record(&case.steps[0], "result_set", true, json!({}));
        evidence.diagnostics.push(json!({
            "step":1,
            "kind":"publication_kill_query_diagnostic",
            "retained":true,
            "details":{"original_query_ok":false,"authorized_as_complete_R_old_input":false}
        }));
        prepared.ctx.results.as_ref().unwrap().case(
            case,
            &crate::CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Pass,
                elapsed: Default::default(),
                log: String::new(),
            },
            &evidence,
            None,
        );
        let record = &rows(dir.path())[0];
        assert_eq!(record["status"], "pass");
        assert_eq!(record["failure"], Value::Null);
        assert_eq!(record["diagnostics"], json!(evidence.diagnostics));
        assert_eq!(record["oracle"]["executed"], json!(evidence.executed));
        assert_eq!(record["oracle"]["executed"].as_array().unwrap().len(), 1);
        assert_eq!(record["oracle"]["executed"][0]["kind"], "result_set");
    }

    #[test]
    fn declared_session_defaults_are_explicit_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let (prepared, _) = prepared(dir.path());
        let mut suite = prepared.ctx.results.as_ref().unwrap().config.clone();
        let absent = suite_inputs(&suite).unwrap();
        assert!(absent["cases"][0].get("session").is_none());
        suite.manifest.conditions.session = Some(crate::suite_manifest::SuiteSessionDefaults {
            pipeline_dop: Some(5),
        });
        let five = suite_inputs(&suite).unwrap();
        assert_eq!(five["cases"][0]["session"]["pipeline_dop"], 5);
        assert_ne!(absent["inputs_sha256"], five["inputs_sha256"]);
        suite.manifest.conditions.session = Some(crate::suite_manifest::SuiteSessionDefaults {
            pipeline_dop: Some(6),
        });
        let six = suite_inputs(&suite).unwrap();
        assert_ne!(five["inputs_sha256"], six["inputs_sha256"]);
        assert_eq!(five["manifest_sha256"], six["manifest_sha256"]);
    }

    #[test]
    fn declarations_keep_static_suite_facts_and_own_missing_logical_paths() {
        let dir = tempfile::tempdir().unwrap();
        let corpus = dir.path().join("tests/sql/correctness");
        for (name, metadata) in [
            ("regular", ""),
            (
                "heavy",
                "[conditions]\nexplicit_only = true\nprepared_dataset = { dataset = 'ssb', scale = '1' }\nheavy = { reason = 'dataset', detail = 'Prepared input' }\nenv_inputs = []\n",
            ),
            ("paused", "disabled_reason = 'Temporarily paused'\n"),
        ] {
            let path = corpus.join(name);
            fs::create_dir_all(path.join("sql")).unwrap();
            fs::write(path.join("sql/one.sql"), "SELECT 1;").unwrap();
            fs::write(
                path.join("suite.toml"),
                format!("{metadata}[functional]\nprimary = 'limit'\n"),
            )
            .unwrap();
        }
        let suites = crate::config::build_suite_configs(dir.path()).unwrap();
        let members = crate::suite_manifest::functional_members(&suites).unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let declared = declarations(
            dir.path(),
            &suites,
            &members,
            None,
            None,
            None,
            &meta,
            &marker,
        )
        .unwrap();
        assert!(declared.get("selection").is_none());
        assert_eq!(declared["suites"].as_array().unwrap().len(), suites.len());
        for entry in declared["suites"].as_array().unwrap() {
            let name = entry["name"].as_str().unwrap();
            let manifest = &suites[name].manifest;
            assert_eq!(
                entry["explicit_only"],
                json!(manifest.case_is_explicit("one"))
            );
            assert_eq!(entry["heavy"], json!(manifest.conditions.heavy));
            assert_eq!(
                entry["prepared_dataset"],
                json!(manifest.conditions.prepared_dataset)
            );
            assert_eq!(entry["disabled_reason"], json!(manifest.disabled_reason));
            assert_eq!(
                entry.get("env_inputs"),
                manifest
                    .conditions
                    .env_inputs
                    .as_ref()
                    .map(|_| &entry["env_inputs"])
            );
            if name == "heavy" {
                assert_eq!(entry["env_inputs"], json!([]));
            }
            assert!(entry.get("inputs_sha256").is_none());
            let case = &entry["cases"][0];
            assert_eq!(case["features"], json!({"primary":"limit","secondary":[]}));
            assert_eq!(case["id"], format!("sql-case:{name}/one"));
            assert_eq!(
                case["explicit_only"],
                json!(manifest.case_is_explicit("one"))
            );
            assert_eq!(case["disabled_reason"], json!(manifest.disabled_reason));
            if name == "heavy" {
                assert_eq!(case["conditions"]["env_inputs"], json!([]));
                assert_eq!(
                    case["conditions"]["sources"]["env_inputs"][0]["key"],
                    "conditions.env_inputs"
                );
            }
            let prefix = format!("tests/sql/correctness/{name}");
            assert_eq!(
                case["owned_inputs"],
                json!([
                    {"path": format!("{prefix}/sql/one.sql"), "kind": "member"},
                    {"path": format!("{prefix}/result/one.result"), "kind": "member"},
                    {"path": format!("{prefix}/suite.toml"), "kind": "container"},
                    {"path": format!("{prefix}/init.sql"), "kind": "container"},
                    {"path": format!("{prefix}/cleanup.sql"), "kind": "container"},
                ])
            );
        }
        fs::write(corpus.join("regular/sql/two.sql"), "SELECT 2;").unwrap();
        fs::remove_file(corpus.join("regular/suite.toml")).unwrap();
        let mut suites = crate::config::build_suite_configs(dir.path()).unwrap();
        suites
            .get_mut("regular")
            .unwrap()
            .manifest
            .functional
            .primary = Some("limit".into());
        let members = crate::suite_manifest::functional_members(&suites).unwrap();
        let after = declarations(
            dir.path(),
            &suites,
            &members,
            None,
            None,
            None,
            &meta,
            &marker,
        )
        .unwrap();
        let regular = &after["suites"][2];
        assert_eq!(regular["name"], "regular");
        for case in regular["cases"].as_array().unwrap() {
            assert_eq!(
                case["owned_inputs"][2],
                json!({"path":"tests/sql/correctness/regular/suite.toml","kind":"container"})
            );
        }
    }

    #[test]
    fn selected_inputs_hash_only_the_native_union_members() {
        let dir = tempfile::tempdir().unwrap();
        let (prepared, _) = prepared(dir.path());
        let mut config = prepared.ctx.results.as_ref().unwrap().config.clone();
        config.manifest.conditions.env_inputs = Some(Vec::new());
        let selected = BTreeSet::from(["one".into()]);
        let original = suite_inputs_for_cases(&config, Some(&selected)).unwrap();
        assert_eq!(original["input_cases"], json!(["one"]));
        assert_eq!(original["env_inputs"], json!([]));
        assert_eq!(original["env_inputs_by_member"], json!({"one": []}));
        fs::write(config.sql_dir.join("unselected.sql"), "SELECT 2;").unwrap();
        let unselected_input = format!("NOVAROCKS_UNSELECTED_{}", now());
        config.manifest.case_conditions.insert(
            "unselected".into(),
            crate::case_conditions::CaseConditions {
                env_inputs: Some(vec![EnvInput {
                    name: unselected_input.clone(),
                    kind: EnvInputKind::FileContent,
                }]),
                ..Default::default()
            },
        );
        assert_eq!(
            suite_inputs_for_cases(&config, Some(&selected)).unwrap(),
            original
        );
        fs::remove_file(config.result_dir.as_ref().unwrap().join("one.result")).unwrap();
        let changed = suite_inputs_for_cases(&config, Some(&selected)).unwrap();
        assert!(changed["cases"][0]["expected_sha256"].is_null());
        assert_ne!(changed["inputs_sha256"], original["inputs_sha256"]);
        assert_eq!(
            suite_inputs(&config).unwrap()["cases"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            suite_inputs(&config).unwrap()["env"][&unselected_input],
            "unset"
        );
    }

    fn rows(root: &Path) -> Vec<Value> {
        fs::read_to_string(root.join("results.jsonl"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
    #[test]
    fn cleanup_statement_failure_preserves_primary_without_a_known_failure_feature() {
        let dir = tempfile::tempdir().unwrap();
        let (ps, _) = prepared(dir.path());
        let mut case = ps.cases[0].clone();
        case.steps.push(SqlStep {
            query_number: 2,
            sql: "drop table t".into(),
            meta: QueryMeta {
                cleanup: true,
                ..Default::default()
            },
        });
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.begin_attempt();
        evidence.record_failure(json!({"class":"mismatch","error_code":null,"statement_index":1,"actual_digest":"original-result"}));
        evidence.begin_step(2, true);
        evidence.mark_cleanup_step();
        evidence.begin_attempt();
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-CLEANUP","statement_index":2}),
        );
        evidence.finish_execution(true);
        evidence.finish_case(true);
        ps.ctx.results.as_ref().unwrap().case(
            &case,
            &crate::CaseOutcome {
                case_id: case.case_id.clone(),
                status: CaseStatus::Fail,
                elapsed: std::time::Duration::ZERO,
                log: String::new(),
            },
            &evidence,
            None,
        );
        let record = &rows(dir.path())[0];
        assert_eq!(record["failure"]["class"], "error");
        let primary = &record["failure"]["primary_failure"];
        assert_eq!(primary["class"], "mismatch");
        assert_eq!(primary["statement_index"], 1);
        assert_eq!(primary["actual_digest"], "original-result");
        let cleanup = &record["failure"]["additional_failures"][0];
        assert_eq!(cleanup["class"], "error");
        assert_eq!(cleanup["error_code"], "NR-CLEANUP");
        assert_eq!(cleanup["cleanup"], true);
    }
    #[test]
    fn recovered_retry_cannot_label_a_later_generic_oracle_failure() {
        let dir = tempfile::tempdir().unwrap();
        let (ps, _) = prepared(dir.path());
        let mut evidence = CaseEvidence::default();
        evidence.begin_step(1, false);
        evidence.begin_attempt();
        evidence.record_failure(
            json!({"class":"error_code","error_code":"NR-RECOVERED","statement_index":1}),
        );
        evidence.begin_attempt();
        evidence.begin_step(2, false);
        evidence.begin_attempt();
        evidence.finish_execution(true);
        evidence.finish_case(true);
        ps.ctx.results.as_ref().unwrap().case(
            &ps.cases[0],
            &crate::CaseOutcome {
                case_id: "one".into(),
                status: CaseStatus::Fail,
                elapsed: std::time::Duration::ZERO,
                log: String::new(),
            },
            &evidence,
            None,
        );
        let record = &rows(dir.path())[0];
        assert_eq!(record["failure"]["class"], "error");
        assert_eq!(record["failure"]["error_code"], Value::Null);
        assert_eq!(record["failure"]["statement_index"], 2);
    }
    #[test]
    fn aborted_case_has_no_executed_oracle_and_is_not_run() {
        let dir = tempfile::tempdir().unwrap();
        let (ps, _) = prepared(dir.path());
        let out = crate::run_suite_with_hooks(
            &ps,
            &AtomicBool::new(true),
            &Mutex::new(()),
            |_, _, _, _| Ok(()),
        );
        assert_eq!(out.outcomes[0].status, CaseStatus::Skipped);
        let records = rows(dir.path());
        assert_eq!(records[0]["status"], "not_run");
        assert_eq!(records[0]["reason"], "aborted");
        assert_eq!(records[0]["oracle"]["executed"], json!([]));
        assert_eq!(records[1]["executed_cases"], json!([]));
    }
    #[test]
    fn exhausted_work_budget_skips_unstarted_suite_and_keeps_cleanup_reserve() {
        use std::time::Instant;
        let dir = tempfile::tempdir().unwrap();
        let (mut ps, _) = prepared(dir.path());
        let cleanup = ps.ctx.cleanup_deadline();
        ps.ctx.fixture_budget = ps
            .ctx
            .fixture_budget
            .clone()
            .with_work_deadline_limit(Instant::now());
        assert_eq!(ps.ctx.cleanup_deadline(), cleanup);
        assert!(Instant::now() < cleanup);
        let hook = |name: &str| SuiteHook {
            path: dir.path().join(name),
            sql: name.into(),
            catalog: None,
            db: None,
        };
        ps.init_hook = Some(hook("init"));
        ps.cleanup_hook = Some(hook("cleanup"));
        let out = crate::run_suite_with_hooks(
            &ps,
            &AtomicBool::new(false),
            &Mutex::new(()),
            |_, _, _, _| panic!("an unstarted suite cannot run its hooks"),
        );
        assert_eq!(out.outcomes[0].status, CaseStatus::Skipped);
        let records = rows(dir.path());
        assert_eq!(records[0]["status"], "not_run");
        assert_eq!(records[0]["reason"], "fixture_work_deadline");
        assert_eq!(records[0]["oracle"]["executed"], json!([]));
        assert_eq!(records[1]["init"]["status"], "not_run");
        assert_eq!(records[1]["executed_cases"], json!([]));
    }

    #[test]
    fn init_and_cleanup_failures_are_distinct_and_cases_are_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (mut ps, _) = prepared(dir.path());
        let hook = |name: &str| SuiteHook {
            path: dir.path().join(name),
            sql: name.into(),
            catalog: None,
            db: None,
        };
        ps.init_hook = Some(hook("init"));
        ps.cleanup_hook = Some(hook("cleanup"));
        let out = crate::run_suite_with_hooks(
            &ps,
            &AtomicBool::new(false),
            &Mutex::new(()),
            |_, _, hook, _| anyhow::bail!("{} failed", hook.sql),
        );
        assert_eq!(out.outcomes[0].status, CaseStatus::Fail);
        let records = rows(dir.path());
        assert_eq!(records[0]["reason"], "suite_init_failed");
        assert_eq!(records[1]["init"]["status"], "failed");
        assert_eq!(records[1]["cleanup"]["status"], "failed");
    }
    #[test]
    fn changed_suite_input_invalidates_confirmation_and_load_failures_are_observed() {
        let dir = tempfile::tempdir().unwrap();
        let (mut ps, _) = prepared(dir.path());
        ps.cases.clear();
        ps.load_failures.push(crate::CaseLoadFailure {
            case_id: "one".into(),
            source_file: dir.path().join("sql/one.sql"),
            error: "unreadable SQL".into(),
        });
        fs::write(dir.path().join("sql/one.sql"), "select 2;").unwrap();
        crate::run_suite_with_hooks(
            &ps,
            &AtomicBool::new(false),
            &Mutex::new(()),
            |_, _, _, _| Ok(()),
        );
        let records = rows(dir.path());
        assert_eq!(records[0]["failure"]["class"], "load");
        assert_eq!(records[1]["inputs_stable"], false);
    }
    #[test]
    fn fixture_start_failure_keeps_owner_cleanup_facts_without_an_end() {
        use novarocks_cluster_harness::resource_registration::{list, register};
        let dir = tempfile::tempdir().unwrap();
        let writer =
            ResultsWriter::create(dir.path(), dir.path().join("results.jsonl").to_str()).unwrap();
        let old = register(dir.path(), "fixture", "old", "previous-invocation").unwrap();
        let before = list(dir.path()).unwrap();
        writer.write(json!({"kind":"run","schema":2})).unwrap();
        let result: Result<()> = fixture_start(&writer, Some(dir.path()), &before, || {
            assert_eq!(rows(dir.path()).len(), 1);
            assert_eq!(rows(dir.path())[0]["kind"], "run");
            let nested = dir.path().join("partially-started-fixture");
            let mut failed = register(&nested, "fixture", "failed", "failed-project")?;
            failed.settle(&Err(anyhow::anyhow!("cleanup failed")))?;
            // Losing the creating handle makes no release claim.
            drop(register(
                &nested,
                "fixture",
                "unsettled",
                "unsettled-project",
            )?);
            let foreign = register(&nested, "fixture", "foreign", "foreign-project")?;
            let mut record: Value = serde_json::from_slice(&fs::read(foreign.path())?)?;
            let foreign_pid = std::process::id().wrapping_add(1);
            assert_ne!(foreign_pid, std::process::id());
            record["pid"] = json!(foreign_pid);
            fs::write(foreign.path(), serde_json::to_vec(&record)?)?;
            anyhow::bail!("startup failed")
        });
        assert!(format!("{:#}", result.unwrap_err()).contains("startup failed"));
        let records = rows(dir.path());
        assert_eq!(records.len(), 2);
        assert_eq!(records[1]["kind"], "fixture");
        assert_eq!(records[1]["start"], "failed");
        assert_eq!(records[1]["shutdown"]["status"], "not_called");
        assert!(
            records[1]["error"]
                .as_str()
                .unwrap()
                .contains("startup failed")
        );
        let resources = records[1]["resources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|resource| (resource["id"].as_str().unwrap(), resource))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(resources.len(), 2);
        assert_eq!(resources["failed"]["state"], "cleanup_failed");
        assert_eq!(resources["failed"]["error"], "cleanup failed");
        assert_eq!(resources["unsettled"]["state"], "unsettled");
        assert_eq!(resources["unsettled"]["error"], Value::Null);
        assert!(!resources.contains_key("old"));
        assert!(!resources.contains_key("foreign"));
        assert!(old.path().is_file());
        assert!(
            records
                .iter()
                .all(|record| record["kind"] != "selection" && record["kind"] != "end")
        );
    }
    fn in_cli_test_process(name: &str, test: impl FnOnce(&Path)) {
        const CHILD: &str = "NOVAROCKS_RESULTS_RECORD_TEST_CHILD";
        const ROOT: &str = "NOVAROCKS_RESULTS_RECORD_TEST_ROOT";
        if std::env::var(CHILD).as_deref() == Ok(name) {
            let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
            test(&root);
            fs::write(root.join("child-completed"), name).unwrap();
            return;
        }
        // run_cli projects fixture variables before any workers exist. Keep
        // that existing mutation inside this test's own process.
        let root = tempfile::tempdir().unwrap();
        let executable = std::env::current_exe().unwrap();
        let output = std::process::Command::new(&executable)
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, name)
            .env(ROOT, root.path())
            // The test reaches path recording before rejecting the launch policy.
            .env("NOVAROCKS_BIN", &executable)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            fs::read_to_string(root.path().join("child-completed")).unwrap(),
            name
        );
    }

    fn local_cli_inputs(root: &Path, sql: &str) -> (PathBuf, PathBuf, PathBuf) {
        let sql_dir = root.join("sql");
        let result_dir = root.join("result");
        fs::create_dir(&sql_dir).unwrap();
        fs::create_dir(&result_dir).unwrap();
        fs::write(sql_dir.join("one.sql"), sql).unwrap();
        fs::write(
            result_dir.join("one.result"),
            "-- query 1\n-- types\tbigint\nid\n1\n",
        )
        .unwrap();
        let env_file = root.join("fixture-env.sh");
        fs::write(&env_file, "# Test-owned input; no external services.\n").unwrap();
        fs::write(
            root.join("manifest.json"),
            serde_json::to_vec(&json!({
                "ready": true,
                "runtime": {"catalog": {"phase": "ready"}},
                "storage_domains": {"independent": {"worktree": "s3://novarocks/sql-cli-test"}}
            }))
            .unwrap(),
        )
        .unwrap();
        let values = [
            ("iceberg_rest_uri", "http://127.0.0.1:1"),
            ("iceberg_rest_warehouse", "unit"),
            ("iceberg_rest_mv_uri", "http://127.0.0.1:1"),
            ("iceberg_rest_mv_warehouse", "unit-mv"),
            ("oss_endpoint", "http://127.0.0.1:1"),
            ("oss_ak", "unit-key"),
            ("oss_sk", "unit-secret"),
            ("fixture_env_file", env_file.to_str().unwrap()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), toml::Value::String(value.to_owned())))
        .collect();
        let config = root.join("runner.toml");
        fs::write(
            &config,
            toml::to_string(&toml::Table::from_iter([(
                "env".into(),
                toml::Value::Table(values),
            )]))
            .unwrap(),
        )
        .unwrap();
        (config, sql_dir, result_dir)
    }

    #[test]
    fn incompatible_profile_is_reported_before_any_run_output() {
        in_cli_test_process(
            "results_record::lifecycle_tests::incompatible_profile_is_reported_before_any_run_output",
            |root| {
                use clap::Parser;
                let (config, sql_dir, result_dir) = local_cli_inputs(
                    root,
                    "-- query 1\n-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,0\nSELECT 1;\n",
                );
                let path = root.join("results.jsonl");
                let args = [
                    "sql-test",
                    "--suite",
                    "session",
                    "--config",
                    config.to_str().unwrap(),
                    "--sql-dir",
                    sql_dir.to_str().unwrap(),
                    "--result-dir",
                    result_dir.to_str().unwrap(),
                    "--results-file",
                    path.to_str().unwrap(),
                    "--cluster-mode",
                    "cross-process",
                    "--cluster-size",
                    "3",
                    "--cluster-launch-profile",
                    "performance",
                ];
                let run = crate::run_cli(crate::Cli::try_parse_from(args).unwrap()).unwrap_err();
                let check = crate::run_cli(
                    crate::Cli::try_parse_from(args.into_iter().chain(["--check-run-inputs"]))
                        .unwrap(),
                )
                .unwrap_err();
                let diagnostic = format!("{run:#}");
                assert_eq!(diagnostic, format!("{check:#}"));
                assert!(diagnostic.contains("sql-case:session/one"), "{diagnostic}");
                assert!(
                    diagnostic
                        .contains("development controls require the fault-scenario launch profile"),
                    "{diagnostic}"
                );
                assert!(!path.exists());
            },
        );
    }

    #[test]
    fn statement_detail_backend_bound_is_rejected_by_native_input_preflight() {
        in_cli_test_process(
            "results_record::lifecycle_tests::statement_detail_backend_bound_is_rejected_by_native_input_preflight",
            |root| {
                use clap::Parser;
                let (config, sql_dir, result_dir) = local_cli_inputs(
                    root,
                    "-- query 1\n-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2\nSELECT 1 AS id;\n",
                );
                let path = root.join("results.jsonl");
                let args = [
                    "sql-test",
                    "--suite",
                    "session",
                    "--config",
                    config.to_str().unwrap(),
                    "--sql-dir",
                    sql_dir.to_str().unwrap(),
                    "--result-dir",
                    result_dir.to_str().unwrap(),
                    "--results-file",
                    path.to_str().unwrap(),
                    "--cluster-mode",
                    "cross-process",
                    "--cluster-size",
                    "1",
                    "--check-run-inputs",
                ];
                let error = crate::run_cli(crate::Cli::try_parse_from(args).unwrap()).unwrap_err();
                let diagnostic = format!("{error:#}");
                assert!(diagnostic.contains("sql-case:session/one"), "{diagnostic}");
                assert!(
                    diagnostic.contains("requires at least 2 BE processes"),
                    "{diagnostic}"
                );
                assert!(
                    diagnostic.contains("effective invocation has 1 BE"),
                    "{diagnostic}"
                );
                assert!(diagnostic.contains("statement_detail"), "{diagnostic}");
                assert!(!path.exists());
            },
        );
    }

    #[cfg(unix)]
    const SETUP_PROCESS_ID: &str = "01900000-0000-7000-8000-000000000001";
    #[cfg(unix)]
    const SETUP_INSTALLATION_ID: &str = "the-same-installed-role";

    #[cfg(unix)]
    struct TrinoSetupPeer {
        port: u16,
        stop: Arc<AtomicBool>,
        worker: Option<std::thread::JoinHandle<Vec<String>>>,
    }
    #[cfg(unix)]
    impl TrinoSetupPeer {
        fn start() -> Self {
            Self::start_with_management("200 OK", 5, Some(SETUP_PROCESS_ID))
        }

        fn start_with_management(
            status: &'static str,
            version: u8,
            process_id: Option<&'static str>,
        ) -> Self {
            use std::net::{TcpListener, TcpStream};
            use std::time::Duration;
            fn read_request(peer: &mut TcpStream) -> Option<(String, String, String)> {
                let mut head = Vec::new();
                let mut byte = [0];
                while !head.ends_with(b"\r\n\r\n") {
                    peer.read_exact(&mut byte).ok()?;
                    head.push(byte[0]);
                }
                let head = String::from_utf8(head).unwrap();
                let mut request = head.split_whitespace();
                let method = request.next()?.to_owned();
                let path = request.next()?.to_owned();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                let mut body = vec![0; length];
                peer.read_exact(&mut body).unwrap();
                Some((method, path, String::from_utf8(body).unwrap()))
            }
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stopping = Arc::clone(&stop);
            let worker = std::thread::spawn(move || {
                let mut queries = Vec::new();
                loop {
                    if stopping.load(Ordering::Relaxed) {
                        return queries;
                    }
                    let mut peer = match listener.accept() {
                        Ok((peer, _)) => peer,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(1));
                            continue;
                        }
                        Err(error) => panic!("accept test Trino setup: {error}"),
                    };
                    peer.set_nonblocking(false).unwrap();
                    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                    peer.set_write_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    // Reachability may connect without issuing HTTP.
                    let Some((method, path, sql)) = read_request(&mut peer) else {
                        continue;
                    };
                    let (status, body) = match (method.as_str(), path.as_str()) {
                        ("GET", "/novarocks/v1/cluster") => {
                            let coordinator = if let Some(value) = process_id {
                                json!({"node_id": SETUP_INSTALLATION_ID, "process_id": value})
                            } else {
                                json!({"node_id": SETUP_INSTALLATION_ID})
                            };
                            (
                                status,
                                json!({"schema_version":version, "coordinator":coordinator})
                                    .to_string(),
                            )
                        }
                        ("POST", "/v1/statement") => {
                            queries.push(sql);
                            (
                                "200 OK",
                                format!(
                                    r#"{{"id":"setup","nextUri":"http://127.0.0.1:{port}/next"}}"#
                                ),
                            )
                        }
                        ("GET", "/next") => {
                            let query = queries.last().expect("GET follows a submitted statement");
                            if query.contains("trc2_http_failure") {
                                ("503 Service Unavailable", "TrinoError { name=NOT_SUPPORTED type=USER_ERROR code=13 }: body text cannot establish a query failure".into())
                            } else if query.contains("trc2_query_failure") {
                                ("200 OK", r#"{"id":"setup","error":{"message":"[sql.analyze.no_table] forced ordinary query failure","errorName":"TABLE_NOT_FOUND","errorType":"USER_ERROR","errorCode":46}}"#.into())
                            } else if query
                                == "SELECT node_id FROM system.runtime.nodes WHERE coordinator"
                            {
                                ("200 OK", json!({
                                    "id": "setup",
                                    "columns": [{"name":"node_id","type":"varchar","typeSignature":{
                                        "rawType":"varchar", "arguments":[{"kind":"LONG","value":2147483647}]
                                    }}],
                                    "data":[[SETUP_INSTALLATION_ID]]
                                }).to_string())
                            } else if query.to_ascii_uppercase().starts_with("SELECT") {
                                let (ty, value) = if query.contains("1.05") {
                                    ("double", "1.05")
                                } else {
                                    ("bigint", "1")
                                };
                                (
                                    "200 OK",
                                    format!(
                                        r#"{{"id":"setup","columns":[{{"name":"id","type":"{ty}","typeSignature":{{"rawType":"{ty}","arguments":[]}}}}],"data":[[{value}]]}}"#
                                    ),
                                )
                            } else {
                                (
                                    "200 OK",
                                    r#"{"id":"setup","updateType":"SET SESSION"}"#.into(),
                                )
                            }
                        }
                        other => panic!("unexpected Trino setup request {other:?}"),
                    };
                    write!(peer,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
                    peer.flush().unwrap();
                }
            });
            Self {
                port,
                stop,
                worker: Some(worker),
            }
        }
        fn finish(mut self) -> Vec<String> {
            self.stop.store(true, Ordering::Relaxed);
            self.worker.take().unwrap().join().unwrap()
        }
    }
    #[cfg(unix)]
    impl Drop for TrinoSetupPeer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }

    #[cfg(unix)]
    fn prepared_conversion(root: &Path, peer: &TrinoSetupPeer, steps: &[&str]) -> PreparedSuite {
        let (mut ps, _) = prepared(root);
        ps.ctx.mode = crate::Mode::Record;
        ps.ctx.convert_legacy = true;
        ps.ctx.legacy_variant_offset_seconds = Some(0);
        ps.ctx.target_conn_base.host = "127.0.0.1".into();
        ps.ctx.target_conn_base.port = peer.port.to_string();
        ps.ctx.target_admin_conn = ps.ctx.target_conn_base.clone();
        ps.cases[0].steps = steps
            .iter()
            .enumerate()
            .map(|(index, sql)| SqlStep {
                query_number: index + 1,
                sql: (*sql).into(),
                meta: Default::default(),
            })
            .collect();
        ps
    }

    #[cfg(unix)]
    #[test]
    fn conversion_missing_source_fails_before_execution_without_creating_a_file() {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let ps = prepared_conversion(root.path(), &peer, &["SELECT 1 AS id"]);
        let path = root.path().join("result/one.result");
        fs::remove_file(&path).unwrap();
        let outcome = crate::run_case(
            &ps.ctx,
            &ps.cases[0],
            &AtomicBool::new(false),
            crate::case_schedule::Dispatch::started(
                std::time::Instant::now(),
                crate::case_schedule::ScheduleSegment::Ordinary,
            ),
        );
        assert_eq!(outcome.status, CaseStatus::Fail);
        assert!(
            outcome
                .log
                .contains("conversion requires an existing paired golden file"),
            "{}",
            outcome.log
        );
        assert!(
            !path.exists(),
            "missing original oracle must not produce an empty replacement"
        );
        assert!(
            peer.finish().is_empty(),
            "a missing conversion source must fail before submitting SQL"
        );
    }

    #[cfg(unix)]
    #[test]
    fn conversion_query_failure_preserves_its_section_and_converts_a_later_success() {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let ps = prepared_conversion(
            root.path(),
            &peer,
            &["SELECT trc2_query_failure AS id", "SELECT 1 AS id"],
        );
        let path = root.path().join("result/one.result");
        let original = "-- query 1\n-- legacy\nid\n9\n\n-- query 2\n-- legacy\nid\n1\n";
        fs::write(&path, original).unwrap();
        let outcome = crate::run_case(
            &ps.ctx,
            &ps.cases[0],
            &AtomicBool::new(false),
            crate::case_schedule::Dispatch::started(
                std::time::Instant::now(),
                crate::case_schedule::ScheduleSegment::Ordinary,
            ),
        );
        assert_eq!(
            outcome.status,
            CaseStatus::Fail,
            "conversion retains the ordinary failure verdict"
        );
        let submitted = peer.finish();
        assert_eq!(submitted.len(), 2, "{submitted:?}\n{}", outcome.log);
        assert!(submitted[0].contains("trc2_query_failure"));
        assert_eq!(submitted[1], "SELECT 1 AS id");
        let before = crate::golden::GoldenFile::parse(original).unwrap();
        let after = crate::golden::GoldenFile::read(&path).unwrap();
        assert_eq!(after.sections[0], before.sections[0]);
        assert!(
            matches!(&after.sections[1].blocks[0], crate::golden::Block::Typed { types, names, rows } if types == &["bigint"] && names == &["id"] && rows == &[vec!["1".to_string()]])
        );
        let record = &rows(root.path())[0];
        assert_eq!(record["status"], "fail");
        assert_eq!(record["failure"]["statement_index"], 1);
        assert!(record["oracle"]["executed"].as_array().unwrap().iter().any(
            |oracle| oracle["step"] == 2
                && oracle["kind"] == "legacy_conversion"
                && oracle["outcome"] == "pass"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn conversion_http_failure_stops_later_steps_even_when_its_body_mentions_trino_error() {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let ps = prepared_conversion(
            root.path(),
            &peer,
            &["SELECT trc2_http_failure AS id", "SELECT 1 AS id"],
        );
        let path = root.path().join("result/one.result");
        let original = "-- query 1\n-- legacy\nid\n9\n\n-- query 2\n-- legacy\nid\n1\n";
        fs::write(&path, original).unwrap();
        let outcome = crate::run_case(
            &ps.ctx,
            &ps.cases[0],
            &AtomicBool::new(false),
            crate::case_schedule::Dispatch::started(
                std::time::Instant::now(),
                crate::case_schedule::ScheduleSegment::Ordinary,
            ),
        );
        assert_eq!(outcome.status, CaseStatus::Fail);
        let submitted = peer.finish();
        assert_eq!(
            submitted.len(),
            1,
            "HTTP failure must stop the case: {submitted:?}\n{}",
            outcome.log
        );
        assert!(submitted[0].contains("trc2_http_failure"));
        assert!(
            outcome.log.contains("TrinoHttp { status=503 }"),
            "{}",
            outcome.log
        );
        assert_eq!(fs::read_to_string(path).unwrap(), original);
        assert!(
            !rows(root.path())[0]["oracle"]["executed"]
                .as_array()
                .unwrap()
                .iter()
                .any(|oracle| oracle["step"] == 2)
        );
    }

    #[cfg(unix)]
    #[test]
    fn conversion_step_epsilon_overrides_the_suite_policy_in_both_directions() {
        for (suite_epsilon, step_epsilon, passes) in [(0.1, 0.001, false), (0.001, 0.1, true)] {
            let root = tempfile::tempdir().unwrap();
            let peer = TrinoSetupPeer::start();
            let mut ps =
                prepared_conversion(root.path(), &peer, &["SELECT CAST(1.05 AS DOUBLE) AS id"]);
            ps.ctx.float_epsilon = Some(suite_epsilon);
            ps.cases[0].steps[0].meta.float_epsilon = Some(step_epsilon);
            let path = root.path().join("result/one.result");
            let original = "-- query 1\n-- legacy\nid\n1.0\n";
            fs::write(&path, original).unwrap();
            let outcome = crate::run_case(
                &ps.ctx,
                &ps.cases[0],
                &AtomicBool::new(false),
                crate::case_schedule::Dispatch::started(
                    std::time::Instant::now(),
                    crate::case_schedule::ScheduleSegment::Ordinary,
                ),
            );
            assert_eq!(
                outcome.status,
                if passes {
                    CaseStatus::Pass
                } else {
                    CaseStatus::Fail
                },
                "suite={suite_epsilon}, step={step_epsilon}: {}",
                outcome.log
            );
            assert_eq!(peer.finish().len(), 1);
            let after = crate::golden::GoldenFile::read(&path).unwrap();
            if passes {
                assert!(
                    matches!(&after.sections[0].blocks[0], crate::golden::Block::Typed { types, rows, .. } if types == &["double"] && rows == &[vec!["1.05".to_string()]])
                );
            } else {
                assert_eq!(fs::read_to_string(path).unwrap(), original);
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn successful_legacy_verify_records_pending_conversion_separately_from_mismatch() {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let mut ps = prepared_conversion(root.path(), &peer, &["SELECT 1 AS id"]);
        ps.ctx.mode = crate::Mode::Verify;
        ps.ctx.convert_legacy = false;
        ps.ctx.legacy_variant_offset_seconds = None;
        let path = root.path().join("result/one.result");
        let original = "-- query 1\n-- legacy\nid\n1\n";
        fs::write(&path, original).unwrap();
        let outcome = crate::run_case(
            &ps.ctx,
            &ps.cases[0],
            &AtomicBool::new(false),
            crate::case_schedule::Dispatch::started(
                std::time::Instant::now(),
                crate::case_schedule::ScheduleSegment::Ordinary,
            ),
        );
        assert_eq!(outcome.status, CaseStatus::Fail);
        assert_eq!(peer.finish().len(), 1);
        let record = &rows(root.path())[0];
        assert_eq!(record["failure"]["class"], "error");
        assert_eq!(record["failure"]["reason"], "legacy_pending_conversion");
        assert_eq!(record["failure"]["statement_index"], 1);
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[cfg(unix)]
    #[test]
    fn external_coordinator_proof_rechecks_the_process_on_the_same_endpoint() {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let proof_path = root.path().join("proof.json");
        let load = |port, process_id| {
            fs::write(
                &proof_path,
                json!({
                    "version":1, "scheme":"http",
                    "prepared":root.path().join("prepared.json"), "host":"127.0.0.1",
                    "port":port, "pid":std::process::id(), "node_id":SETUP_INSTALLATION_ID,
                    "main_http_port":8080, "process_id":process_id,
                })
                .to_string(),
            )
            .unwrap();
            crate::preconfigured_catalogs::ExternalFixtureProof::load(&proof_path).unwrap()
        };
        let conn = crate::types::ConnectionConfig {
            time_zone: "UTC".to_owned(),
            host: "127.0.0.1".to_owned(),
            port: peer.port.to_string(),
            user: "root".to_owned(),
            catalog: None,
            db: None,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let stale = load(peer.port, "01900000-0000-7000-8000-000000000002");
        let replacement = load(peer.port, SETUP_PROCESS_ID);
        assert!(
            stale
                .require_serving(&conn, deadline)
                .unwrap_err()
                .to_string()
                .contains("differs")
        );
        replacement.require_serving(&conn, deadline).unwrap();
        assert_eq!(
            peer.finish(),
            ["SELECT node_id FROM system.runtime.nodes WHERE coordinator"; 2]
        );
        for (status, version, process_id, diagnostic) in [
            (
                "403 Forbidden",
                5,
                Some(SETUP_PROCESS_ID),
                "returned HTTP 403",
            ),
            ("200 OK", 4, Some(SETUP_PROCESS_ID), "schema"),
            ("200 OK", 5, None, "omitted coordinator process_id"),
        ] {
            let peer = TrinoSetupPeer::start_with_management(status, version, process_id);
            let proof = load(peer.port, SETUP_PROCESS_ID);
            let mut conn = conn.clone();
            conn.port = peer.port.to_string();
            let error = proof.require_serving(&conn, deadline).unwrap_err();
            assert!(error.to_string().contains(diagnostic), "{error:#}");
            assert_eq!(
                peer.finish(),
                ["SELECT node_id FROM system.runtime.nodes WHERE coordinator"]
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn cli_float_epsilon_records_effective_policy_and_still_compares() {
        in_cli_test_process(
            "results_record::lifecycle_tests::cli_float_epsilon_records_effective_policy_and_still_compares",
            |root| {
                use clap::Parser;
                let (config, sql_dir, result_dir) =
                    local_cli_inputs(root, "-- query 1\nSELECT CAST(1.05 AS DOUBLE) AS id;\n");
                let original_expected = "-- query 1\n-- types\tdouble\nid\n1.0\n";
                fs::write(result_dir.join("one.result"), original_expected).unwrap();
                for (name, epsilon, expected_code, status) in [
                    ("within", "0.1", 0, "pass"),
                    ("outside", "0.001", 1, "fail"),
                ] {
                    let base_fe = root.join(format!("{name}-base-fe"));
                    let base_be = root.join(format!("{name}-base-be"));
                    fs::create_dir(&base_fe).unwrap();
                    fs::create_dir(&base_be).unwrap();
                    fs::write(base_fe.join("config.properties"), "coordinator=true\n").unwrap();
                    fs::write(base_be.join("config.properties"), "coordinator=false\n").unwrap();
                    let launch_dir = root.join(format!("{name}-launch"));
                    fs::create_dir(&launch_dir).unwrap();
                    let failure_dir = root.join("failures");
                    let common = [
                        "sql-test",
                        "--suite",
                        "session",
                        "--config",
                        config.to_str().unwrap(),
                        "--sql-dir",
                        sql_dir.to_str().unwrap(),
                        "--result-dir",
                        result_dir.to_str().unwrap(),
                        "--cluster-mode",
                        "all-in-one",
                        "--target-session-sql",
                        "SET SESSION novarocks_pipeline_dop = 2",
                        "--float-epsilon",
                        epsilon,
                        "--failure-artifact-dir",
                        failure_dir.to_str().unwrap(),
                        "-j",
                        "1",
                    ];
                    let prepare_output = root.join(format!("{name}-prepare.jsonl"));
                    let cli = crate::Cli::try_parse_from(common.into_iter().chain([
                        "--prepare-fixture-catalogs",
                        launch_dir.to_str().unwrap(),
                        "--external-coordinator-etc-dir",
                        base_fe.to_str().unwrap(),
                        "--external-worker-etc-dir",
                        base_be.to_str().unwrap(),
                        "--results-file",
                        prepare_output.to_str().unwrap(),
                    ]))
                    .unwrap();
                    // This test isolates its environment and the previous peer has joined.
                    unsafe {
                        std::env::remove_var(
                            novarocks_cluster_harness::fixture_run::RUN_CONTEXT_ENV,
                        )
                    };
                    assert_eq!(crate::run_cli(cli).unwrap(), 0);
                    let prepared = launch_dir.join("prepared.json");
                    let value: Value =
                        serde_json::from_slice(&fs::read(&prepared).unwrap()).unwrap();
                    unsafe {
                        std::env::set_var(
                            novarocks_cluster_harness::fixture_run::RUN_CONTEXT_ENV,
                            value["run_context"].to_string(),
                        );
                    }
                    let peer = TrinoSetupPeer::start();
                    let port = peer.port.to_string();
                    let proof = launch_dir.join("proof.json");
                    fs::write(
                        &proof,
                        json!({
                            "version":1, "scheme":"http",
                            "prepared":prepared, "host":"127.0.0.1", "port":peer.port,
                            "pid":std::process::id(), "node_id":SETUP_INSTALLATION_ID,
                            "main_http_port":8080, "process_id":SETUP_PROCESS_ID
                        })
                        .to_string(),
                    )
                    .unwrap();
                    let path = root.join(format!("{name}.jsonl"));
                    let cli = crate::Cli::try_parse_from(common.into_iter().chain([
                        "--results-file",
                        path.to_str().unwrap(),
                        "--host",
                        "127.0.0.1",
                        "--trino-port",
                        &port,
                        "--external-fixture-proof",
                        proof.to_str().unwrap(),
                    ]))
                    .unwrap();
                    assert_eq!(crate::run_cli(cli).unwrap(), expected_code);
                    let queries = peer.finish();
                    assert_eq!(
                        queries.first().map(String::as_str),
                        Some("SELECT node_id FROM system.runtime.nodes WHERE coordinator")
                    );
                    assert!(
                        queries
                            .iter()
                            .any(|query| query == "SET SESSION novarocks_pipeline_dop = 2")
                    );
                    let records = fs::read_to_string(path)
                        .unwrap()
                        .lines()
                        .map(|line| serde_json::from_str::<Value>(line).unwrap())
                        .collect::<Vec<_>>();
                    let policy = epsilon.parse::<f64>().unwrap();
                    assert_eq!(records[0]["verification"]["float_epsilon"], policy);
                    let case = records
                        .iter()
                        .find(|record| record["kind"] == "case")
                        .unwrap();
                    assert_eq!(case["status"], status);
                    assert_eq!(
                        case["oracle"]["required"],
                        json!([{"step":1,"kind":"result_set"}])
                    );
                    assert_eq!(
                        case["oracle"]["executed"],
                        json!([{"step":1,"kind":"result_set","outcome":status,"policy":{"float_epsilon":policy,"order_sensitive":false,"explain_rewritten":false}}])
                    );
                    if expected_code != 0 {
                        assert_eq!(case["failure"]["class"], "mismatch");
                        assert_eq!(case["failure"]["statement_index"], 1);
                    }
                    assert_eq!(records.last().unwrap()["exit_code"], expected_code);
                }
                assert_eq!(
                    fs::read_to_string(result_dir.join("one.result")).unwrap(),
                    original_expected
                );
            },
        );
    }

    #[test]
    fn selected_program_paths_and_verification_owner_are_recorded() {
        use clap::Parser;
        const CHILD: &str = "NOVAROCKS_RESULTS_RECORD_PROGRAM_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let binary = dir.path().join("novarocks");
            fs::write(&binary, b"program contents").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&binary, fs::Permissions::from_mode(0o111)).unwrap();
            }
            // Isolate environment observation from every parallel in-process test.
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", "results_record::lifecycle_tests::selected_program_paths_and_verification_owner_are_recorded"])
                .env(CHILD, "1")
                .env("NOVAROCKS_BIN", &binary)
                .env("NOVA_VERIFY_RUN_ID", "run-a")
                .env("NOVA_VERIFY_ATTEMPT_ID", "attempt-b")
                .env_remove("NOVA_VERIFY_INVOCATION_ID");
            assert!(command.status().unwrap().success());
            command.env("NOVA_VERIFY_INVOCATION_ID", "0001-optimizer");
            assert!(command.status().unwrap().success());
            return;
        }
        let cli = crate::Cli::try_parse_from([
            "sql-test",
            "--suite",
            "optimizer",
            "--cluster-mode",
            "cross-process",
        ])
        .unwrap();
        let root = crate::resolve_repo_root().unwrap();
        let record = run_record(&cli, &root, None, &["optimizer".into()], None).unwrap();
        let platform = &record["platform"];
        for key in ["system", "machine", "release"] {
            assert!(!platform[key].as_str().unwrap().is_empty());
        }
        if cfg!(target_os = "macos") {
            assert_eq!(platform["system"], "Darwin");
        } else if cfg!(target_os = "linux") {
            assert_eq!(platform["system"], "Linux");
        }
        assert_eq!(record["schema"], 2);
        assert_eq!(
            record["server"],
            json!({"path":std::env::var("NOVAROCKS_BIN").unwrap(), "launched":"novarocks-bin"})
        );
        assert_eq!(
            record["runner"],
            json!({"path":std::env::current_exe().unwrap()})
        );
        if std::env::var_os("NOVA_VERIFY_INVOCATION_ID").is_some() {
            assert_eq!(
                record["verification_run"],
                json!({"run_id":"run-a", "attempt_id":"attempt-b", "invocation_id":"0001-optimizer"})
            );
        } else {
            assert_eq!(record["verification_run"], Value::Null);
        }
        assert!(record["attempt_id"].as_str().unwrap().starts_with("sql-"));
        assert_eq!(record["convert_legacy"], false);
        assert!(record["legacy_variant_offset_seconds"].is_null());
        let cli = crate::Cli::try_parse_from([
            "sql-test",
            "--suite",
            "optimizer",
            "--cluster-mode",
            "cross-process",
            "--dry-run",
            "--mode",
            "record",
            "--convert-legacy",
            "--legacy-variant-offset-seconds",
            "-28800",
        ])
        .unwrap();
        let record = run_record(&cli, &root, None, &["optimizer".into()], None).unwrap();
        assert_eq!(record["server"]["path"], Value::Null);
        assert_eq!(record["server"]["launched"], "external");
        assert_eq!(record["mode"], "record");
        assert_eq!(record["convert_legacy"], true);
        assert_eq!(record["legacy_variant_offset_seconds"], -28800);
    }
    #[test]
    fn tracked_input_cannot_be_rebound_after_a_concurrent_change() {
        let dir = tempfile::tempdir().unwrap();
        let writer =
            ResultsWriter::create(dir.path(), dir.path().join("results.jsonl").to_str()).unwrap();
        let file = dir.path().join("configuration");
        fs::write(&file, b"old").unwrap();
        let recorded = writer.track_file(&file).unwrap();
        assert_eq!(recorded, digest(b"old"));
        fs::write(&file, b"new").unwrap();
        assert!(writer.track_file(&file).is_err());
        assert!(!writer.inputs_stable());
    }
    #[test]
    fn effective_configuration_snapshot_hashes_sources_and_keeps_secrets_private() {
        use clap::Parser;
        let dir = tempfile::tempdir().unwrap();
        let writer =
            ResultsWriter::create(dir.path(), dir.path().join("results.jsonl").to_str()).unwrap();
        let corpus = dir.path().join("tests/sql/correctness");
        fs::create_dir_all(&corpus).unwrap();
        fs::write(
            corpus.join("corpus.toml"),
            "[session]\ntime_zone = \"Asia/Shanghai\"\n",
        )
        .unwrap();
        let source = dir.path().join("runner.conf");
        fs::write(&source, "password=secret").unwrap();
        let mut config = crate::types::RunnerConfig {
            path: Some(source.clone()),
            ..crate::types::RunnerConfig::default()
        };
        config.values.insert("password".into(), "secret".into());
        let cli = crate::Cli::try_parse_from([
            "sql-test",
            "--suite",
            "optimizer",
            "--mode",
            "record",
            "--convert-legacy",
            "--legacy-variant-offset-seconds",
            "-28800",
            "--trino-port",
            "8088",
        ])
        .unwrap();
        let path = writer
            .capture_configuration(&cli, dir.path(), &config)
            .unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.contains("secret"));
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["source_hashes"]["runner"], digest(b"password=secret"));
        assert_eq!(
            value["client_capabilities"],
            novarocks_test_trino_client::CLIENT_CAPABILITIES
        );
        assert_eq!(value["corpus_session"]["time_zone"], "Asia/Shanghai");
        assert_eq!(value["cli"]["convert_legacy"], true);
        assert_eq!(value["cli"]["legacy_variant_offset_seconds"], -28800);
        assert_eq!(value["cli"]["trino_port"], "8088");
        assert_eq!(
            value["source_hashes"]["corpus_session"],
            hash_file(&corpus.join("corpus.toml")).unwrap()
        );
        assert!(value["cli"].get("mysql").is_none());
        assert!(value["cli"].get("password").is_none());
        assert!(value["cli"].get("ref_host").is_none());
        assert!(writer.inputs_stable());
        fs::write(source, "password=changed").unwrap();
        assert!(!writer.inputs_stable());
    }
    #[test]
    fn effective_configuration_binds_the_role_template_tree_and_its_references() {
        use clap::Parser;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let writer = ResultsWriter::create(root, root.join("results.jsonl").to_str()).unwrap();
        let corpus = root.join("tests/sql/correctness");
        fs::create_dir_all(&corpus).unwrap();
        fs::write(
            corpus.join("corpus.toml"),
            "[session]\ntime_zone = \"UTC\"\n",
        )
        .unwrap();
        let template = root.join("tools/ci/fixtures/system-scenarios-base");
        fs::create_dir_all(template.join("fe")).unwrap();
        fs::create_dir_all(template.join("be/catalog")).unwrap();
        fs::write(template.join("fe/config.properties"), "coordinator=true").unwrap();
        fs::write(template.join("be/config.properties"), "coordinator=false").unwrap();
        let environment_name = format!("NOVAROCKS_ABSENT_{}", now());
        let catalog_path = template.join("be/catalog/lake.properties");
        let catalog_text = format!("s3.aws-secret-key=${{ENV:{environment_name}}}");
        fs::write(&catalog_path, &catalog_text).unwrap();
        let cli = crate::Cli::try_parse_from([
            "sql-test",
            "--suite",
            "optimizer",
            "--cluster-mode",
            "cross-process",
        ])
        .unwrap();
        let config = crate::types::RunnerConfig::default();
        let snapshot = writer.capture_configuration(&cli, root, &config).unwrap();
        let facts: Value = serde_json::from_str(&fs::read_to_string(snapshot).unwrap()).unwrap();

        assert_eq!(
            facts["source_hashes"]["harness"],
            role_template_digest(&template).unwrap()
        );
        assert_eq!(facts["environment"][environment_name], "unset");
        assert!(writer.inputs_stable());

        fs::write(&catalog_path, "changed").unwrap();
        assert!(!writer.inputs_stable());
        fs::write(&catalog_path, catalog_text).unwrap();
        assert!(writer.inputs_stable());

        fs::create_dir(template.join("fe/catalog")).unwrap();
        assert!(!writer.inputs_stable());
    }

    #[test]
    fn declared_environment_distinguishes_unset_and_empty_without_mutating_process_env() {
        let inputs = [EnvInput {
            name: format!("NOVAROCKS_UNSET_{}", now()),
            kind: EnvInputKind::Value,
        }];
        assert_eq!(
            environment_for_inputs(&inputs)
                .unwrap()
                .as_object()
                .unwrap()
                .values()
                .next()
                .unwrap(),
            "unset"
        );
        assert_ne!(digest(b""), "unset");
    }
}
