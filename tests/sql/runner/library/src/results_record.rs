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
use crate::execution_plan::{Engine, StepPolicy};
use crate::golden::comparison::Rules;
use crate::reference_run::ReferenceIdentity;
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
        engines: &BTreeSet<Engine>,
    ) -> Result<PathBuf> {
        let mut source_hashes = BTreeMap::new();
        let mut env = BTreeMap::new();
        let reference = regex::bytes::Regex::new(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")?;
        if let Some(path) = &config.path {
            source_hashes.insert("runner", self.track_file(path)?);
            capture_environment_references(&reference, &fs::read(path)?, &mut env);
        }
        let mut role_env = BTreeMap::new();
        if engines.contains(&Engine::NovaRocks)
            && cli.cluster_mode == crate::ClusterMode::CrossProcess
            && !cli.dry_run
        {
            let template = crate::cluster::resolve_role_template(root)?;
            source_hashes.insert(
                "harness",
                self.track_input(&template, InputKind::RoleTemplate)?,
            );
            capture_template_environment(&template, &reference, &mut role_env)?;
            env.extend(role_env.clone());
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
        let value = json!({"schema":1,"source_hashes":source_hashes,"configured_values":configured_values,"cluster_values":cluster_values,"environment":env,"role_environment":role_env,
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
    let mut mysql = false;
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
        let requirements = suite.manifest.requirements(&manifest_path, id);
        mysql |= requirements.requires_mysql();
        let conditions = requirements.conditions;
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
    if mysql {
        let root = crate::resolve_repo_root()?;
        facts["shop_sha256"] = json!(hash_file(&root.join(crate::mysql::SHOP))?);
    }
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
    invocation: Option<&crate::Cli>,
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
            let disabled = invocation
                .and_then(|cli| manifest.paused_reason(case, cli))
                .or(manifest.disabled_reason.as_deref());
            value["disabled_reason"] = json!(disabled);
            if requirements.requires_mysql() {
                value["mysql_versions"] = json!(requirements.mysql_versions());
                value["owned_inputs"]
                    .as_array_mut()
                    .unwrap()
                    .push(serde_json::to_value(owned_input(
                        root,
                        &root.join(crate::mysql::SHOP),
                        OwnedInputKind::Container,
                    )?)?);
            }
            value["conditions"] = json!(requirements);
            if let Some(plan) =
                selected.and_then(|selection| selection.plans.get(&suite.name)?.get(case))
            {
                value["execution"] = plan.declaration();
            }
            if selected.is_some() && disabled.is_none() {
                let key = (
                    suite.name.clone(),
                    crate::launch_profile_name(
                        invocation
                            .and_then(|cli| cli.cluster_launch_profile)
                            .unwrap_or_else(|| default_profile(requirements)),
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

/// What the script asks of one step, whichever engine runs it. Every
/// requirement comes from the parsed native case, independent of CLI policy.
pub(crate) fn required(step: &SqlStep) -> Vec<&'static str> {
    if step.meta.mysql_native.is_some() {
        return Vec::new();
    }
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
    if crate::native_fault::Expectation::selected(m).is_some() {
        kinds.push(crate::native_fault::ORACLE);
    }
    if !m.result_contains.is_empty()
        || !m.result_not_contains.is_empty()
        || !m.result_contains_any.is_empty()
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

fn step_runs_on(step: &SqlStep, engines: &BTreeSet<Engine>, engine: Engine) -> bool {
    step.meta.mysql_native.is_none()
        && engines.contains(&engine)
        && StepPolicy::from_meta(&step.meta).runs_on(engine)
}

/// What a run of `engines` must evaluate for one step. A step that none of
/// them runs requires nothing, and Trino alone only answers for its rows.
fn required_on(step: &SqlStep, engines: &BTreeSet<Engine>) -> Vec<&'static str> {
    let runs_on = |engine| step_runs_on(step, engines, engine);
    let mut kinds = required(step);
    if !runs_on(Engine::NovaRocks) {
        kinds.retain(|kind| *kind == "result_set" && runs_on(Engine::Trino));
    }
    kinds
}

#[derive(Default)]
pub(crate) struct CaseEvidence {
    pub schedule: Option<crate::case_schedule::ScheduleEvidence>,
    pub artifacts: Vec<PathBuf>,
    pub diagnostics: Vec<Value>,
    pub mysql_native: Vec<Value>,
    pub executed: Vec<Value>,
    pub failure: Option<Value>,
    golden_updates: Vec<Value>,
    statement: Option<usize>,
    candidate_failure: Option<Value>,
    cleanup_step: bool,
    service_failure: bool,
}
impl CaseEvidence {
    pub fn begin_step(&mut self, statement: usize, previous_failed: bool) {
        if previous_failed {
            self.freeze_failure();
        }
        self.statement = Some(statement);
        self.candidate_failure = None;
        self.cleanup_step = false;
        self.service_failure = false;
    }
    pub fn begin_attempt(&mut self) {
        self.service_failure = false;
        // Only the last unresolved retry can describe this statement's failure.
        self.candidate_failure = None;
    }
    pub fn observe_origin(&mut self, origin: Option<crate::ExecutionFailureOrigin>) {
        self.service_failure |= crate::execution_failure_is_infrastructure(origin);
    }

    /// Whether the current attempt met a failure outside the SQL semantics.
    pub(crate) fn service_failed(&self) -> bool {
        self.service_failure
    }

    fn source(&self, statement: Option<usize>, cleanup: bool) -> &'static str {
        if self.service_failure {
            "service"
        } else if cleanup {
            "cleanup"
        } else if statement.is_none() {
            "preparation"
        } else {
            "assertion"
        }
    }

    pub fn mark_cleanup_step(&mut self) {
        self.cleanup_step = true;
    }
    pub fn record_failure(&mut self, mut failure: Value) {
        failure["source"] = json!(self.source(self.statement, self.cleanup_step));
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
            self.record_failure(json!({"class":"error","error_code":null,
                "statement_index":self.statement,"actual_digest":null}));
            self.failure = self.candidate_failure.take();
        }
    }
    fn record_distinct_failure(&mut self, statement: Option<usize>, error: String, cleanup: bool) {
        // Preserve unresolved statement facts before recording a distinct failure.
        if self.candidate_failure.is_some() {
            self.freeze_failure();
        }
        let mut failure = json!({"class":"error", "error_code":null,
            "statement_index":statement,"actual_digest":null,"error":error});
        failure["source"] = json!(self.source(statement, cleanup || self.cleanup_step));
        if cleanup || self.cleanup_step {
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
        self.cleanup_step = false;
        self.service_failure = false;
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
    /// Report a result file this case has just written, with the digest of its
    /// new content. A file of the repository is named relative to it.
    pub fn record_golden_update(&mut self, root: &Path, path: &Path, created: bool) -> Result<()> {
        self.golden_updates.push(json!({
            "path": path.strip_prefix(root).unwrap_or(path),
            "change": if created { "created" } else { "replaced" },
            "sha256": hash_file(path)?,
        }));
        Ok(())
    }
    pub fn oracle(
        &self,
        case: &SqlCase,
        engines: &BTreeSet<Engine>,
        expected: Option<&Path>,
    ) -> Value {
        // A step that no engine of this run executes has no outcome.
        let idle = case
            .steps
            .iter()
            .filter(|step| {
                !engines
                    .iter()
                    .any(|engine| step_runs_on(step, engines, *engine))
            })
            .map(|step| step.query_number)
            .collect::<BTreeSet<_>>();
        let executed = self
            .executed
            .iter()
            .filter(|row| !idle.iter().any(|step| row["step"] == *step))
            .collect::<Vec<_>>();
        json!({"required":Self::requirements(case, engines),"executed":executed,"expected_source":expected})
    }

    fn requirements(case: &SqlCase, engines: &BTreeSet<Engine>) -> Vec<Value> {
        case.steps
            .iter()
            .flat_map(|step| {
                required_on(step, engines).into_iter().map(move |kind| {
                    let mut row = json!({"step":step.query_number,"kind":kind});
                    if kind == "update_count" {
                        row["expected_update_count"] = match step.meta.expect_update_count {
                            Some(crate::types::UpdateCountExpectation::Counted(value)) => {
                                json!(value)
                            }
                            _ => Value::Null,
                        };
                    }
                    row
                })
            })
            .collect()
    }
}

/// Who owns one step's expectation and how each of its results is compared.
fn step_comparison(step: &SqlStep, cli: &crate::Cli) -> Value {
    let epsilon = crate::query_float_epsilon(step, cli.float_epsilon);
    let mut statements = crate::execution_plan::candidate_statements(&step.sql, &step.meta);
    if crate::shell::is_shell_step(&step.sql) && required(step).contains(&"result_set") {
        statements.push((0, step.sql.clone()));
    }
    let rules = statements
        .iter()
        .map(|(ordinal, statement)| {
            let mut row = json!(Rules::resolve(
                step.meta.order_sensitive,
                cli.order_sensitive_default,
                statement,
                epsilon,
            ));
            row["statement"] = json!(ordinal);
            row
        })
        .collect::<Vec<_>>();
    json!({
        "step": step.query_number,
        "cleanup": step.meta.cleanup,
        "policy": StepPolicy::from_meta(&step.meta),
        "float_epsilon": epsilon,
        "rules": rules,
    })
}

/// Freeze the oracle before the first submission, including steps an early
/// failure may prevent from executing. Generated case names never enter it.
pub(crate) fn comparison(
    member: &Value,
    case: &SqlCase,
    cli: &crate::Cli,
    engines: &BTreeSet<Engine>,
    effective: &str,
) -> Result<Value> {
    let mut conditions = member["conditions"].clone();
    if let Some(map) = conditions.as_object_mut() {
        for name in ["explicit_only", "heavy", "sources"] {
            map.remove(name);
        }
    }
    let mut needs = Vec::new();
    if conditions["spark"] == true {
        needs.push("spark");
    }
    if conditions.get("case_input").is_some() {
        needs.push("hms");
    }
    if conditions.get("prepared_dataset").is_some() {
        needs.push("ready");
    }
    if conditions["reference_inputs"]
        .as_array()
        .is_some_and(|refs| refs.iter().any(|item| item == "trino-image"))
    {
        needs.push("trino");
    }
    let steps = case
        .steps
        .iter()
        .filter(|step| step.meta.mysql_native.is_none())
        .map(|step| step_comparison(step, cli))
        .collect::<Vec<_>>();
    let criteria = crate::run_inputs::fingerprint(&(
        CaseEvidence::requirements(case, engines),
        &steps,
        &member["source_sha256"],
        &member["expected_sha256"],
    ))?;
    Ok(
        json!({"requires":needs,"bindings":member["bindings"],"steps":steps,
        "effective_sha256":crate::run_inputs::fingerprint(&(effective,conditions,&member["query_timeout_secs"]))?,
        "criteria_sha256":criteria}),
    )
}

pub(crate) struct SuiteRecorder {
    pub writer: Arc<ResultsWriter>,
    pub config: SuiteConfig,
    pub lifecycle: String,
    pub start: Value,
    /// Engines this invocation runs. Each step narrows them by its own policy.
    engines: BTreeSet<Engine>,
    seen: Mutex<std::collections::BTreeSet<String>>,
}
impl SuiteRecorder {
    pub fn new(
        writer: Arc<ResultsWriter>,
        config: SuiteConfig,
        start: Value,
        engines: BTreeSet<Engine>,
    ) -> Self {
        Self {
            engines,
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
                let mut oracle = evidence.oracle(case, &self.engines, expected.as_deref());
                oracle["artifacts"] = json!(evidence.artifacts);
                if !evidence.mysql_native.is_empty() {
                    oracle["mysql_native"] = json!(evidence.mysql_native);
                }
                oracle
            },
            evidence.failure.clone(),
            evidence,
            reason,
        );
    }
    fn write_case(
        &self,
        outcome: &crate::CaseOutcome,
        oracle: Value,
        failure: Option<Value>,
        evidence: &CaseEvidence,
        reason: Option<&str>,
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
        let comparison = self.start["cases"]
            .as_array()
            .and_then(|cases| {
                cases
                    .iter()
                    .find(|member| member["case"] == outcome.case_id)
            })
            .and_then(|member| member.get("comparison"));
        let failure = failure.map(|mut value| {
            if value.get("primary_failure").is_none() && value.get("source").is_none() {
                value["source"] = json!("preparation");
            }
            value
        });
        self.writer.observe(json!({"kind":"case","suite":self.config.name,"case":outcome.case_id,"comparison":comparison,
            "lifecycle_id":self.lifecycle,"status":status,"reason":reason,"elapsed_ms":outcome.elapsed.as_millis(),
            "oracle":oracle,"failure":failure,"artifacts":artifacts,"diagnostics":evidence.diagnostics,"schedule":evidence.schedule,
            "golden_updates":evidence.golden_updates}));
    }
    pub fn load_failure(&self, failure: &crate::CaseLoadFailure) {
        let outcome = crate::CaseOutcome {
            case_id: failure.case_id.clone(),
            status: crate::CaseStatus::Fail,
            elapsed: Default::default(),
            log: String::new(),
        };
        self.write_case(&outcome,json!({"required":[],"executed":[],"expected_source":null}),Some(json!({"class":"load","error_code":null,"statement_index":null,"actual_digest":null,"error":failure.error})),&CaseEvidence::default(),Some("load_failed"));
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
            let evidence = CaseEvidence::default();
            self.write_case(
                &outcome,
                evidence.oracle(case, &self.engines, expected.as_deref()),
                None,
                &evidence,
                Some("suite_init_failed"),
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
                self.write_case(item,json!({"required":[],"executed":[],"expected_source":null}),Some(json!({"class":"load","error_code":null,"statement_index":null,"actual_digest":null,"error":load.error})),&CaseEvidence::default(),Some("load_failed"));
            } else if let Some(case) = ps.cases.iter().find(|c| c.case_id == item.case_id) {
                let expected = self
                    .config
                    .result_dir
                    .as_ref()
                    .map(|dir| crate::results::case_result_path(dir, &case.case_id));
                let evidence = CaseEvidence::default();
                self.write_case(
                    item,
                    evidence.oracle(case, &self.engines, expected.as_deref()),
                    None,
                    &evidence,
                    (!init_errors.is_empty()).then_some("suite_init_failed"),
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

/// Which engines and configuration one results file describes.
#[derive(Default)]
pub(crate) struct RunScope<'a> {
    /// The engines this invocation runs over all selected cases.
    pub engines: BTreeSet<Engine>,
    /// One side of a profile comparison, `{"name": VerifyProfile, "side":
    /// "baseline" | "off"}`. An ordinary run has none.
    pub verify_profile: Option<Value>,
    /// The image bound for a reference this run starts.
    pub reference_image: Option<&'a str>,
    /// What an already running reference said about itself.
    pub external_reference: Option<&'a ReferenceIdentity>,
}

impl RunScope<'_> {
    /// A started server reports its version only after launch. The `reference`
    /// record of each batch carries it.
    fn reference(&self) -> Value {
        if !self.engines.contains(&Engine::Trino) {
            return Value::Null;
        }
        match self.external_reference {
            Some(ReferenceIdentity::Connected { url, version }) => {
                json!({"image_id":null,"address":url,"version":version})
            }
            _ => json!({"image_id":self.reference_image,"address":null,"version":null}),
        }
    }
}

pub(crate) fn run_record(
    cli: &crate::Cli,
    root: &Path,
    config: Option<&Path>,
    suites: &[String],
    scope: &RunScope<'_>,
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
    let (server, topology) = if scope.engines.contains(&Engine::NovaRocks) {
        let binary = if cli.cluster_mode == crate::ClusterMode::AllInOne || cli.dry_run {
            None
        } else {
            Some(crate::cluster::discover_novarocks_binary(root)?)
        };
        (
            json!({"path":binary,"launched":if binary.is_none(){"external"}else{"novarocks-bin"}}),
            json!({"cluster_mode":match cli.cluster_mode {crate::ClusterMode::AllInOne=>"all-in-one",crate::ClusterMode::CrossProcess=>"cross-process"},"cluster_size":cli.cluster_size.unwrap_or(1),"launch_profile":match cli.cluster_launch_profile.unwrap_or(novarocks_cluster_harness::LaunchProfile::FaultScenario){novarocks_cluster_harness::LaunchProfile::FaultScenario=>"fault-scenario",novarocks_cluster_harness::LaunchProfile::Performance=>"performance"}}),
        )
    } else {
        (Value::Null, Value::Null)
    };
    Ok(
        json!({"kind":"run","schema":3,"sql_evidence_version":2,"attempt_id":format!("sql-{}-{}",now(),std::process::id()),"started_at":now(),
        "verification_run":verification_run()?,
        "source":{"commit":git(&["rev-parse","HEAD"])?,"dirty":!git(&["status","--porcelain","--untracked-files=all"])?.is_empty()},
        "platform":execution_platform()?,
        "runner":{"path":runner},
        "server":server,
        "config":{"path":config,"sha256":optional_hash(config)?},
        "topology":topology,
        "mode":crate::mode_name(cli.mode),
        "engines":scope.engines,
        "verify_profile":scope.verify_profile,
        "reference":scope.reference(),
        "ad_hoc":cli.sql.is_some(),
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

#[cfg(test)]
mod tests;
