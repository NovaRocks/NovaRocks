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
// Design: ADR-0323. Resolve only consumers in the selected invocation.
use crate::{FixtureEndpoints, RunnerConfig, results_record::digest};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{collections::BTreeMap, env, fs, path::Path, process::Command};

#[derive(Debug)]
pub(crate) struct InputCategory(pub &'static str);
impl std::fmt::Display for InputCategory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

#[derive(Default)]
pub(crate) struct Issues(Vec<Value>);
impl Issues {
    pub fn add(&mut self, suite: &str, case: &str, input: &str, category: &str) {
        self.0.push(
            json!({"unit":format!("sql-case:{suite}/{case}"),"category":category,"input":input}),
        );
    }

    pub fn publish(&self, preflight: bool) {
        let Some(path) = env::var_os("NOVA_SQL_INPUT_ISSUES") else {
            return;
        };
        let suite = env::var("NOVA_SQL_INPUT_SUITE").ok();
        let suffix = if preflight { "preparation.log" } else { "log" };
        let log = suite.as_ref().map(|name| format!("sql/{name}.{suffix}"));
        let record = json!({"schema":1,"suite":suite, "log":log,
            "invocation_id":env::var("NOVA_VERIFY_INVOCATION_ID").ok(),"issues":self.0});
        let write = || -> Result<()> {
            let file = fs::File::create_new(&path)?;
            serde_json::to_writer(file, &record)?;
            Ok(())
        };
        if let Err(error) = write() {
            eprintln!("Cannot retain SQL input issues: {error:#}");
        }
    }
}

pub(crate) fn client(
    root: &Path,
    args: &[&str],
    environment: &BTreeMap<String, String>,
) -> Result<String> {
    let result = Command::new("python3")
        .arg("-B")
        .arg(root.join("docker/iceberg-rest/sql_inputs.py"))
        .args(args)
        .envs(environment)
        .output()
        .context("run SQL fixture input check")?;
    if !result.status.success() {
        let category = match result.status.code() {
            Some(2) => "missing_input",
            Some(3) => "target_mismatch",
            _ => "service",
        };
        return Err(anyhow::anyhow!(
            "{} check failed: {}",
            args[0],
            String::from_utf8_lossy(&result.stderr).trim()
        ))
        .context(InputCategory(category));
    }
    let value = String::from_utf8(result.stdout)?.trim().to_string();
    ensure!(!value.is_empty(), "SQL input check omitted its binding");
    Ok(value)
}

pub(crate) fn environment(
    endpoints: &FixtureEndpoints,
    config: &mut RunnerConfig,
) -> BTreeMap<String, String> {
    let mut subprocess_environment = endpoints.project(config);
    for (target, projected) in [
        ("NOVA_ENV_REST_ENV_FILE", "NOVA_FIXTURE_SPARK_ENV_FILE"),
        (
            "NOVA_ENV_COMPOSE_PROJECT",
            "NOVA_FIXTURE_SPARK_COMPOSE_PROJECT",
        ),
        ("NOVA_ENV_COMPOSE_FILE", "NOVA_FIXTURE_SPARK_COMPOSE_FILE"),
        ("NOVA_ENV_COMPOSE_ENV", "NOVA_FIXTURE_SPARK_COMPOSE_ENV"),
        (
            "NOVA_ENV_COMPOSE_NETWORK",
            "NOVA_FIXTURE_SPARK_COMPOSE_NETWORK",
        ),
        (
            "NOVAROCKS_PAIMON_DOCKER_NETWORK",
            "NOVA_FIXTURE_SPARK_COMPOSE_NETWORK",
        ),
        ("NOVAROCKS_SPARK_DEFAULTS", "NOVA_FIXTURE_SPARK_DEFAULTS"),
    ] {
        if let Some(value) = subprocess_environment.get(projected).cloned() {
            subprocess_environment.insert(target.into(), value);
        }
    }
    subprocess_environment
}

pub(crate) type Bindings = BTreeMap<String, BTreeMap<String, String>>;

/// Only an opted-in reset splits the preflight and the actual binding across processes.
pub(crate) fn confirm_reset(
    preflight: bool,
    bindings: &Bindings,
    target: &str,
    issues: &mut Issues,
) -> Result<()> {
    let Some(path) = env::var_os("NOVA_SQL_RESET_BINDINGS") else {
        return Ok(());
    };
    ensure!(!target.is_empty(), "reset has no checked exclusive fixture");
    let exclusive: Value = serde_json::from_str(target)?;
    let value = json!({"exclusive":exclusive,"members":bindings});
    if preflight {
        serde_json::to_writer(fs::File::create_new(path)?, &value)?;
    } else {
        let previous: Value = serde_json::from_reader(fs::File::open(path)?)?;
        if previous != value {
            for (id, binding) in bindings {
                if previous["members"][id] != json!(binding)
                    && let Some((suite, case)) = id.split_once('/')
                {
                    issues.add(suite, case, "binding", "target_mismatch");
                }
            }
            anyhow::bail!("SQL targets changed after exclusive preflight")
        }
    }
    Ok(())
}

pub(crate) fn fingerprint(value: &impl serde::Serialize) -> Result<String> {
    Ok(digest(&serde_json::to_vec(value)?))
}

/// Compare resolved physical inputs, not the paths of unrelated fixture helpers.
pub(crate) fn effective_batch(
    config: &Value,
    projected: &BTreeMap<String, String>,
    external_fixture: bool,
) -> Result<String> {
    let endpoints = projected
        .iter()
        .filter(|(name, _)| name.starts_with("AWS_S3_") || name.starts_with("NOVAROCKS_ICEBERG_"))
        .collect::<BTreeMap<_, _>>();
    let client = config["environment"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(name, _)| {
            name.starts_with("NOVAROCKS_SQL_TEST_")
                || name.as_str() == "NOVAROCKS_STARTUP_TIMEOUT_SECS"
        })
        .collect::<BTreeMap<_, _>>();
    // A proven external fixture allocates its own listener on each launch.
    let mut cli = config["cli"].clone();
    if external_fixture && let Some(args) = cli.as_object_mut() {
        args.remove("trino_port");
    }
    fingerprint(&(
        &config["source_hashes"]["harness"],
        &config["role_environment"],
        &config["cluster_values"],
        &config["client_capabilities"],
        cli,
        client,
        endpoints,
    ))
}

/// Select configured values before allocating per-run schemas and proxy ports.
pub(crate) fn member_config(
    batch: &str,
    values: &std::collections::HashMap<String, String>,
    suite: &crate::SuiteConfig,
    case: &Value,
) -> Result<String> {
    static PLACEHOLDER: std::sync::LazyLock<regex::bytes::Regex> =
        std::sync::LazyLock::new(|| regex::bytes::Regex::new(r"\$\{([A-Za-z0-9_.-]+)\}").unwrap());
    let mut used = BTreeMap::new();
    for path in [
        suite.init_sql.as_deref(),
        suite.cleanup_sql.as_deref(),
        case["source"].as_str().map(Path::new),
        case["expected"]
            .as_str()
            .map(Path::new)
            .filter(|_| !case["expected_sha256"].is_null()),
    ]
    .into_iter()
    .flatten()
    {
        let bytes = fs::read(path)?;
        let engine;
        let content = if case["source"].as_str().map(Path::new) == Some(path) {
            engine = crate::parser::engine_source(std::str::from_utf8(&bytes)?)?;
            engine.as_bytes()
        } else {
            &bytes
        };
        for capture in PLACEHOLDER.captures_iter(content) {
            let key = std::str::from_utf8(&capture[1])?;
            if let Some((name, value)) = values.get_key_value(key) {
                used.insert(name, value);
            }
        }
    }
    fingerprint(&(batch, used))
}
