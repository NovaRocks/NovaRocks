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

use std::fs;
use std::path::Path;
use std::process::Command;

use novarocks_server_application::app_config::NovaRocksConfig;
use novarocks_server_application::launch::{
    ResolvedServerLaunch, parse_launch_args, resolve_server_launch,
};

fn test_path(name: &str) -> String {
    let (_, module) = module_path!().split_once("::").unwrap();
    format!("{module}::{name}")
}

fn write_role(root: &Path, public: &str, sidecar: &str) -> anyhow::Result<()> {
    fs::write(
        root.join("node.properties"),
        format!(
            "node.environment=production\nnode.internal-address=localhost\nnode.data-dir={}\n",
            root.join("data").display(),
        ),
    )?;
    fs::write(root.join("config.properties"), public)?;
    fs::write(root.join("novarocks.properties"), sidecar)?;
    Ok(())
}

fn load(root: &Path) -> anyhow::Result<NovaRocksConfig> {
    let args = vec![
        "run".into(),
        "--etc-dir".into(),
        root.to_string_lossy().into_owned(),
    ];
    let args = parse_launch_args(&args)
        .map_err(anyhow::Error::msg)?
        .unwrap();
    let ResolvedServerLaunch::Fe(role) = resolve_server_launch(args)? else {
        panic!("expected prepared FE")
    };
    Ok(role.config)
}

#[test]
fn server_load_resolves_private_environment_references_without_secret_diagnostics()
-> anyhow::Result<()> {
    const ROLE_ROOT: &str = "NOVAROCKS_NWT1_ENV_REFERENCE_CONFIG";
    const SCENARIO: &str = "NOVAROCKS_NWT1_ENV_REFERENCE_SCENARIO";
    const SECRET: &str = "NOVAROCKS_NWT1_SHARED_SECRET";
    const ENTERED: &str = "private-role-environment";
    const CANARY: &str = "cfg3d-secret-canary-0123456789abcdef";
    if let Some(root) = std::env::var_os(ROLE_ROOT) {
        let scenario = std::env::var(SCENARIO)?;
        eprintln!("{ENTERED} {scenario}");
        let loaded = load(Path::new(&root));
        match scenario.as_str() {
            "whole" => assert_eq!(
                loaded?.native_trust.unwrap().shared_secret.expose_secret(),
                CANARY
            ),
            "mixed" => assert_eq!(
                loaded?.native_trust.unwrap().shared_secret.expose_secret(),
                format!("before:{CANARY}:after")
            ),
            "missing" => assert_refusal(loaded, "MissingEnvironment"),
            "empty" => assert_refusal(loaded, "at least 32 UTF-8 bytes"),
            "namespace" => assert_refusal(loaded, "UndeclaredNamespace"),
            other => panic!("unexpected reference scenario {other}"),
        }
        return Ok(());
    }
    for (scenario, reference, material) in [
        ("whole", "${ENV:NOVAROCKS_NWT1_SHARED_SECRET}", Some(CANARY)),
        (
            "mixed",
            "before:${ENV:NOVAROCKS_NWT1_SHARED_SECRET}:after",
            Some(CANARY),
        ),
        ("missing", "${ENV:NOVAROCKS_NWT1_SHARED_SECRET}", None),
        ("empty", "${ENV:NOVAROCKS_NWT1_SHARED_SECRET}", Some("")),
        (
            "namespace",
            "${UNDECLARED:NOVAROCKS_NWT1_SHARED_SECRET}",
            Some(CANARY),
        ),
    ] {
        let temp = tempfile::tempdir()?;
        write_role(
            temp.path(),
            &format!("internal-communication.shared-secret={reference}\n"),
            "",
        )?;
        let output = Command::new(std::env::current_exe()?)
            .arg("--exact")
            .arg(test_path(
                "server_load_resolves_private_environment_references_without_secret_diagnostics",
            ))
            .arg("--nocapture")
            .env(ROLE_ROOT, temp.path())
            .env(SCENARIO, scenario)
            .env_remove(SECRET)
            .envs(material.map(|value| (SECRET, value)))
            .output()?;
        let diagnostics = format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!diagnostics.contains(CANARY), "private reference leaked");
        let marker = format!("{ENTERED} {scenario}");
        assert!(
            diagnostics.lines().any(|line| line == marker),
            "missing {marker}"
        );
        assert!(
            output.status.success(),
            "{scenario} child failed\n{diagnostics}"
        );
    }
    Ok(())
}

fn assert_refusal(loaded: anyhow::Result<NovaRocksConfig>, expected: &str) {
    let error = match loaded {
        Ok(_) => panic!("invalid role directory resolved"),
        Err(error) => format!("{error:#}"),
    };
    assert!(
        error.contains(expected),
        "expected {expected:?}, got {error:?}"
    );
}

#[test]
fn tokio_environment_cannot_override_role_coordination_threads() -> anyhow::Result<()> {
    const ROOT: &str = "NOVAROCKS_TEST_COORDINATION_ROOT";
    const ENTERED: &str = "role-coordination-environment";
    if let Some(root) = std::env::var_os(ROOT) {
        eprintln!("{ENTERED}");
        assert_eq!(std::env::var("TOKIO_WORKER_THREADS")?, "7");
        let configured = load(Path::new(&root))?
            .runtime
            .coordination_runtime_worker_threads;
        assert_eq!(configured.get(), 2);
        let runtime = novarocks_coordination_runtime::CoordinationRuntime::new(
            configured,
            2 * 1024 * 1024,
            || {},
        )?;
        assert_eq!(runtime.executor().worker_threads(), 2);
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    write_role(
        temp.path(),
        "coordinator=true\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n",
        "novarocks.runtime.coordination-runtime-worker-threads=2\n",
    )?;
    let result = Command::new(std::env::current_exe()?)
        .arg("--exact")
        .arg(test_path(
            "tokio_environment_cannot_override_role_coordination_threads",
        ))
        .arg("--nocapture")
        .env(ROOT, temp.path())
        .env("TOKIO_WORKER_THREADS", "7")
        .output()?;
    assert!(
        String::from_utf8_lossy(&result.stderr)
            .lines()
            .any(|line| line == ENTERED),
        "{result:?}"
    );
    assert!(result.status.success(), "{result:?}");
    Ok(())
}
