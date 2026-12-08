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
use std::time::{Duration, Instant};

use novarocks_server_application::app_config::{ApplicationConfig, NovaRocksConfig};
use novarocks_server_application::launch::{
    ResolvedServerLaunch, parse_launch_args, resolve_server_launch,
};
use novarocks_state_store::{
    CommitOutcome, Key, Precondition, StateStoreOpenRequest, StateStoreProviderFactory, Value,
};
use novarocks_state_store_runtime::StateStoreRunPolicy;
use novarocks_state_store_sqlite::{SQLITE_STATE_STORE_DESCRIPTOR, SqliteStateStoreContribution};

fn write_role(root: &Path, public: &str, sidecar: &str) -> anyhow::Result<()> {
    fs::write(
        root.join("node.properties"),
        format!(
            "node.environment=production\nnode.internal-address=localhost\nnode.data-dir={}\n",
            root.join("data").display(),
        ),
    )?;
    fs::write(root.join("config.properties"), public)?;
    fs::write(
        root.join("novarocks.properties"),
        format!("novarocks.local-client.port=0\n{sidecar}"),
    )?;
    Ok(())
}

fn load(root: &Path) -> anyhow::Result<NovaRocksConfig> {
    load_from(root, None)
}

fn load_from(root: &Path, data_override: Option<&Path>) -> anyhow::Result<NovaRocksConfig> {
    let mut args = vec![
        "run".into(),
        "--etc-dir".into(),
        root.to_string_lossy().into_owned(),
    ];
    if let Some(path) = data_override {
        args.extend(["--data-dir".to_owned(), path.display().to_string()]);
    }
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
    const CANARY: &str = "cfg3d-secret-canary-0123456789abcdef";
    if let Some(root) = std::env::var_os(ROLE_ROOT) {
        let loaded = load(Path::new(&root));
        match std::env::var(SCENARIO)?.as_str() {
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
            .arg("role_state_store::server_load_resolves_private_environment_references_without_secret_diagnostics")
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
        assert!(
            output.status.success(),
            "{scenario} child failed\n{diagnostics}"
        );
        assert!(!diagnostics.contains(CANARY), "private reference leaked");
    }
    Ok(())
}

const SECRET_CONFIG: &str =
    "internal-communication.shared-secret=0123456789abcdef0123456789abcdef\n";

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
fn sqlite_refuses_remote_providers_and_retired_storage_settings() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    for setting in [
        "novarocks.state-store.provider=mysql",
        "novarocks.state-store.deployment-owner=fe-a",
        "novarocks.foundationdb-client.disable-multi-version-client=true",
        "novarocks.state-store.history-retention.max-age-secs=3600",
        "novarocks.state-store.limits.runner-max-attempts=3",
        "novarocks.state-store.limits.transaction-deadline-ms=1500",
    ] {
        write_role(temp.path(), SECRET_CONFIG, setting)?;
        assert_refusal(load(temp.path()), setting.split_once('=').unwrap().0);
        assert!(!temp.path().join("data").exists());
    }
    Ok(())
}

#[test]
fn storage_limits_and_application_policy_are_configured_apart() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    write_role(
        temp.path(),
        SECRET_CONFIG,
        concat!(
            "novarocks.state-store.path=meta/frontend-state.sqlite\n",
            "novarocks.state-store.cluster-id=cluster-alpha\n",
            "novarocks.state-store.limits.max-transaction-operations=100\n",
            "novarocks.state-store.limits.transaction-timeout-ms=1500\n",
            "novarocks.application.state-store-policy.max-attempts=2\n",
            "novarocks.application.state-store-policy.operation-timeout-ms=900\n",
        ),
    )?;
    let loaded = load(temp.path())?;
    let sqlite = loaded.state_store.as_ref().unwrap();
    assert_eq!(
        sqlite.store.path,
        temp.path().join("data/meta/frontend-state.sqlite")
    );
    assert_eq!(sqlite.store.cluster_id, "cluster-alpha");
    assert_eq!(sqlite.store.limits.max_transaction_operations, Some(100));
    assert_eq!(sqlite.store.limits.transaction_timeout_ms, Some(1500));
    let policy = loaded.application.state_store_policy.resolve()?;
    assert_eq!(policy.max_attempts(), 2);
    assert_eq!(policy.operation_timeout(), Duration::from_millis(900));
    assert!(!temp.path().join("data").exists());
    Ok(())
}

#[test]
fn invalid_policy_is_refused_during_preflight() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    for setting in [
        "max-attempts=0",
        "max-attempts=99",
        "operation-timeout-ms=0",
        "operation-timeout-ms=60000",
    ] {
        write_role(
            temp.path(),
            SECRET_CONFIG,
            &format!("novarocks.application.state-store-policy.{setting}"),
        )?;
        assert_refusal(load(temp.path()), "InvalidApplicationConfig");
    }
    Ok(())
}

#[tokio::test]
async fn literal_launcher_root_and_default_sqlite_identity_reach_the_original_owner()
-> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    write_role(temp.path(), SECRET_CONFIG, "")?;
    let literal = temp.path().join("${ENV:DATA_ROOT}");
    fs::write(
        temp.path().join("node.properties"),
        format!(
            "node.environment=production\nnode.internal-address=localhost\nnode.data-dir={}\n",
            literal.display(),
        ),
    )?;
    let prepared = load(temp.path())?;
    let sqlite = &prepared.state_store.as_ref().unwrap().store;
    let path = literal.join("novarocks/frontend-state.sqlite");
    assert_eq!(sqlite.path, path);
    assert_eq!(sqlite.cluster_id, "default");
    assert_eq!(prepared.application, ApplicationConfig::default());
    assert_eq!(
        prepared.application.state_store_policy.resolve()?,
        StateStoreRunPolicy::default()
    );
    assert!(!path.exists(), "preflight must not open SQLite");

    for cluster in ["default", "other", "default"] {
        let opened = Box::new(SqliteStateStoreContribution::new(path.clone()).into_factory())
            .open(StateStoreOpenRequest {
                cluster_id: cluster.to_owned(),
                limits: SQLITE_STATE_STORE_DESCRIPTOR.capacity.limits(),
                deadline: Instant::now() + Duration::from_secs(5),
            })
            .await;
        if cluster == "default" {
            opened?
                .shutdown(Instant::now() + Duration::from_secs(5))
                .await?;
        } else {
            let error = opened
                .err()
                .expect("SQLite must keep its original cluster identity");
            assert_eq!(
                error.kind(),
                novarocks_state_store::StateStoreErrorKind::InvalidConfiguration
            );
        }
    }
    assert!(path.is_file());
    assert!(!temp.path().join("data").exists());
    Ok(())
}

#[tokio::test]
async fn launcher_selected_paths_reopen_the_original_sqlite_records() -> anyhow::Result<()> {
    let temporary = tempfile::tempdir()?;
    let etc = temporary.path();
    let selected = etc.join("selected");
    let moved = etc.join("moved");
    let explicit = etc.join("absolute.sqlite");
    for (setting, relative) in [
        (None, Some("novarocks/frontend-state.sqlite")),
        (
            Some("etc/relative.sqlite".to_owned()),
            Some("etc/relative.sqlite"),
        ),
        (Some(explicit.display().to_string()), None),
    ] {
        let sidecar = setting.map_or_else(String::new, |path| {
            format!("novarocks.state-store.path={path}")
        });
        write_role(etc, SECRET_CONFIG, &sidecar)?;
        let resolve = |data: &Path| -> anyhow::Result<_> {
            Ok(load_from(etc, Some(data))?.state_store.unwrap().store)
        };
        let first = resolve(&selected)?;
        let expected = relative.map_or_else(|| explicit.clone(), |file| selected.join(file));
        assert_eq!(first.path, expected);
        assert_eq!(
            resolve(&moved)?.path,
            relative.map_or_else(|| explicit.clone(), |file| moved.join(file))
        );
        assert!(
            !expected.exists(),
            "preview must not create the selected database"
        );
        let open = |path, cluster_id| {
            Box::new(SqliteStateStoreContribution::new(path).into_factory()).open(
                StateStoreOpenRequest {
                    cluster_id,
                    limits: SQLITE_STATE_STORE_DESCRIPTOR.capacity.limits(),
                    deadline: Instant::now() + Duration::from_secs(5),
                },
            )
        };
        let mut instance = open(first.path, first.cluster_id).await?;
        let store = instance.state_store().unwrap();
        let identity = store.identity().await?;
        let key = Key::try_from(bytes::Bytes::from_static(b"launcher-path-test"))?;
        let value = Value::try_from(bytes::Bytes::from_static(b"durable record"))?;
        let (attempt, observation) = store.attempts().reserve()?;
        let mut txn = store.begin_write(attempt, "launcher path test").await?;
        txn.put(key.clone(), value.clone(), Precondition::Any)
            .await?;
        assert!(matches!(txn.commit().await, CommitOutcome::Committed(_)));
        drop(observation);
        drop(store);
        instance
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await?;

        let successor = resolve(&selected)?;
        let mut instance = open(successor.path, successor.cluster_id).await?;
        let store = instance.state_store().unwrap();
        assert_eq!(store.identity().await?, identity);
        let mut txn = store.begin_read().await?;
        assert_eq!(txn.get(&key).await?.unwrap().value, value);
        txn.abort().await?;
        drop(store);
        instance
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await?;
    }
    Ok(())
}
