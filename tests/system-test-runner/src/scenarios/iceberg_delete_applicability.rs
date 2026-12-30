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

//! Verification of independently generated Iceberg delete fixtures.

use super::connector::{
    await_resource_convergence, connector_reader_environment, require_three_backends,
    resource_baseline,
};
use super::mv_uea7::{
    install_role_local_catalogs, require_preconfigured_catalog, role_local_rest_catalog,
};
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::CrossProcessConfigOverlay;
use novarocks_cluster_harness::delayed_s3::{DelayedS3Config, DelayedS3Proxy};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

const ACCESS_ENV: &str = "NOVAROCKS_UEA4G_FIXTURE_ACCESS";
const SECRET_ENV: &str = "NOVAROCKS_UEA4G_FIXTURE_SECRET";
pub(super) const CATALOG: &str = "uea4g_native";

pub(super) struct GeneratedDeleteReceipt {
    pub(super) path: PathBuf,
    pub(super) sha256: String,
    pub(super) value: Value,
}

struct Fixture {
    rest: IsolatedIcebergRestFixture,
    input: Option<PreparedInput>,
}

struct PreparedInput {
    corpus: GeneratedDeleteReceipt,
    anomaly: GeneratedDeleteReceipt,
    proxy: DelayedS3Proxy,
}

#[derive(Default)]
pub(super) struct IcebergDeleteApplicability {
    fixture: Mutex<Option<Fixture>>,
}

const DELETE_PRODUCER: &str = "tests/sql/fixtures/iceberg-delete-applicability/run.sh";

pub(super) fn delete_producer_inputs() -> [OwnedInput; 4] {
    [
        DELETE_PRODUCER,
        "tests/sql/fixtures/iceberg-delete-applicability/generate.scala",
        "tests/sql/fixtures/iceberg-delete-applicability/corpus.scala",
        "tests/sql/fixtures/iceberg-delete-applicability/validate_receipts.py",
    ]
    .map(|path| OwnedInput {
        path: path.into(),
        kind: InputKind::Container,
    })
}

/// Invoke the existing Spark producer against the exact private publication.
/// On failure, the caller settles the private project before returning.
pub(super) fn produce_delete_receipt(
    rest: &IsolatedIcebergRestFixture,
    root: &Path,
    deadline: std::time::Instant,
    mode: &str,
) -> Result<GeneratedDeleteReceipt> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    crate::scenario::check_scenario_deadline(deadline)?;
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let program = repo.join(DELETE_PRODUCER);
    let output = root.join(format!("delete-{mode}-input"));
    let env_file = rest.runtime_env_file()?;
    let namespace = format!("uea4g_{}", mode.replace('-', "_"));
    let mut command = ManagedCommand::new("bash");
    command
        .arg(&program)
        .args(["--mode", mode, "--namespace", &namespace, "--output"])
        .arg(&output)
        .env("NOVA_ENV_REST_ENV_FILE", &env_file)
        .env("NOVAROCKS_WORKSPACE_ROOT", rest.workspace_root())
        .env_remove("NOVAROCKS_SPARK_EXTRA_DEFAULTS")
        .terminate_at(deadline, deadline + std::time::Duration::from_secs(20));
    fs::write(
        root.join(format!("delete-{mode}-producer-command.json")),
        serde_json::to_vec_pretty(&json!({
            "script": program, "mode": mode, "namespace": namespace, "output": output,
            "private_environment": env_file,
            "workspace": rest.workspace_root(),
        }))?,
    )?;
    let outcome = capture_command_until(
        command,
        fs::File::create(root.join(format!("delete-{mode}-producer.stdout")))?,
        fs::File::create(root.join(format!("delete-{mode}-producer.stderr")))?,
        deadline,
    )?;
    fs::write(
        root.join(format!("delete-{mode}-producer-exit.json")),
        serde_json::to_vec_pretty(&json!({
            "exit": outcome.output.status.code(),
            "timed_out": outcome.timed_out,
            "group_exit_observed": outcome.group_exit_observed(),
            "failures": outcome.failures,
        }))?,
    )?;
    ensure!(
        outcome.output.status.success()
            && !outcome.timed_out
            && outcome.group_exit_observed()
            && outcome.failures.is_empty(),
        "private delete {mode} producer failed; diagnostics={}",
        outcome.diagnostic_root().display(),
    );
    let path = output.join("receipt.json");
    let bytes = fs::read(&path)?;
    let value: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        value["mode"] == mode
            && value
                .pointer("/runtime/requested_warehouse")
                .and_then(Value::as_str)
                == Some(rest.endpoints().rest_warehouse.as_str()),
        "delete receipt is from a different producer or warehouse"
    );
    outcome.release_diagnostics()?;
    Ok(GeneratedDeleteReceipt {
        path,
        sha256: format!("{:x}", Sha256::digest(bytes)),
        value,
    })
}

/// A missing or delayed request is evidence only when every role reads the source.
pub(super) fn source_read_properties() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("fs.cache.enabled".into(), "false".into()),
        ("iceberg.metadata-cache.enabled".into(), "false".into()),
    ])
}

pub(super) fn delete_launch_config(
    root: &Path,
    rest: &IsolatedIcebergRestFixture,
    cache: bool,
    s3_endpoint: &str,
) -> Result<ScenarioLaunchConfig> {
    delete_launch_with_properties(root, rest, cache, s3_endpoint, BTreeMap::new())
}

pub(super) fn delete_launch_with_properties(
    root: &Path,
    rest: &IsolatedIcebergRestFixture,
    cache: bool,
    s3_endpoint: &str,
    properties: BTreeMap<String, String>,
) -> Result<ScenarioLaunchConfig> {
    delete_catalogs(root, rest, cache, s3_endpoint, [(CATALOG, properties)])
}

pub(super) fn delete_catalogs(
    root: &Path,
    rest: &IsolatedIcebergRestFixture,
    cache: bool,
    s3_endpoint: &str,
    catalogs: impl IntoIterator<Item = (&'static str, BTreeMap<String, String>)>,
) -> Result<ScenarioLaunchConfig> {
    let mut config_overlay = CrossProcessConfigOverlay::default();
    if cache {
        super::connector::apply_reader_cache(root, &mut config_overlay)?;
    }
    let identity = rest.static_s3_identity();
    let mut child = connector_reader_environment();
    for role in [&mut child.fe, &mut child.be] {
        role.insert(ACCESS_ENV.to_owned(), identity.access_key_id.clone());
        role.insert(SECRET_ENV.to_owned(), identity.secret_access_key.clone());
    }
    let mut launch = ScenarioLaunchConfig {
        child_environment: child,
        config_overlay,
        ..Default::default()
    };
    let endpoints = rest.endpoints();
    let definitions = catalogs
        .into_iter()
        .map(|(name, mut properties)| {
            if cache {
                properties.insert("fs.cache.enabled".into(), "true".into());
            }
            role_local_rest_catalog(
                name,
                &endpoints.rest_uri,
                &endpoints.rest_warehouse,
                s3_endpoint,
                (ACCESS_ENV, SECRET_ENV),
                properties,
            )
        })
        .collect::<Vec<_>>();
    install_role_local_catalogs(root, &mut launch, &definitions)?;
    Ok(launch)
}

pub(super) fn table_name(raw: &str) -> Result<String> {
    let parts: Vec<_> = raw.split('.').collect();
    ensure!(parts.len() == 3 && parts.iter().all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')), "fixture table must contain three exact identifiers");
    Ok(format!("{CATALOG}.{}.{}", parts[1], parts[2]))
}
type ExpectedRow = (Option<i64>, Option<i64>, Option<String>);

fn row_bag(case: &Value) -> Result<Vec<ExpectedRow>> {
    Ok(serde_json::from_value(
        case["independent_expected_rows"].clone(),
    )?)
}

async fn immutable_artifacts(
    rest: &IsolatedIcebergRestFixture,
    input: &PreparedInput,
) -> Result<novarocks_iceberg::iceberg::io::FileIO> {
    immutable_input_artifacts(rest, &[&input.corpus, &input.anomaly]).await
}

pub(super) async fn immutable_input_artifacts(
    rest: &IsolatedIcebergRestFixture,
    receipts: &[&GeneratedDeleteReceipt],
) -> Result<novarocks_iceberg::iceberg::io::FileIO> {
    use novarocks_connector_types::{StaticCredentialReference, StorageAccessDomainId};
    use novarocks_fs::{
        FileCancellation, FileIdentity, FileReadRange, FsAccessResolver, ObjectStoreAccessContext,
        ObjectStoreConfig, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions, SecretValue,
    };
    let identity = rest.static_s3_identity();
    let endpoint = &rest.endpoints().minio_endpoint;
    let io = novarocks_iceberg::iceberg::io::FileIO::new_with_memory();
    let provider_pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())?;
    let config = ObjectStoreConfig {
        endpoint: endpoint.clone(),
        access_key_id: SecretValue::new(identity.access_key_id),
        access_key_secret: SecretValue::new(identity.secret_access_key),
        session_token: None,
        enable_path_style_access: Some(true),
        region: Some("us-east-1".to_owned()),
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    };
    let credential_reference = StaticCredentialReference::try_new("uea4g-immutable-fixture", "v1")?;
    // Fixture access identity is independent of execution fault-domain admission.
    let domain = StorageAccessDomainId::from_bytes(Sha256::digest(endpoint.as_bytes()).into());
    let mut verified = std::collections::BTreeMap::new();
    let inventories = receipts
        .iter()
        .map(|receipt| {
            receipt.value["artifacts"]
                .as_array()
                .context("missing artifact inventory")
        })
        .collect::<Result<Vec<_>>>()?;
    for artifact in inventories.into_iter().flatten() {
        let path = artifact["path"].as_str().context("artifact path absent")?;
        let size = artifact["size"].as_u64().context("artifact size absent")?;
        let hash = artifact["sha256"]
            .as_str()
            .context("artifact digest absent")?;
        if let Some(previous) = verified.insert(path.to_owned(), (size, hash.to_owned())) {
            ensure!(
                previous == (size, hash.to_owned()),
                "artifact inventory conflict for {path}"
            );
            continue;
        }
        let (_bucket, _key) = path
            .strip_prefix("s3://")
            .context("artifact must be S3")?
            .split_once('/')
            .context("artifact lacks bucket/key")?;
        let file = FsAccessResolver::new().resolve_location(
            domain,
            path,
            Some(ObjectStoreAccessContext::for_static(
                config.endpoint_config(),
                credential_reference.clone(),
                config.secret_material(),
                &provider_pool,
            )),
        )?;
        let bytes = file
            .bind(0, FileIdentity::new(path, size, None))?
            .read(FileReadRange::WholeFile, &FileCancellation::new())
            .await?;
        ensure!(
            bytes.len() as u64 == size && format!("{:x}", Sha256::digest(&bytes)) == hash,
            "immutable artifact bytes changed: {path}"
        );
        io.new_output(path)?.write(bytes).await?;
    }
    Ok(io)
}

impl Scenario for IcebergDeleteApplicability {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.delete-read")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_programs(&["python3"])
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(crate::scenarios::declarations::PRIVATE_REST_SPARK)
            .with_observation(ScenarioObservation::DuringExecution(
                "Bind the original delete applicability oracle and connector read observations",
            ));
        declaration.owned_inputs.extend(delete_producer_inputs());
        declaration.owned_inputs.extend([
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/iceberg_delete_oracle.rs".into(),
                kind: InputKind::Container,
            },
            OwnedInput {
                path: "tests/sql/fixtures/iceberg-delete-applicability/avro.scala".into(),
                kind: InputKind::Container,
            },
            OwnedInput {
                path: "tests/sql/fixtures/iceberg-delete-applicability/anomalies.scala".into(),
                kind: InputKind::Member,
            },
        ]);
        declaration
    }

    fn name(&self) -> &'static str {
        "connector/iceberg-delete-applicability"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("delete fixture lock poisoned"))?;
        ensure!(slot.is_none(), "delete fixture launched more than once");
        let rest = IsolatedIcebergRestFixture::start_with_spark_until(root, deadline)?;
        let fixture = slot.insert(Fixture { rest, input: None });
        let rest = &fixture.rest;
        fs::write(
            root.join("delete-fixture-runtime.json"),
            serde_json::to_vec_pretty(&rest.runtime_identity()?)?,
        )?;
        let corpus = produce_delete_receipt(rest, root, deadline, "corpus")?;
        let anomaly = produce_delete_receipt(rest, root, deadline, "anomalies")?;
        let cases = corpus.value["cases"]
            .as_array()
            .context("missing corpus cases")?;
        ensure!(
            cases.len() == 23
                && cases
                    .iter()
                    .all(|case| case["independent_oracle_matched"] == true
                        && case["java_row_read"]["status"] == "success"),
            "corpus must publish all 23 independently verified cases"
        );
        let proxy = DelayedS3Proxy::start(DelayedS3Config {
            downstream: rest.endpoints().minio_endpoint.clone(),
            delay: Duration::ZERO,
        })?;
        for (index, artifact) in corpus.value["artifacts"]
            .as_array()
            .context("missing corpus artifacts")?
            .iter()
            .enumerate()
        {
            let path = artifact["path"].as_str().context("artifact path absent")?;
            let key = path
                .strip_prefix("s3://")
                .context("fixture object must be S3")?;
            proxy.label_object(&format!("/{key}"), &format!("corpus_{index}"))?;
        }
        let input = fixture.input.insert(PreparedInput {
            corpus,
            anomaly,
            proxy,
        });
        delete_launch_with_properties(
            root,
            &fixture.rest,
            false,
            input.proxy.endpoint(),
            source_read_properties(),
        )
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("fixture lock poisoned"))?;
        let fixture = slot.as_ref().context("missing delete fixture")?;
        let input = fixture
            .input
            .as_ref()
            .context("missing prepared delete input")?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (closure_summary, anomaly_closure_summary) = runtime.block_on(async {
            let file_io = immutable_artifacts(&fixture.rest, input).await?;
            let corpus = super::iceberg_delete_oracle::verify_receipt(
                &input.corpus.path,
                file_io.clone(),
                &context.scenario_root().join("closure-corpus"),
            )
            .await?;
            let anomaly = super::iceberg_delete_oracle::verify_receipt(
                &input.anomaly.path,
                file_io,
                &context.scenario_root().join("closure-anomaly"),
            )
            .await?;
            Ok::<_, anyhow::Error>((corpus, anomaly))
        })?;
        context.remaining("connect delete oracle session")?;
        let mut connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        require_preconfigured_catalog(&mut connection, CATALOG, context.deadline())?;
        ensure!(
            closure_summary.invalid_float_keys.len() == 2,
            "expected two verified invalid equality descriptors"
        );
        let mut rejected = Vec::new();
        let mut observations = Vec::new();
        for case in input.corpus.value["cases"]
            .as_array()
            .context("missing corpus cases")?
        {
            let table = table_name(case["table"].as_str().context("case table missing")?)?;
            let snapshot = case["snapshot"].as_i64().context("snapshot missing")?;
            let query = format!("SELECT id,p,value FROM {table} FOR VERSION AS OF {snapshot}");
            let label = case["case"].as_str().context("missing case name")?;
            if closure_summary.invalid_float_keys.contains(label) {
                let failure = connection
                    .execute(&query)
                    .expect_err("invalid floating equality key");
                let StatementFailure::Trino(error) = &failure else {
                    anyhow::bail!("{label}: {failure}")
                };
                ensure!(
                    error.error_name == "GENERIC_USER_ERROR"
                        && error.error_type == "USER_ERROR"
                        && error
                            .message
                            .contains(super::iceberg_delete_oracle::FLOAT_KEY_DIAGNOSTIC),
                    "{label}: {error:?}"
                );
                rejected.push(
                    json!({"case":label,"snapshot":snapshot,"metadata":case["metadata"],
                    "java_row_read":case["java_row_read"],"sql_error":error}),
                );
                continue;
            }
            let mut actual = read_row_bag(&connection.execute(&query)?)?;
            let mut expected = row_bag(case)?;
            actual.sort();
            expected.sort();
            ensure!(
                actual == expected,
                "row bag differs from independent oracle for {}: actual={actual:?}, expected={expected:?}",
                case["case"]
            );
            observations.push(json!({"case":case["case"],"snapshot":snapshot,"metadata":case["metadata"],"row_bag":actual}));
        }
        ensure!(
            rejected.len() == 2 && observations.len() == 21,
            "incomplete delete corpus observations"
        );
        await_resource_convergence(context, &baseline, "delete applicability reads")?;
        let events = input.proxy.take_event_log()?.into_iter().map(|e| json!({"kind":format!("{:?}",e.kind),"request_id":e.request_id,"connection_id":e.connection_id,"elapsed_ms":e.elapsed_millis,"method":e.method.as_str(),"object_id":e.object_id,"range":e.range,"bytes":e.bytes})).collect::<Vec<_>>();
        ensure!(
            input.proxy.snapshot().event_overflow == 0,
            "proxy object evidence overflowed"
        );
        fs::write(
            context.scenario_root().join("delete-oracle.json"),
            serde_json::to_vec_pretty(&json!({
                "corpus_receipt": input.corpus.path, "corpus_sha256": input.corpus.sha256,
                "anomaly_receipt": input.anomaly.path, "anomaly_sha256": input.anomaly.sha256,
                "closure_oracle": closure_summary, "anomaly_closure_oracle": anomaly_closure_summary,
                "observations": observations, "invalid_float_key_rejections": rejected, "resource_converged": true, "object_reads": events,
            }))?,
        )?;
        context.action("verified 21 delete row bags and two invalid floating equality keys with object-range and resource-exit evidence");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("delete fixture lock poisoned"))?
            .take();
        if let Some(Fixture { mut rest, input }) = fixture {
            drop(input);
            rest.shutdown()?;
        }
        Ok(())
    }
}

fn read_row_bag(result: &StatementResult) -> Result<Vec<ExpectedRow>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 3,
        "delete row bag expected its three columns: {result:?}"
    );
    for column in &result.columns[..2] {
        ensure!(
            matches!(
                column.type_signature.raw_type.as_str(),
                "tinyint" | "smallint" | "integer" | "bigint"
            ) && column.type_signature.arguments.is_empty(),
            "delete row bag expected a declared integer column: {column:?}"
        );
    }
    ensure!(
        result.columns[2].type_signature.raw_type == "varchar",
        "delete row bag expected its text value column: {:?}",
        result.columns[2]
    );
    fn integer(value: &TrinoValue) -> Result<Option<i64>> {
        match value {
            TrinoValue::Null => Ok(None),
            TrinoValue::Integer(n) => Ok(Some(*n)),
            value => anyhow::bail!("delete row bag has a non-integer cell: {value:?}"),
        }
    }
    result
        .rows
        .iter()
        .map(|row| {
            let [id, partition, value] = row.as_slice() else {
                anyhow::bail!("delete row bag has the wrong width: {row:?}");
            };
            let value = match value {
                TrinoValue::Null => None,
                TrinoValue::Text(s) => Some(s.clone()),
                value => anyhow::bail!("delete row bag has a non-text value: {value:?}"),
            };
            Ok((integer(id)?, integer(partition)?, value))
        })
        .collect()
}
pub(super) fn with_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => {
            Err(primary.context(format!("delete oracle cleanup failed: {cleanup:#}")))
        }
    }
}
