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

//! Managed object writes against the live shared MinIO. The fixture owns a
//! private scratch range and the proxy records real HTTP outcomes before
//! independently checking publication, object content and ownership.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::s3_write_fault::{
    AckTarget, ReadbackPause, S3Operation, S3WriteEvent, S3WriteFault,
};
use novarocks_cluster_harness::{QueryExecutionResourceSnapshot, TestClusterOwner};
use novarocks_fs::{
    ConditionalCreateOutcome, FileCancellation, FsAccessHandle, FsAccessResolver,
    ObjectStoreAccessContext, ObjectStoreConfig, ObjectStoreProviderPool,
    ObjectStoreProviderPoolOptions, SecretValue,
};
use novarocks_spi::connector::{StaticCredentialReference, StorageAccessDomainId};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256, Sha512};

use crate::actors::sql::{self, SqlSession, StatementFailure};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioHeavyReason,
    ScenarioLaunchConfig,
};

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::iceberg_delete_applicability::{CATALOG, delete_launch_config};
use super::mv_uea7::require_preconfigured_catalog;
use super::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use super::writer_statement_actor::{WriterActor, combine};

const RETRIES: usize = 3;
const RETRY_MIN_MS: u64 = 20;
const RETRY_MAX_MS: u64 = 100;
const REQUEST_TIMEOUT_MS: u64 = 20_000;
const IO_TIMEOUT_MS: u64 = 10_000;
const SOURCE: &str = "managed_objects.managed_input";
const FAILED_CTAS: &str = "managed_objects.failed_ctas";
const CANCELED_CTAS: &str = "managed_objects.canceled_ctas";
const CTAS_FAULT: &str = "connector-write-root-read-after-prefix-failure";
const CTAS_HOLD: &str = "connector-write-append-hold";
const WRITER_EGRESS_FAULT: &str = "connector-write-writer-failure";
const READBACK_FAULTS: [ReadbackFault; 4] = [
    ReadbackFault::WrongDigest,
    ReadbackFault::MissingObject,
    ReadbackFault::ReadRejected,
    ReadbackFault::MissingEtag,
];

#[derive(Clone, Copy, Debug)]
enum ReadbackFault {
    WrongDigest,
    MissingObject,
    ReadRejected,
    MissingEtag,
}

impl ReadbackFault {
    fn sql(self) -> String {
        let id = match self {
            Self::WrongDigest => 101,
            Self::MissingObject => 102,
            Self::ReadRejected => 103,
            Self::MissingEtag => 104,
        };
        format!("INSERT INTO {CATALOG}.{SOURCE} VALUES ROW({id})")
    }

    fn pause(self) -> Option<ReadbackPause> {
        match self {
            Self::WrongDigest | Self::MissingObject => Some(ReadbackPause::BeforeHead),
            Self::ReadRejected => Some(ReadbackPause::AfterHead),
            Self::MissingEtag => None,
        }
    }
}

struct Fixture {
    root: PathBuf,
    rest: IsolatedIcebergRestFixture,
    proxy: S3WriteFault,
}

#[derive(Default)]
pub(super) struct ManagedOutputStorage {
    fixture: Mutex<Option<Fixture>>,
    observations: SqlIntentOwner,
}

impl Scenario for ManagedOutputStorage {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "object-storage",
            secondary: &["distributed-writer"],
        }
    }

    fn name(&self) -> &'static str {
        "connector/managed-output-storage-conformance"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration =
            super::declarations::for_module("managed_output_storage", self.name(), true);
        declaration.basis = Some(
            "Fresh 1FE+3BE, a private REST catalog and an exclusive scratch range on the ready shared MinIO publication. Input and cleanup belong to this invocation.",
        );
        declaration.heavy = Some(ScenarioHeavyReason {
            reason: "fixture",
            detail: "requires a ready shared MinIO publication, isolated REST scratch, and 1FE+3BE",
        });
        declaration
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        budget.check_work()?;
        let rest = IsolatedIcebergRestFixture::start_with_shared_minio(root, budget)
            .context("start managed output storage scratch")?;
        let proxy = S3WriteFault::start(
            &rest.endpoints().minio_endpoint,
            Duration::from_millis(REQUEST_TIMEOUT_MS),
        )?;
        let identity = rest.runtime_identity();
        let mut slot = self.fixture.lock().expect("managed output fixture lock");
        ensure!(slot.is_none(), "managed output fixture launched twice");
        let fixture = slot.insert(Fixture {
            root: root.to_owned(),
            rest,
            proxy,
        });
        let config = delete_launch_config(root, &fixture.rest, false, fixture.proxy.endpoint())?;
        std::fs::write(
            root.join("managed-output-runtime.json"),
            serde_json::to_vec_pretty(&json!({
                "fixture":identity?,
                "probe_retry_max_times":RETRIES,
                "probe_retry_min_delay_ms":RETRY_MIN_MS,
                "probe_retry_max_delay_ms":RETRY_MAX_MS,
                "probe_request_timeout_ms":REQUEST_TIMEOUT_MS,
                "probe_io_timeout_ms":IO_TIMEOUT_MS,
            }))?,
        )?;
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let observed = || {
            (0..cluster_size)
                .flat_map(|index| {
                    use novarocks_failpoint::observation_marker::ObservationAction;
                    [
                        (index, ObservationAction::TaskProtocol.as_str(), None),
                        (index, ObservationAction::WriterMarker.as_str(), None),
                    ]
                })
                .collect()
        };
        let specs = [(FAILED_CTAS, CTAS_FAULT), (CANCELED_CTAS, CTAS_HOLD)]
            .into_iter()
            .map(|(table, fault)| StatementSpec {
                sql: ctas_sql(table),
                faults: (0..cluster_size).map(|index| (index, fault)).collect(),
                observations: observed(),
            })
            .chain(READBACK_FAULTS.map(|fault| StatementSpec {
                sql: fault.sql(),
                faults: Vec::new(),
                observations: observed(),
            }))
            .chain([StatementSpec {
                sql: shared_input_insert(),
                faults: (0..cluster_size)
                    .map(|index| (index, WRITER_EGRESS_FAULT))
                    .collect(),
                observations: observed(),
            }])
            .collect();
        Ok(Some(self.observations.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut slot = self.fixture.lock().expect("managed output fixture lock");
        let fixture = slot.as_mut().context("managed output fixture is missing")?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        context.action("probe a conditional fixed slot on real MinIO");
        runtime.block_on(probe_storage(fixture))?;
        context.action("exercise INSERT, CTAS and DV materialization on the same store");
        writes(fixture, context, &self.observations, &runtime)
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .expect("managed output fixture lock")
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        let exit = fixture.proxy.shutdown();
        let report = (|| -> Result<()> {
            let report = match &exit {
                Ok(exit) => serde_json::to_value(exit)?,
                Err(error) => {
                    json!({"exit_error":error.to_string(),"events":fixture.proxy.events()})
                }
            };
            std::fs::write(
                fixture.root.join("managed-output-http-exit.json"),
                serde_json::to_vec_pretty(&report)?,
            )?;
            Ok(())
        })();
        let proxy = combine(exit.map(|_| ()), report);

        let storage = fixture.rest.shutdown();
        combine(proxy, storage)
    }
}

fn config(fixture: &Fixture, endpoint: &str) -> ObjectStoreConfig {
    let identity = fixture.rest.static_s3_identity();
    ObjectStoreConfig {
        endpoint: endpoint.to_owned(),
        access_key_id: SecretValue::new(identity.access_key_id),
        access_key_secret: SecretValue::new(identity.secret_access_key),
        session_token: None,
        enable_path_style_access: Some(true),
        region: Some("us-east-1".to_owned()),
        retry_max_times: Some(RETRIES),
        retry_min_delay_ms: Some(RETRY_MIN_MS),
        retry_max_delay_ms: Some(RETRY_MAX_MS),
        timeout_ms: Some(REQUEST_TIMEOUT_MS),
        io_timeout_ms: Some(IO_TIMEOUT_MS),
    }
}

fn access(
    cfg: &ObjectStoreConfig,
    pool: &ObjectStoreProviderPool,
    uri: &str,
) -> Result<FsAccessHandle> {
    let domain = StorageAccessDomainId::from_bytes(Sha256::digest(cfg.endpoint.as_bytes()).into());
    Ok(FsAccessResolver::new().resolve_location(
        domain,
        uri,
        Some(ObjectStoreAccessContext::for_static(
            cfg.endpoint_config(),
            StaticCredentialReference::try_new("managed-output-fixture", "v1")?,
            cfg.secret_material(),
            pool,
        )),
    )?)
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn successful(event: &S3WriteEvent) -> bool {
    event.upstream_response_complete
        && event
            .status
            .is_some_and(|status| (200..300).contains(&status))
}

fn verify_put_retries(events: &[S3WriteEvent], repeated_loss: bool) -> Result<&S3WriteEvent> {
    ensure!(
        !events.iter().any(|event| matches!(
            event.operation,
            S3Operation::Initiate | S3Operation::Part | S3Operation::Complete
        )),
        "single PUT unexpectedly used multipart"
    );
    let puts = events
        .iter()
        .filter(|event| event.operation == S3Operation::Put)
        .collect::<Vec<_>>();
    let [first, _, ..] = puts.as_slice() else {
        anyhow::bail!("the original PUT did not retry: {events:?}");
    };
    ensure!(
        first.downstream_response_dropped
            && first.write_length.is_some_and(|len| len > 0)
            && first.write_sha256.is_some()
            && puts.iter().all(|put| successful(put)
                && !put.condition_if_none_match_star
                && put.write_length == first.write_length
                && put.write_sha256 == first.write_sha256),
        "ordinary same-key PUT retries did not preserve actual write bytes: {events:?}"
    );
    if repeated_loss {
        ensure!(
            puts.iter().all(|put| put.downstream_response_dropped),
            "an armed repeated PUT unexpectedly acknowledged success: {events:?}"
        );
    } else {
        ensure!(
            puts[1..].iter().all(|put| !put.downstream_response_dropped)
                && events.iter().all(|event| !event.readback_matches_head_etag),
            "the PUT did not complete through its acknowledged retry: {events:?}"
        );
    }
    Ok(first)
}

fn verify_precise_readback(events: &[S3WriteEvent], length: u64, digest: &str) -> Result<()> {
    let head = events
        .iter()
        .position(|event| {
            event.operation == S3Operation::Head
                && successful(event)
                && event.readback_head_etag.is_some()
        })
        .context("managed recovery did not observe a successful HEAD with an ETag")?;
    let etag = events[head].readback_head_etag.as_deref();
    ensure!(
        events[head + 1..].iter().any(|event| {
            event.operation == S3Operation::Get
                && successful(event)
                && event.readback_matches_head_etag
                && event.readback_if_match.as_deref() == etag
                && event.readback_length == Some(length)
                && event.readback_sha256.as_deref() == Some(digest)
        }),
        "managed recovery did not read the complete expected object under the observed ETag: {events:?}"
    );
    Ok(())
}

fn verify_multipart<'a>(events: &'a [S3WriteEvent], bytes: &[u8]) -> Result<&'a str> {
    let mut initiations = events
        .iter()
        .filter(|event| event.operation == S3Operation::Initiate);
    let initiation = initiations
        .next()
        .context("actual multipart initiation absent")?;
    ensure!(
        successful(initiation) && initiations.next().is_none(),
        "expected one successful MPU initiation"
    );
    let upload = initiation
        .upload_id_sha256
        .as_deref()
        .context("MPU initiation omitted upload identity")?;
    let mut parts = std::collections::BTreeMap::new();
    for part in events
        .iter()
        .filter(|event| event.operation == S3Operation::Part)
    {
        ensure!(
            successful(part) && part.upload_id_sha256.as_deref() == Some(upload),
            "part did not belong to the original upload"
        );
        let number = part.part_number.context("MPU part lacks its number")?;
        let length = part
            .write_length
            .context("MPU part lacks its request length")?;
        let digest = part
            .write_sha256
            .as_deref()
            .context("MPU part lacks its request digest")?;
        if let Some(previous) = parts.insert(number, (length, digest)) {
            ensure!(
                previous == (length, digest),
                "MPU retransmission changed a part"
            );
        }
    }
    ensure!(parts.len() >= 2, "expected more than one uploaded part");
    let mut remaining = bytes;
    for (length, digest) in parts.into_values() {
        let (part, rest) = remaining
            .split_at_checked(usize::try_from(length)?)
            .context("MPU part extends beyond the observed object")?;
        ensure!(
            sha256(part) == digest,
            "actual MPU part differs from the readback bytes"
        );
        remaining = rest;
    }
    ensure!(
        remaining.is_empty(),
        "MPU did not transfer all observed artifact bytes"
    );
    let mut completes = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event.operation == S3Operation::Complete);
    let (original_index, original) = completes
        .next()
        .context("actual multipart Complete absent")?;
    ensure!(
        successful(original)
            && original.downstream_response_dropped
            && !original.condition_if_none_match_star
            && original.upload_id_sha256.as_deref() == Some(upload),
        "fault did not drop the original successful ordinary Complete"
    );
    let (retry_index, retry) = completes
        .next()
        .context("actual multipart Complete was not retried")?;
    ensure!(
        retry_index > original_index
            && retry.upload_id_sha256.as_deref() == Some(upload)
            && retry.status == Some(404)
            && retry.xml_code.as_deref() == Some("NoSuchUpload")
            && retry.upstream_response_complete
            && !retry.downstream_response_dropped,
        "retry did not witness the original upload's NoSuchUpload exit: {events:?}"
    );
    let head = events
        .iter()
        .position(|event| {
            event.operation == S3Operation::Head && event.readback_head_etag.is_some()
        })
        .context("managed multipart recovery HEAD absent")?;
    ensure!(
        head > retry_index,
        "multipart readback preceded the upload exit"
    );
    Ok(upload)
}

async fn probe_storage(fixture: &Fixture) -> Result<()> {
    let endpoints = fixture.rest.endpoints();
    let through_proxy = config(fixture, fixture.proxy.endpoint());
    let direct = config(fixture, &endpoints.minio_endpoint);
    let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())?;
    let scratch = format!(
        "{}/managed-output-probes",
        endpoints.rest_warehouse.trim_end_matches('/')
    );
    let stored = Bytes::from_static(b"shared fixture payload");

    let slot = format!("{scratch}/v1.metadata.json");
    let access_slot = access(&through_proxy, &pool, &slot)?;
    let cancellation = FileCancellation::new();
    ensure!(
        access_slot
            .create_if_absent(0, stored.clone(), &cancellation)
            .await?
            == ConditionalCreateOutcome::Created,
        "the first conditional install did not publish"
    );
    ensure!(
        access_slot
            .create_if_absent(0, Bytes::from_static(b"replacement"), &cancellation)
            .await?
            == ConditionalCreateOutcome::AlreadyExists,
        "the colliding conditional install was not rejected"
    );

    let oracle = access(&direct, &pool, &slot)?;
    let bytes = oracle
        .operator()
        .read(oracle.paths()[0].operator_relative_path())
        .await?
        .to_bytes();
    ensure!(
        bytes == stored,
        "the collision changed the original fixed slot"
    );
    std::fs::write(
        fixture.root.join("managed-output-fs-probes.json"),
        serde_json::to_vec_pretty(&json!({
            "fixed_slot": slot, "sha256": sha256(&stored), "http": fixture.proxy.events(),
        }))?,
    )?;
    Ok(())
}

fn ctas_sql(table: &str) -> String {
    format!("CREATE TABLE {CATALOG}.{table} AS SELECT id FROM {CATALOG}.{SOURCE}")
}

fn require_absent_table(control: &mut SqlSession, name: &str) -> Result<()> {
    let tables = control.execute(format!(
        "SELECT table_name FROM {CATALOG}.information_schema.tables \
         WHERE table_schema = 'managed_objects'"
    ))?;
    ensure!(
        tables.is_result_set() && tables.columns.len() == 1,
        "catalog table listing returned an unexpected result shape"
    );
    for row in tables.rows {
        let [sql::TrinoValue::Text(table)] = row.as_slice() else {
            anyhow::bail!("catalog table listing returned a non-text table name");
        };
        ensure!(table != name, "CTAS unexpectedly published {name}");
    }
    Ok(())
}

fn ctas_parquet_puts(fixture: &Fixture, start: usize) -> Vec<String> {
    fixture.proxy.events()[start..]
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Put
                && !event.condition_if_none_match_star
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
                && event.upstream_response_complete
                && event.object_path.ends_with(".parquet")
        })
        .map(|event| event.object_path.clone())
        .collect()
}

fn cancel_ctas(context: &mut ScenarioContext, observations: &SqlIntentOwner) -> Result<()> {
    let selected = observations.take(1)?;
    let actor = WriterActor::start(context, &ctas_sql(CANCELED_CTAS), selected.clone(), None)?;
    let outcome = (|| {
        loop {
            context.remaining("wait for the original CTAS append hold")?;
            for &(index, kind) in &selected.faults {
                if context.handle().selected_query_lifecycle_fault_hit(
                    index,
                    kind,
                    &selected.token,
                )? {
                    return actor.cancel(selected.deadline);
                }
            }
            ensure!(
                actor.done.try_recv().is_err(),
                "CTAS exited before the selected append hold"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    })();
    let mut scopes_closed = Ok(());
    for &(index, kind) in &selected.faults {
        let close =
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, kind, &selected.token);
        scopes_closed = combine(scopes_closed, close);
    }
    let terminal = combine(outcome, scopes_closed).and_then(|()| {
        actor
            .done
            .recv_timeout(context.remaining("observe canceled CTAS terminal")?)
            .context("canceled CTAS has no actual SQL terminal")
    });
    let outcome = actor.settle(context, terminal)?;
    ensure!(
        matches!(outcome, Err(StatementFailure::Trino(_))),
        "canceled CTAS did not reach a public SQL terminal"
    );
    Ok(())
}

fn metadata_files(table: &str) -> String {
    let (namespace, name) = table
        .rsplit_once('.')
        .expect("scenario tables have a namespace");
    format!("{namespace}.\"{name}$files\"")
}

fn live_paths(control: &mut SqlSession, table: &str) -> Result<Vec<String>> {
    let result = control.execute(format!(
        "SELECT file_path FROM {metadata} WHERE content=0 ORDER BY file_path",
        metadata = metadata_files(table),
    ))?;
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [sql::TrinoValue::Text(path)] => Ok(path.clone()),
            _ => anyhow::bail!("unexpected data file metadata carrier"),
        })
        .collect()
}

fn object_uri(path: &str) -> String {
    format!("s3://{}", path.trim_start_matches('/'))
}

fn object_bytes(fixture: &Fixture, runtime: &tokio::runtime::Runtime, uri: &str) -> Result<Bytes> {
    runtime.block_on(async {
        let cfg = config(fixture, &fixture.rest.endpoints().minio_endpoint);
        let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())?;
        let access = access(&cfg, &pool, uri)?;
        Ok(access
            .operator()
            .read(access.paths()[0].operator_relative_path())
            .await?
            .to_bytes())
    })
}

async fn alter_fixture_object(fixture: &Fixture, path: &str, fault: ReadbackFault) -> Result<()> {
    let cfg = config(fixture, &fixture.rest.endpoints().minio_endpoint);
    let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())?;
    let access = access(&cfg, &pool, &object_uri(path))?;
    let op = access.operator();
    let relative = access.paths()[0].operator_relative_path();
    match fault {
        ReadbackFault::MissingObject => op.delete(relative).await?,
        ReadbackFault::WrongDigest | ReadbackFault::ReadRejected => {
            // Violate the exclusive-key contract on purpose, after PUT retries
            // finish, to test that an unproven object stays outside cleanup.
            let mut bytes = op.read(relative).await?.to_vec();
            *bytes.first_mut().context("staged parquet is empty")? ^= 1;
            op.write(relative, bytes).await?;
        }
        ReadbackFault::MissingEtag => {}
    }
    Ok(())
}

fn run_readback_fault(
    fixture: &Fixture,
    context: &mut ScenarioContext,
    observations: &SqlIntentOwner,
    runtime: &tokio::runtime::Runtime,
    prefix: &str,
    index: usize,
    fault: ReadbackFault,
) -> Result<(usize, String)> {
    let start = fixture.proxy.events().len();
    let pause = fixture.proxy.arm_repeated_put_ack_loss(
        AckTarget::NextObjectUnder(prefix.to_owned()),
        fault.pause(),
        matches!(fault, ReadbackFault::MissingEtag),
    )?;
    let actor = WriterActor::start(context, &fault.sql(), observations.take(index + 2)?, None)?;
    let paused_path = (|| -> Result<Option<String>> {
        let Some(pause) = &pause else {
            return Ok(None);
        };
        let path =
            pause.wait_for_object(context.remaining("await the exact MinIO readback pause")?)?;
        ensure!(
            path.starts_with(prefix),
            "managed output fault escaped the private target"
        );
        runtime.block_on(alter_fixture_object(fixture, &path, fault))?;
        Ok(Some(path))
    })();
    drop(pause);

    let (path, terminal) = match paused_path {
        Ok(path) => (
            path,
            context
                .remaining("observe readback refusal")
                .and_then(|remaining| {
                    actor
                        .done
                        .recv_timeout(remaining)
                        .context("readback fault has no actual SQL terminal")
                }),
        ),
        Err(error) => (None, Err(error)),
    };
    let outcome = actor.settle(context, terminal)?;
    ensure!(
        matches!(outcome, Err(StatementFailure::Trino(_))),
        "managed output with {fault:?} did not fail through the SQL owner"
    );
    let all_events = fixture.proxy.events();
    let events = &all_events[start..];
    let observed = events
        .iter()
        .find(|event| event.operation == S3Operation::Put && event.downstream_response_dropped)
        .context("readback fault did not observe the original PUT")?;
    ensure!(
        path.as_ref()
            .is_none_or(|path| *path == observed.object_path),
        "readback pause selected a different object"
    );
    Ok((start, observed.object_path.clone()))
}

fn check_readback_exit(
    fixture: &Fixture,
    runtime: &tokio::runtime::Runtime,
    events: &[S3WriteEvent],
    path: &str,
    fault: ReadbackFault,
) -> Result<serde_json::Value> {
    let events = events
        .iter()
        .filter(|event| event.object_path == path)
        .cloned()
        .collect::<Vec<_>>();
    let write = verify_put_retries(&events, true)?;
    let head = events
        .iter()
        .position(|event| event.operation == S3Operation::Head && event.upstream_response_complete)
        .context("readback fault did not observe the actual HEAD")?;
    let uri = object_uri(path);
    let exists = fixture.rest.object_exists(&uri)?;
    ensure!(
        events
            .iter()
            .all(|event| event.operation != S3Operation::Delete),
        "an unproven object was included in product cleanup: {events:?}"
    );
    let retained = exists
        .then(|| object_bytes(fixture, runtime, &uri))
        .transpose()?;
    let retained_digest = retained.as_ref().map(|bytes| sha256(bytes));
    match fault {
        ReadbackFault::WrongDigest => {
            let changed = retained
                .as_ref()
                .context("mismatching object was not retained")?;
            let digest = retained_digest
                .as_deref()
                .context("mismatching digest absent")?;
            ensure!(
                write.write_length == Some(changed.len() as u64)
                    && write.write_sha256.as_deref() != Some(digest),
                "fixture did not preserve the externally injected size-matched corruption"
            );
            verify_precise_readback(&events, changed.len() as u64, digest)?;
        }
        ReadbackFault::MissingObject => ensure!(
            events[head].status == Some(404)
                && !exists
                && events[head + 1..]
                    .iter()
                    .all(|event| event.operation != S3Operation::Get),
            "missing observation was not a definitive HEAD absence"
        ),
        ReadbackFault::ReadRejected => ensure!(
            exists
                && events[head].response_pause == Some(ReadbackPause::AfterHead)
                && events[head + 1..].iter().any(|event| {
                    event.operation == S3Operation::Get
                        && event.readback_matches_head_etag
                        && event.status == Some(412)
                        && event.xml_code.as_deref() == Some("PreconditionFailed")
                        && event.upstream_response_complete
                }),
            "MinIO did not refuse the GET pinned to the original HEAD ETag"
        ),
        ReadbackFault::MissingEtag => ensure!(
            exists
                && successful(&events[head])
                && events[head].readback_head_etag.is_none()
                && events[head + 1..]
                    .iter()
                    .all(|event| event.operation != S3Operation::Get)
                && retained_digest == write.write_sha256,
            "missing ETag observation should stop recovery before GET and preserve the original object"
        ),
    }
    Ok(json!({"fault":format!("{fault:?}"),"retained_sha256":retained_digest,"http":events}))
}

#[derive(Serialize)]
struct PutEvidence {
    path: String,
    length: u64,
    sha256: String,
    http: Vec<S3WriteEvent>,
}

fn put_insert(
    fixture: &Fixture,
    sql: &mut SqlSession,
    runtime: &tokio::runtime::Runtime,
    statement: String,
    expected_count: u64,
    prefix: &str,
    repeated_loss: bool,
) -> Result<PutEvidence> {
    let start = fixture.proxy.events().len();
    let target = AckTarget::NextObjectUnder(prefix.to_owned());
    if repeated_loss {
        fixture
            .proxy
            .arm_repeated_put_ack_loss(target, None, false)?;
    } else {
        fixture.proxy.arm_ack_loss(S3Operation::Put, target)?;
    }
    sql::expect_update_count(&sql.execute(statement)?, expected_count)?;
    let trace = fixture.proxy.events();
    let dropped = trace[start..]
        .iter()
        .find(|event| event.operation == S3Operation::Put && event.downstream_response_dropped)
        .context("the INSERT did not exercise the armed lost-ACK path")?;
    let location = object_uri(&dropped.object_path);
    let events = trace[start..]
        .iter()
        .filter(|event| event.object_path == dropped.object_path)
        .cloned()
        .collect::<Vec<_>>();
    let write = verify_put_retries(&events, repeated_loss)?;
    let bytes = object_bytes(fixture, runtime, &location)?;
    let digest = sha256(&bytes);
    ensure!(
        write.write_length == Some(bytes.len() as u64)
            && write.write_sha256.as_deref() == Some(digest.as_str()),
        "independent MinIO read differs from the original request body"
    );
    if repeated_loss {
        verify_precise_readback(&events, bytes.len() as u64, &digest)?;
    }
    let table = format!("{CATALOG}.{SOURCE}");
    ensure!(
        live_paths(sql, &table)?
            .iter()
            .filter(|path| *path == &location)
            .count()
            == 1,
        "lost-ACK INSERT did not publish exactly one copy of its original physical file"
    );
    Ok(PutEvidence {
        path: location,
        length: bytes.len() as u64,
        sha256: digest,
        http: events,
    })
}

fn multipart_insert(
    fixture: &Fixture,
    sql: &mut SqlSession,
    runtime: &tokio::runtime::Runtime,
) -> Result<serde_json::Value> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;

    // Two SHA-512 columns resist Parquet compression and cross S3's 5 MiB
    // part size even when the three BEs each receive an equal share.
    const ROWS: i64 = 196_608;
    let table = format!("{CATALOG}.managed_objects.multipart");
    sql.execute(format!(
        "CREATE TABLE {table} (id BIGINT, first_payload VARBINARY, second_payload VARBINARY)"
    ))?;
    sql::expect_update_count(
        &sql.execute(format!(
            "INSERT INTO {table} VALUES (0, sha512(to_utf8('0')), sha512(to_utf8('second-0')))"
        ))?,
        1,
    )?;
    let seed = live_paths(sql, &table)?;
    let [seed] = seed.as_slice() else {
        anyhow::bail!("multipart seed file missing");
    };
    let (directory, _) = seed
        .rsplit_once('/')
        .context("multipart seed file lacks a directory")?;
    let prefix = format!("{}/", directory.replacen("s3://", "/", 1));
    let start = fixture.proxy.events().len();
    fixture
        .proxy
        .arm_ack_loss(S3Operation::Complete, AckTarget::NextObjectUnder(prefix))?;
    sql::expect_update_count(&sql.execute(format!(
        "INSERT INTO {table} SELECT n, sha512(to_utf8(CAST(n AS VARCHAR))), \
         sha512(to_utf8('second-' || CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {ROWS})) AS input(n)"
    ))?, ROWS as u64)?;
    let trace = fixture.proxy.events();
    let original = trace[start..]
        .iter()
        .find(|event| event.operation == S3Operation::Complete && event.downstream_response_dropped)
        .context("managed INSERT did not trigger the armed multipart Complete fault")?;
    let location = object_uri(&original.object_path);
    let events = trace[start..]
        .iter()
        .filter(|event| event.object_path == original.object_path)
        .cloned()
        .collect::<Vec<_>>();

    let bytes = object_bytes(fixture, runtime, &location)?;
    let length = bytes.len() as u64;
    let digest = sha256(&bytes);
    let upload = verify_multipart(&events, &bytes)?;
    verify_precise_readback(&events, length, &digest)?;

    let reader = SerializedFileReader::new(bytes)?;
    let mut verified_rows = 0;
    for row in reader.get_row_iter(None)? {
        let row = row?;
        let id = row.get_long(0)?;
        let first = Sha512::digest(id.to_string().as_bytes());
        let second = Sha512::digest(format!("second-{id}").as_bytes());
        ensure!(
            (1..=ROWS).contains(&id)
                && row.get_bytes(1)?.data() == &first[..]
                && row.get_bytes(2)?.data() == &second[..],
            "independent Parquet decoder found different multipart row bytes"
        );
        verified_rows += 1;
    }
    ensure!(
        verified_rows > 0,
        "multipart file contained no independently verified rows"
    );
    ensure!(
        live_paths(sql, &table)?
            .iter()
            .filter(|path| *path == &location)
            .count()
            == 1,
        "managed multipart INSERT did not publish exactly one copy of the original physical file"
    );
    let rows = sql::integer_column(&sql.execute(format!(
        "SELECT count(*) FROM {table} WHERE id BETWEEN 1 AND {ROWS}"
    ))?)?;
    ensure!(
        rows == [ROWS],
        "multipart recovery changed visible row count: {rows:?}"
    );
    Ok(
        json!({"path":location,"length":length,"sha256":digest,"upload_id_sha256":upload,
              "verified_parquet_rows":verified_rows,"visible_inserted_rows":rows,"http":events}),
    )
}

fn shared_input_insert() -> String {
    format!("INSERT INTO {CATALOG}.{SOURCE} VALUES ROW(5)")
}

fn fail_same_input_before_seal(
    fixture: &Fixture,
    context: &mut ScenarioContext,
    observations: &SqlIntentOwner,
    baseline: &QueryExecutionResourceSnapshot,
    successful_write: &PutEvidence,
) -> Result<serde_json::Value> {
    let successful_path = successful_write.path.as_str();
    let successful_digest = successful_write.sha256.as_str();
    let successful_length = successful_write.length;
    let start = fixture.proxy.events().len();
    let selected = observations.take(2 + READBACK_FAULTS.len())?;
    let actor = WriterActor::start(context, &shared_input_insert(), selected.clone(), None)?;
    let terminal = context
        .remaining("observe the rejected writer egress")
        .and_then(|remaining| {
            actor
                .done
                .recv_timeout(remaining)
                .context("rejected writer has no actual SQL terminal")
        });
    let outcome = actor.settle(context, terminal)?;
    ensure!(
        matches!(outcome, Err(StatementFailure::Trino(_))),
        "writer egress did not reach a failed SQL terminal"
    );
    let mut hit = false;
    for index in 0..context.handle().be_count() {
        hit |= context.handle().selected_query_lifecycle_fault_hit(
            index,
            WRITER_EGRESS_FAULT,
            &selected.token,
        )?;
    }
    ensure!(
        hit,
        "failed writer did not reach the exact pre-seal egress fault"
    );
    await_resource_convergence(context, baseline, "rejected managed writer egress")?;

    let trace = fixture.proxy.events();
    let events = &trace[start..];
    let puts = events
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Put && event.object_path.ends_with(".parquet")
        })
        .collect::<Vec<_>>();
    let [write] = puts.as_slice() else {
        anyhow::bail!("expected one actual failed-writer PUT: {events:?}");
    };
    let failed_path = object_uri(&write.object_path);
    ensure!(
        failed_path != successful_path
            && successful(write)
            && !write.condition_if_none_match_star
            && write.write_sha256.as_deref() == Some(successful_digest)
            && write.write_length == Some(successful_length),
        "the two managed writers did not put identical bytes at independent keys"
    );
    let deletes = events
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Delete && event.object_path.ends_with(".parquet")
        })
        .collect::<Vec<_>>();
    let [retired] = deletes.as_slice() else {
        anyhow::bail!("expected one actual failed-writer delete: {events:?}");
    };
    ensure!(
        retired.object_path == write.object_path
            && successful(retired)
            && !fixture.rest.object_exists(&failed_path)?,
        "pre-seal cleanup did not delete just the failed writer's file"
    );
    let surviving = fixture
        .rest
        .read_object_digest(successful_path)?
        .context("the successful writer's object was removed")?;
    ensure!(
        surviving.sha256 == successful_digest && surviving.bytes == successful_length,
        "pre-seal cleanup changed the successful writer's bytes"
    );
    Ok(
        json!({"failed_path":failed_path,"surviving_path":successful_path,
              "length":successful_length,"sha256":successful_digest,"http":events}),
    )
}

fn writes(
    fixture: &Fixture,
    context: &mut ScenarioContext,
    observations: &SqlIntentOwner,
    runtime: &tokio::runtime::Runtime,
) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let mut sql = SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    require_preconfigured_catalog(&mut sql, CATALOG, context.deadline())?;
    sql.execute(format!("CREATE SCHEMA {CATALOG}.managed_objects"))?;
    sql.execute("SET SESSION novarocks_pipeline_dop = 1")?;
    let table = format!("{CATALOG}.{SOURCE}");
    sql.execute(format!("CREATE TABLE {table} (id BIGINT) WITH (format_version = 3, extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"))?;
    sql::expect_update_count(
        &sql.execute(format!("INSERT INTO {table} VALUES ROW(1)"))?,
        1,
    )?;
    let seed = live_paths(&mut sql, &table)?;
    let [first] = seed.as_slice() else {
        anyhow::bail!("seed did not write exactly one file")
    };
    let (dir, _) = first
        .rsplit_once('/')
        .context("seed file has no directory")?;
    let prefix = format!("{}/", dir.replacen("s3://", "/", 1));
    let retried_insert = put_insert(
        fixture,
        &mut sql,
        runtime,
        format!("INSERT INTO {table} VALUES ROW(2),ROW(3),ROW(4)"),
        3,
        &prefix,
        false,
    )?;
    let recovered_insert = put_insert(
        fixture,
        &mut sql,
        runtime,
        shared_input_insert(),
        1,
        &prefix,
        true,
    )?;
    ensure!(
        sql::integer_column(&sql.execute(format!("SELECT id FROM {table} ORDER BY id"))?)?
            == [1, 2, 3, 4, 5],
        "lost-ACK INSERTs changed the committed row bag"
    );
    let landed = sql.execute(format!(
        "SELECT _file FROM {table} WHERE id BETWEEN 2 AND 4 GROUP BY _file"
    ))?;
    ensure!(
        landed.rows == [vec![sql::TrinoValue::Text(retried_insert.path.clone())]],
        "the selected INSERT rows must share the original lost-ACK file"
    );
    let isolated_writer_cleanup =
        fail_same_input_before_seal(fixture, context, observations, &baseline, &recovered_insert)?;
    let recovered_multipart = multipart_insert(fixture, &mut sql, runtime)?;

    let mut readback_faults = Vec::new();
    for (index, fault) in READBACK_FAULTS.into_iter().enumerate() {
        let (start, path) = run_readback_fault(
            fixture,
            context,
            observations,
            runtime,
            &prefix,
            index,
            fault,
        )?;
        await_resource_convergence(context, &baseline, "managed write readback refusal")?;
        readback_faults.push(check_readback_exit(
            fixture,
            runtime,
            &fixture.proxy.events()[start..],
            &path,
            fault,
        )?);
        ensure!(
            sql::integer_column(&sql.execute(format!("SELECT id FROM {table} ORDER BY id"))?)?
                == [1, 2, 3, 4, 5],
            "a refused managed write changed the committed row bag"
        );
        std::fs::write(
            fixture.root.join("managed-output-readback-faults.json"),
            serde_json::to_vec_pretty(&readback_faults)?,
        )?;
    }

    let before_ctas = fixture.proxy.events().len();
    let selected = observations.take(0)?;
    let actor = WriterActor::start(context, &ctas_sql(FAILED_CTAS), selected.clone(), None)?;
    let terminal = context
        .remaining("observe failed CTAS outcome")
        .and_then(|remaining| {
            actor
                .done
                .recv_timeout(remaining)
                .context("failed CTAS has no actual SQL terminal")
        });
    let outcome = actor.settle(context, terminal)?;
    ensure!(
        matches!(outcome, Err(StatementFailure::Trino(_))),
        "faulted CTAS did not fail through the SQL owner"
    );
    let fault_hit =
        (0..context.handle().be_count()).try_fold(false, |hit, index| -> Result<bool> {
            Ok(context.handle().selected_query_lifecycle_fault_hit(
                index,
                CTAS_FAULT,
                &selected.token,
            )? || hit)
        })?;
    ensure!(
        fault_hit,
        "failed CTAS did not reach the original root fault"
    );
    await_resource_convergence(context, &baseline, "failed managed CTAS")?;
    let unconfirmed_writer_output = ctas_parquet_puts(fixture, before_ctas)
        .into_iter()
        .map(|path| -> Result<_> {
            let uri = object_uri(&path);
            let digest =
                sha256(&object_bytes(fixture, runtime, &uri).context(
                    "an unconfirmed Root prefix must retain the writer-sealed CTAS object",
                )?);
            Ok((uri, digest))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        !unconfirmed_writer_output.is_empty(),
        "faulted CTAS did not create an actual Parquet object"
    );
    require_absent_table(&mut sql, "failed_ctas")?;

    let before_cancel = fixture.proxy.events().len();
    cancel_ctas(context, observations)?;
    await_resource_convergence(context, &baseline, "canceled managed CTAS")?;
    let canceled_staged = ctas_parquet_puts(fixture, before_cancel);
    for path in &canceled_staged {
        ensure!(
            !fixture.rest.object_exists(&object_uri(path))?,
            "canceled pre-seal CTAS left a staged managed object"
        );
    }
    require_absent_table(&mut sql, "canceled_ctas")?;

    let before_dv = fixture.proxy.events().len();
    sql::expect_update_count(&sql.execute(format!("DELETE FROM {table} WHERE id=2"))?, 1)?;
    sql::expect_update_count(&sql.execute(format!("DELETE FROM {table} WHERE id=3"))?, 1)?;
    ensure!(
        sql::integer_column(&sql.execute(format!("SELECT id FROM {table} ORDER BY id"))?)?
            == [1, 4, 5],
        "DV replacement changed the committed row bag"
    );
    let vectors = sql::integer_column(&sql.execute(format!(
        "SELECT record_count FROM {metadata} WHERE content=1 AND file_format='PUFFIN'",
        metadata = metadata_files(&table),
    ))?)?;
    ensure!(
        vectors == [2],
        "DV did not publish exactly one current vector with both positions: {vectors:?}"
    );
    let events = fixture.proxy.events();
    let dv_puts = events[before_dv..]
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Put
                && !event.condition_if_none_match_star
                && event.object_path.ends_with(".puffin")
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
                && event.upstream_response_complete
        })
        .collect::<Vec<_>>();
    ensure!(
        dv_puts.len() == 2,
        "each materialization must write its own Puffin object"
    );
    sql::expect_update_count(
        &sql.execute(format!("INSERT INTO {table} VALUES ROW(6)"))?,
        1,
    )?;
    ensure!(
        sql::integer_column(&sql.execute(format!("SELECT id FROM {table} ORDER BY id"))?)?
            == [1, 4, 5, 6],
        "follow-up INSERT did not preserve prior committed rows"
    );
    await_resource_convergence(context, &baseline, "managed output writes")?;
    for (uri, expected) in &unconfirmed_writer_output {
        ensure!(
            sha256(&object_bytes(fixture, runtime, uri)?) == *expected,
            "writer output from the unconfirmed CTAS prefix changed before fixture cleanup"
        );
    }

    std::fs::write(
        fixture.root.join("managed-output.json"),
        serde_json::to_vec_pretty(&json!({
            "insert_retry":retried_insert,"insert_recovery":recovered_insert,
            "multipart_recovery":recovered_multipart,"isolated_writer_cleanup":isolated_writer_cleanup,
            "ctas_sealed_objects":unconfirmed_writer_output,
            "canceled_ctas_cleaned_objects":canceled_staged,"puffin_puts":dv_puts,"final_rows":[1,4,5,6]
        }))?,
    )?;
    Ok(())
}
