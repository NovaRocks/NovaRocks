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

//! Compare fixed Iceberg snapshots and the FE's actual split-open object reads.

mod reference;

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::iceberg_delete_applicability::{
    delete_catalogs, produce_delete_receipt, source_read_properties, table_name, with_cleanup,
};
use super::paimon::scan_statement_actor::ScanActor;
use super::sql_execution_controls::{ManifestSplitOpenTarget, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::delayed_s3::{
    DelayedS3Config, DelayedS3Event, DelayedS3EventKind, DelayedS3HoldMode, DelayedS3Proxy,
    DelayedS3ReadMatch,
};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_cluster_harness::{LaunchProfile, TestClusterOwner};
use novarocks_observation_markers::ICEBERG_MANIFEST_SPLIT_OPEN;
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

const MODE: &str = "manifest-pruning";
pub(super) const SPLIT_OPEN_TRIGGER: &str = "iceberg-manifest-split-open.trigger";
/// Hours from the epoch to 2026-05-03 09:00:00, the bound of the hour controls.
const BOUND_HOUR: i32 = 493_833;

#[derive(Deserialize)]
struct Phase {
    case: String,
    table: String,
    snapshot: i64,
    manifest_list: String,
    manifests: Vec<Manifest>,
    #[serde(default)]
    files: Vec<LiveFile>,
    independent_rows: Vec<(i64, i32, String)>,
    ship_dates: Option<DateSnapshot>,
    bucket_files: Option<BucketSnapshot>,
    hour_manifests: Option<HourSnapshot>,
}

#[derive(Deserialize)]
struct DateSnapshot {
    table: String,
    snapshot: i64,
    files: Vec<DateFile>,
}

#[derive(Deserialize)]
struct DateFile {
    path: String,
    lower: i32,
    upper: i32,
    rows: i64,
}

#[derive(Deserialize)]
struct BucketSnapshot {
    table: String,
    snapshot: i64,
    /// The bucket of id 42.
    target_bucket: i32,
    files: Vec<BucketFile>,
    /// The (id, row_id) pairs with id 42 that survive the position delete.
    kept_rows: Vec<(i64, i64)>,
    deleted_row_id: i64,
}

#[derive(Deserialize)]
struct BucketFile {
    bucket: i32,
    path: String,
    lower: i64,
    upper: i64,
}

#[derive(Deserialize)]
struct HourSnapshot {
    table: String,
    manifests: Vec<HourManifest>,
}

#[derive(Deserialize)]
struct HourManifest {
    hour: i32,
    path: String,
    payloads: Vec<String>,
}

#[derive(Deserialize)]
struct LiveFile {
    path: String,
    role: String,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum ManifestKind {
    Kept,
    Prunable,
    Missing,
    Delete,
}

#[derive(Deserialize)]
struct Manifest {
    kind: ManifestKind,
    path: String,
}

struct Prepared {
    proxy: DelayedS3Proxy,
    labels: BTreeMap<String, String>,
    controls: Vec<Control>,
    dates: DateSnapshot,
    buckets: BucketSnapshot,
}

struct Fixture {
    rest: IsolatedIcebergRestFixture,
    deadline: std::time::Instant,
    prepared: Option<Prepared>,
    reference: Option<reference::ReferenceRun>,
}

#[derive(Default)]
pub(super) struct IcebergManifestPruning {
    fixture: Mutex<Option<Fixture>>,
    intent: SqlIntentOwner,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    AllRows,
    Partition,
    Extremes { pushdown: bool },
    Hours { pushdown: bool },
    Profile,
    Cancel,
}

struct Control {
    label: &'static str,
    sql: String,
    target: ManifestSplitOpenTarget,
    required: Vec<String>,
    skipped: Vec<String>,
    expected: Vec<String>,
    hold: Option<DelayedS3ReadMatch>,
    check: Check,
}

fn proxy_path(path: &str) -> Result<String> {
    let key = path
        .strip_prefix("s3://")
        .context("expected S3 fixture object")?;
    ensure!(
        key.contains('/') && !key.contains('?'),
        "invalid fixture object"
    );
    Ok(format!("/{key}"))
}

fn split_open_target(
    root: &Path,
    label: &str,
    table: &str,
) -> Result<(String, ManifestSplitOpenTarget)> {
    let table = table_name(table)?;
    let (catalog, rest) = table.split_once('.').context("fixture catalog absent")?;
    let (namespace, name) = rest.split_once('.').context("fixture namespace absent")?;
    let barrier_directory = root.join(label);
    fs::create_dir(&barrier_directory)?;
    let target = ManifestSplitOpenTarget {
        catalog: catalog.into(),
        namespace: namespace.into(),
        table: name.into(),
        barrier_directory: barrier_directory.canonicalize()?,
    };
    Ok((table, target))
}

fn label_objects(
    proxy: &DelayedS3Proxy,
    phases: &[Phase],
    hours: &HourSnapshot,
) -> Result<BTreeMap<String, String>> {
    let mut labels = BTreeMap::new();
    for phase in phases {
        for path in
            std::iter::once(&phase.manifest_list).chain(phase.manifests.iter().map(|m| &m.path))
        {
            let index = labels.len();
            if let std::collections::btree_map::Entry::Vacant(entry) = labels.entry(path.clone()) {
                let label = format!("manifest-{index}");
                proxy.label_object(&proxy_path(path)?, &label)?;
                entry.insert(label);
            }
        }
        for file in &phase.files {
            proxy.label_object(&proxy_path(&file.path)?, &file.role)?;
            labels.insert(file.path.clone(), file.role.clone());
        }
    }
    for manifest in &hours.manifests {
        let label = format!("hour-{}", manifest.hour);
        proxy.label_object(&proxy_path(&manifest.path)?, &label)?;
        labels.insert(manifest.path.clone(), label);
    }
    Ok(labels)
}

impl Control {
    fn new(
        root: &Path,
        label: &'static str,
        phase: &Phase,
        historical: bool,
        check: Check,
        labels: &BTreeMap<String, String>,
    ) -> Result<Self> {
        type RowCondition = fn(i64, i32) -> bool;
        let (condition, matches): (&str, RowCondition) = match check {
            Check::AllRows => ("", |_, _| true),
            Check::Extremes { .. } => (" WHERE id <= BIGINT '12' OR id >= BIGINT '21'", |id, _| {
                id <= 12 || id >= 21
            }),
            Check::Partition | Check::Profile | Check::Cancel => (" WHERE p = 1", |_, p| p == 1),
            Check::Hours { .. } => anyhow::bail!("hour controls read the hourly table"),
        };
        let (table, target) = split_open_target(root, label, &phase.table)?;
        let id = phase.snapshot;
        let selection = if historical {
            format!(" FOR VERSION AS OF {id}")
        } else {
            String::new()
        };
        let partition_only = matches!(check, Check::Partition | Check::Profile | Check::Cancel);
        let prefix = if check == Check::Profile {
            "EXPLAIN ANALYZE "
        } else {
            ""
        };
        let sql = format!("{prefix}SELECT value FROM {table}{selection}{condition}");
        let (skipped, required): (Vec<_>, Vec<_>) = phase
            .manifests
            .iter()
            .partition(|m| m.kind == ManifestKind::Prunable && partition_only);
        let mut expected: Vec<_> = phase
            .independent_rows
            .iter()
            .filter(|(id, p, _)| matches(*id, *p))
            .map(|(_, _, value)| value.clone())
            .collect();
        expected.sort();
        let hold = if check == Check::Cancel {
            let path = &required
                .iter()
                .find(|m| m.kind == ManifestKind::Kept)
                .context("cancel control must have a kept source")?
                .path;
            Some(DelayedS3ReadMatch {
                method: Method::GET,
                object_path: proxy_path(path)?,
                object_id: labels[path].clone(),
                range: None,
            })
        } else {
            None
        };
        Ok(Self {
            label,
            sql,
            target,
            required: required
                .into_iter()
                .map(|m| labels[&m.path].clone())
                .collect(),
            skipped: skipped
                .into_iter()
                .map(|m| labels[&m.path].clone())
                .collect(),
            expected,
            hold,
            check,
        })
    }

    /// Read the hours at and after the bound, or those before it.
    fn hour_range(
        root: &Path,
        label: &'static str,
        hours: &HourSnapshot,
        from_bound: bool,
        pushdown: bool,
        labels: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let (table, target) = split_open_target(root, label, &hours.table)?;
        let operator = if from_bound { ">=" } else { "<" };
        let selected = |m: &HourManifest| (m.hour >= BOUND_HOUR) == from_bound;
        let mut expected: Vec<_> = hours
            .manifests
            .iter()
            .filter(|m| selected(m))
            .flat_map(|m| m.payloads.iter().cloned())
            .collect();
        expected.sort();
        // Formats are known only after each manifest is read. The stored
        // hour alone cannot exclude an ORC timestamp near the epoch.
        let required = hours
            .manifests
            .iter()
            .map(|m| labels[&m.path].clone())
            .collect();
        Ok(Self {
            label,
            sql: format!(
                "SELECT payload FROM {table} WHERE ts {operator} TIMESTAMP '2026-05-03 09:00:00'"
            ),
            target,
            required,
            skipped: vec![],
            expected,
            hold: None,
            check: Check::Hours { pushdown },
        })
    }
}

impl Scenario for IcebergManifestPruning {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.pruning")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        use crate::scenario::{
            ScenarioEnv, ScenarioFixture, ScenarioHeavyReason, ScenarioObservation,
        };
        use novarocks_test_functional_catalog::{InputKind, OwnedInput};
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_programs(&["python3", "mvn", "java"])
            .with_references(&[ReferenceInput::TrinoImage])
            .with_environment(super::declarations::DOCKER_ENVIRONMENT)
            .with_environment(&[
                ScenarioEnv::optional_value("JAVA_HOME", "JDK used by the independent Iceberg writer"),
                ScenarioEnv::optional_value("MAVEN_OPTS", "Maven JVM options for the independent writer"),
            ])
            .with_heavy(ScenarioHeavyReason {
                reason: "external-programs",
                detail: "Requires private Docker REST, object store and Spark, the released Trino 484 image, and a JDK/Maven for the Java Iceberg 1.12.0 writer.",
            })
            .with_observation(ScenarioObservation::AfterSetup(
                "freeze finite split-open phases using the producer's current snapshot and metadata paths",
            ));
        declaration
            .owned_inputs
            .extend(super::iceberg_delete_applicability::delete_producer_inputs());
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/sql/fixtures/iceberg-delete-applicability/avro.scala".into(),
            kind: InputKind::Container,
        });
        declaration.owned_inputs.extend(
            [
                "tests/sql/fixtures/iceberg-delete-applicability/manifest-pruning.scala",
                "tests/sql/fixtures/iceberg-manifest-pruning/reference.py",
                "tests/sql/fixtures/iceberg-manifest-pruning/pom.xml",
                "tests/sql/fixtures/iceberg-manifest-pruning/ManifestPruningWriter.java",
            ]
            .map(|path| OwnedInput {
                path: path.into(),
                kind: InputKind::Member,
            }),
        );
        declaration.owned_inputs.extend(
            [
                "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
                "docker/iceberg-rest/trino_fixture.py",
                "docker/iceberg-rest/trino_run.py",
                "docker/iceberg-rest/trino_client_protocol_probe.py",
            ]
            .map(|path| OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            }),
        );
        declaration
    }

    fn name(&self) -> &'static str {
        "connector/iceberg-manifest-pruning"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::FaultScenario,
            "manifest pruning requires the fault-scenario launch profile"
        );
        Ok(())
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        reference::check_writer_commands()
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manifest fixture lock poisoned"))?;
        ensure!(slot.is_none(), "manifest fixture launched twice");
        let rest = IsolatedIcebergRestFixture::start_with_spark_until(root, deadline)?;
        let fixture = slot.insert(Fixture {
            rest,
            deadline,
            prepared: None,
            reference: None,
        });
        let receipt = produce_delete_receipt(&fixture.rest, root, deadline, MODE)?;
        let mut phases: Vec<Phase> =
            serde_json::from_value(receipt.value["phase_controls"].clone())?;
        fs::write(
            root.join("manifest-pruning-input.json"),
            serde_json::to_vec_pretty(&json!({
                "receipt": receipt.path,
                "sha256": receipt.sha256,
                "runtime": fixture.rest.runtime_identity()?,
            }))?,
        )?;
        let proxy = DelayedS3Proxy::start(DelayedS3Config {
            downstream: fixture.rest.endpoints().minio_endpoint.clone(),
            delay: Duration::ZERO,
        })?;
        let dates = phases
            .iter_mut()
            .find_map(|phase| phase.ship_dates.take())
            .context("date snapshot absent from manifest receipt")?;
        let buckets = phases
            .iter_mut()
            .find_map(|phase| phase.bucket_files.take())
            .context("bucket snapshot absent from manifest receipt")?;
        let hours = phases
            .iter_mut()
            .find_map(|phase| phase.hour_manifests.take())
            .context("hour manifests absent from manifest receipt")?;
        let hour_values: Vec<_> = hours.manifests.iter().map(|m| m.hour).collect();
        ensure!(
            hour_values.len() == 4 && (493_831..=493_834).all(|hour| hour_values.contains(&hour)),
            "expected one manifest for each of four hours, got {hour_values:?}"
        );
        let labels = label_objects(&proxy, &phases, &hours)?;
        let phase = |name| {
            phases
                .iter()
                .find(|phase| phase.case == name)
                .context("phase control omitted from producer receipt")
        };
        let current = phase("current")?;
        let old = phase("historical")?;
        let missing = phase("missing-summary")?;
        let specs = [
            ("read-all", current, false, Check::AllRows),
            (
                "extremes-off",
                current,
                false,
                Check::Extremes { pushdown: false },
            ),
            (
                "extremes-on",
                current,
                false,
                Check::Extremes { pushdown: true },
            ),
            ("current", current, false, Check::Partition),
            ("historical", old, true, Check::Partition),
            ("profile", current, false, Check::Profile),
            ("missing-summary", missing, false, Check::Partition),
            ("cancel", current, false, Check::Cancel),
        ];
        let mut controls = specs
            .into_iter()
            .map(|(label, phase, historical, check)| {
                Control::new(root, label, phase, historical, check, &labels)
            })
            .collect::<Result<Vec<_>>>()?;
        for (label, from_bound, pushdown) in [
            ("hours-from-off", true, false),
            ("hours-from-on", true, true),
            ("hours-before-on", false, true),
        ] {
            controls.push(Control::hour_range(
                root, label, &hours, from_bound, pushdown, &labels,
            )?);
        }
        fixture.prepared = Some(Prepared {
            dates,
            buckets,
            proxy,
            labels,
            controls,
        });
        let input = fixture.prepared.as_ref().unwrap();
        delete_catalogs(
            root,
            &fixture.rest,
            false,
            input.proxy.endpoint(),
            [
                (
                    super::iceberg_delete_applicability::CATALOG,
                    source_read_properties(),
                ),
                (MEMORY_CATALOG, BTreeMap::new()),
            ],
        )
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manifest fixture lock poisoned"))?;
        let input = slot
            .as_ref()
            .and_then(|fixture| fixture.prepared.as_ref())
            .context("phase controls missing")?;
        let statements = input
            .controls
            .iter()
            .map(|control| StatementSpec {
                sql: control.sql.clone(),
                faults: vec![],
                observations: vec![],
            })
            .collect();
        let targets = input
            .controls
            .iter()
            .map(|control| &control.target)
            .cloned()
            .collect::<Vec<_>>();
        Ok(Some(self.intent.freeze_manifest_split_open(
            statements,
            &targets,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manifest fixture lock poisoned"))?;
        let fixture = slot.as_mut().context("manifest fixture missing")?;
        let input = fixture.prepared.as_ref().context("phase inputs missing")?;
        let root = context.scenario_root().to_path_buf();
        fs::write(
            root.join("object-labels.json"),
            serde_json::to_vec_pretty(&input.labels)?,
        )?;
        let controls = input
            .controls
            .iter()
            .enumerate()
            .try_for_each(|(index, control)| {
                execute_control(context, &input.proxy, control, self.intent.take(index)?)
            });
        // Read the bucketed table even after a failed control, so one run
        // records the objects requested by both partition transforms.
        let buckets = verify_bucket_pruning(context, &input.proxy, &input.buckets);
        match (controls, buckets) {
            (Err(error), Err(bucket)) => {
                return Err(error.context(format!("bucket pruning also failed: {bucket:#}")));
            }
            (controls, buckets) => controls.and(buckets)?,
        }
        verify_date_pruning(context, &input.proxy, &input.dates)?;
        verify_metadata_reuse(context, input)?;
        await_resource_convergence(context, &baseline, "manifest pruning split operations")?;
        context.action("verified split-open object reads, historical and current row bags, profile, and cancelled manifest read exit");
        let image = context
            .reference()
            .trino_image
            .as_ref()
            .context("Trino reference image missing")?;
        fixture.reference = Some(reference::ReferenceRun::register(
            &root,
            &fixture.rest,
            fixture.deadline,
            image,
        )?);
        fixture.reference.as_ref().unwrap().run(context)?;
        context.action("compared pinned Java Iceberg input rows with Trino 484 and NovaRocks");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manifest fixture lock poisoned"))?;
        let Some(Fixture {
            mut rest,
            prepared,
            reference,
            ..
        }) = slot.take()
        else {
            return Ok(());
        };
        drop(prepared);
        let cleanup = reference.map_or(Ok(()), reference::ReferenceRun::cleanup);
        with_cleanup(cleanup, rest.shutdown())
    }
}

const MEMORY_CATALOG: &str = "manifest_memory";

/// The control catalog must always reach the origin. A separate catalog
/// observes the same snapshots with the default coordinator memory policy.
fn verify_metadata_reuse(context: &mut ScenarioContext, input: &Prepared) -> Result<()> {
    let mut session = pruning_session(context)?;
    let mut seen = std::collections::BTreeSet::new();
    input.proxy.take_event_log()?;
    for (index, label) in ["historical", "read-all", "read-all"]
        .into_iter()
        .enumerate()
    {
        let control = input
            .controls
            .iter()
            .find(|control| control.label == label)
            .context("missing metadata control")?;
        let sql = control.sql.replacen(
            super::iceberg_delete_applicability::CATALOG,
            MEMORY_CATALOG,
            1,
        );
        let mut rows = released_rows(&session.execute(sql)?)?;
        rows.sort();
        ensure!(
            rows == control.expected,
            "metadata reuse changed the snapshot row bag for {label}"
        );
        let events = input.proxy.take_event_log()?;
        fs::write(
            context
                .scenario_root()
                .join(format!("metadata-{index}.json")),
            serde_json::to_vec_pretty(&event_rows(&events))?,
        )?;
        for object in &control.required {
            let mut observed = events
                .iter()
                .filter(|event| event.object_id.as_ref() == Some(object));
            if seen.insert(object.clone()) {
                ensure!(
                    observed.any(|event| event.kind == DelayedS3EventKind::BodyComplete
                        && event.method == Method::GET
                        && event.bytes > 0),
                    "cold manifest {object} was not loaded"
                );
            } else {
                ensure!(
                    !observed.any(|event| event.kind == DelayedS3EventKind::Arrived
                        && (event.method == Method::GET || event.method == Method::HEAD)),
                    "hot manifest {object} reached the source"
                );
            }
        }
    }
    context.action("verified historical and current manifest reuse without repeated HEAD or GET");
    Ok(())
}

fn pruning_session(context: &ScenarioContext) -> Result<SqlSession> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    session.execute("SET SESSION novarocks_enable_scan_datacache = false")?;
    session.execute("SET SESSION enable_dynamic_filtering = false")?;
    session.execute("SET SESSION novarocks_explain_detail = 'CONTRACT'")?;
    Ok(session)
}

struct PushdownRun {
    plan: Vec<String>,
    planning: Vec<DelayedS3Event>,
    result: StatementResult,
    events: Vec<DelayedS3Event>,
}

/// Record all object requests of one statement, without a split-open barrier.
fn run_with_pushdown(
    session: &mut SqlSession,
    proxy: &DelayedS3Proxy,
    sql: &str,
    enabled: bool,
) -> Result<PushdownRun> {
    session.execute(format!(
        "SET SESSION novarocks_enable_connector_static_predicate_pushdown = {enabled}"
    ))?;
    let plan = released_rows(&session.execute(format!("EXPLAIN {sql}"))?)?;
    let planning = proxy.take_event_log()?;
    let result = session.execute(sql)?;
    let events = proxy.take_event_log()?;
    Ok(PushdownRun {
        plan,
        planning,
        result,
        events,
    })
}

fn verify_filter_offer(name: &str, plan: &[String], enabled: bool) -> Result<()> {
    let disposition = if enabled {
        "pruning-only"
    } else {
        "not-offered"
    };
    ensure!(
        plan.iter().any(|line| line.contains("connector-filter ")
            && line.contains(&format!("disposition={disposition}"))),
        "{name}: incorrect filter"
    );
    Ok(())
}

/// `candidates` maps each data object label to whether the predicate can match it.
fn verify_data_reads(
    name: &str,
    enabled: bool,
    candidates: &BTreeMap<String, bool>,
    events: &[DelayedS3Event],
) -> Result<()> {
    for (label, candidate) in candidates {
        let mut reads = events
            .iter()
            .filter(|e| e.method == Method::GET && e.object_id.as_ref() == Some(label));
        if enabled && !candidate {
            ensure!(
                !reads.any(|e| e.kind == DelayedS3EventKind::Arrived),
                "{name}: requested excluded {label}"
            );
        } else {
            ensure!(
                reads.any(|e| e.kind == DelayedS3EventKind::BodyComplete && e.bytes > 0),
                "{name}: missing completed GET for {label}"
            );
        }
    }
    Ok(())
}

fn verify_bucket_pruning(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    buckets: &BucketSnapshot,
) -> Result<()> {
    let table = table_name(&buckets.table)?;
    let mut session = pruning_session(context)?;
    let mut objects = BTreeMap::new();
    for file in &buckets.files {
        ensure!(
            file.lower < 42 && 42 < file.upper,
            "id bounds alone exclude bucket {}",
            file.bucket
        );
        let label = format!("bucket-{}", file.bucket);
        proxy.label_object(&proxy_path(&file.path)?, &label)?;
        objects.insert(label, file.bucket == buckets.target_bucket);
    }
    ensure!(
        buckets.files.len() == 16
            && objects.len() == 16
            && objects.values().filter(|&&hit| hit).count() == 1,
        "expected sixteen distinct bucket files with one candidate"
    );
    let mut expected = buckets.kept_rows.clone();
    expected.sort();
    ensure!(
        expected.len() == 2
            && expected
                .iter()
                .all(|&(id, row_id)| id == 42 && row_id != buckets.deleted_row_id),
        "expected two surviving rows beside the deleted row"
    );
    let sql = format!(
        "SELECT id, row_id FROM {table} FOR VERSION AS OF {} WHERE id = 42",
        buckets.snapshot
    );
    for enabled in [false, true] {
        let name = format!("bucket-{enabled}");
        let run = run_with_pushdown(&mut session, proxy, &sql, enabled)?;
        let mut rows = run
            .result
            .rows
            .iter()
            .map(|row| match row.as_slice() {
                [TrinoValue::Integer(id), TrinoValue::Integer(row_id)] => Ok((*id, *row_id)),
                _ => anyhow::bail!("{name}: expected two BIGINT values, got {row:?}"),
            })
            .collect::<Result<Vec<_>>>()?;
        rows.sort();
        fs::write(
            context.scenario_root().join(format!("{name}.json")),
            serde_json::to_vec_pretty(&json!({
                "sql": sql, "pushdown": enabled, "plan": run.plan, "rows": rows,
                "before_query": event_rows(&run.planning), "query": event_rows(&run.events),
                "candidates": objects,
            }))?,
        )?;
        ensure!(
            rows == expected,
            "{name}: expected {expected:?}, observed {rows:?} (deleted row_id {})",
            buckets.deleted_row_id
        );
        verify_filter_offer(&name, &run.plan, enabled)?;
        verify_data_reads(&name, enabled, &objects, &run.events)?;
    }
    context.action("verified bucket equality against sixteen pinned files, a position delete and two sets of data GETs");
    Ok(())
}

fn verify_date_pruning(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    dates: &DateSnapshot,
) -> Result<()> {
    let table = table_name(&dates.table)?;
    let mut session = pruning_session(context)?;
    let mut objects = BTreeMap::new();
    for file in &dates.files {
        ensure!(
            file.rows == 2 && file.lower <= file.upper,
            "invalid date file metrics"
        );
        let label = format!("date-{}", file.lower);
        proxy.label_object(&proxy_path(&file.path)?, &label)?;
        // Date32 days for [1995-01-01, 1996-01-01).
        let intersects = file.lower < 9496 && file.upper >= 9131;
        objects.insert(label, intersects);
    }
    ensure!(
        dates.files.len() == 3
            && objects.len() == 3
            && objects.values().filter(|&&hit| hit).count() == 1,
        "expected three distinct date files with one candidate"
    );
    for (form, predicate) in [
        (
            "literal",
            "d >= DATE '1995-01-01' AND d < DATE '1996-01-01'",
        ),
        (
            "folded",
            "d >= CAST('1995-01-01' AS DATE) AND d < date_add('year', 1, DATE '1995-01-01')",
        ),
    ] {
        let sql = format!(
            "SELECT count(*) FROM {table} FOR VERSION AS OF {} WHERE {predicate}",
            dates.snapshot
        );
        for enabled in [false, true] {
            let PushdownRun {
                plan,
                planning,
                result,
                events,
            } = run_with_pushdown(&mut session, proxy, &sql, enabled)?;
            let name = format!("date-{form}-{enabled}");
            let count = match result.rows.as_slice() {
                [row] => match row.as_slice() {
                    [TrinoValue::Integer(n)] => *n,
                    _ => anyhow::bail!("{name}: expected one BIGINT, got {row:?}"),
                },
                rows => anyhow::bail!("{name}: expected one result row, got {rows:?}"),
            };
            fs::write(
                context.scenario_root().join(format!("{name}.json")),
                serde_json::to_vec_pretty(&json!({
                    "sql": sql, "pushdown": enabled, "plan": plan, "count": count,
                    "before_query": event_rows(&planning), "query": event_rows(&events),
                    "intersects": objects,
                }))?,
            )?;
            ensure!(count == 2, "{name}: unexpected count");
            verify_filter_offer(&name, &plan, enabled)?;
            if enabled {
                for bound in ["[1995-01-01,+inf)", "(-inf,1996-01-01)"] {
                    ensure!(
                        plan.iter().any(|line| line.contains("column=d ")
                            && line.contains(bound)
                            && line.contains("null_allowed=false")),
                        "{name}: missing range {bound}"
                    );
                }
            }
            verify_data_reads(&name, enabled, &objects, &events)?;
        }
    }
    context.action("verified literal and folded date ranges against pinned file metrics and four sets of data GETs");
    Ok(())
}

pub(super) fn event_rows(events: &[DelayedS3Event]) -> Vec<Value> {
    events
        .iter()
        .map(|e| {
            json!({
                "kind": format!("{:?}", e.kind),
                "request_id": e.request_id,
                "connection_id": e.connection_id,
                "method": e.method.as_str(),
                "object_id": e.object_id,
                "range": e.range,
                "bytes": e.bytes,
            })
        })
        .collect()
}

fn released_rows(result: &StatementResult) -> Result<Vec<String>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 1,
        "expected one varchar result column"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(value)] => Ok(value.clone()),
            _ => anyhow::bail!("expected one text value per row: {row:?}"),
        })
        .collect()
}

fn verify_profile(rows: &[String], expected: usize) -> Result<()> {
    let output = format!("/ Rows: {expected}");
    let scan = format!("act={{rows={expected},");
    ensure!(
        rows.iter().any(|line| line.ends_with(&output)),
        "PROFILE did not execute the expected output rows"
    );
    let Some(header) = rows
        .iter()
        .position(|line| line.trim_start().starts_with("SCAN "))
    else {
        anyhow::bail!("PROFILE omitted the physical scan");
    };
    let scan_details = rows[header + 1..]
        .iter()
        .take_while(|line| !line.contains(" [fragment="));
    ensure!(
        scan_details
            .into_iter()
            .any(|line| line.trim_start().starts_with(&scan)),
        "PROFILE omitted or disagreed with the physical scan's output rows"
    );
    Ok(())
}

// Include both sides of the FE barrier. An aborted GET is still an
// attempted read, but only a complete nonempty body proves a positive read.
fn verify_content_reads(
    control: &Control,
    planning: &[DelayedS3Event],
    execution: &[DelayedS3Event],
) -> Result<()> {
    for label in [
        "data-keep",
        "data-later",
        "data-other",
        "equality-delete",
        "position-delete",
    ] {
        let mut reads = planning
            .iter()
            .chain(execution)
            .filter(|e| e.method == Method::GET && e.object_id.as_deref() == Some(label));
        if label == "data-later" && control.check == (Check::Extremes { pushdown: true }) {
            ensure!(
                !reads.any(|e| e.kind == DelayedS3EventKind::Arrived),
                "{} requested excluded data object {label}",
                control.label
            );
        } else {
            ensure!(
                reads.any(|e| e.kind == DelayedS3EventKind::BodyComplete && e.bytes > 0),
                "{} missing completed GET for {label}",
                control.label
            );
        }
    }
    Ok(())
}

/// Wait until the statement stops before it opens the splits of its table,
/// and return the marker line without the token.
pub(super) fn await_split_open<T: Send + 'static>(
    context: &mut ScenarioContext,
    actor: &ScanActor<T>,
    token: &str,
    label: &str,
) -> Result<String> {
    loop {
        let log = context.handle().fe_log_contents()?;
        if let Some(line) = log.lines().find(|line| {
            line.contains(ICEBERG_MANIFEST_SPLIT_OPEN)
                && line
                    .split_ascii_whitespace()
                    .any(|field| field.strip_prefix("token=") == Some(token))
        }) {
            return Ok(line.replace(token, "<redacted>"));
        }
        ensure!(
            !actor.is_finished(),
            "{label} finished before the FE split-open barrier"
        );
        thread::sleep(
            context
                .remaining("await exact split-open marker")?
                .min(Duration::from_millis(20)),
        );
    }
}

fn execute_control(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    control: &Control,
    statement: super::sql_execution_controls::SelectedStatement,
) -> Result<()> {
    let root = &control.target.barrier_directory;
    let trigger = root.join(SPLIT_OPEN_TRIGGER);
    let token = statement.token.clone();
    fs::write(
        root.join("before-query.json"),
        serde_json::to_vec_pretty(&event_rows(&proxy.take_event_log()?))?,
    )?;
    fs::write(&trigger, format!("token={token}\n"))?;
    let check = control.check;
    let actor = match ScanActor::start_with_setup(
        context,
        control.sql.clone(),
        Some(statement),
        move |session| {
            if let Check::Extremes { pushdown } | Check::Hours { pushdown } = check {
                session.execute(format!(
                    "SET SESSION novarocks_enable_connector_static_predicate_pushdown = {pushdown}"
                ))?;
            }
            Ok(())
        },
        Ok,
    ) {
        Ok(actor) => actor,
        Err(error) => {
            return with_cleanup(Err(error), fs::remove_file(&trigger).map_err(Into::into));
        }
    };
    let result = (|| -> Result<()> {
        let marker = await_split_open(context, &actor, &token, control.label)?;
        fs::write(root.join("phase.txt"), &marker)?;
        let planning = proxy.take_event_log()?;
        fs::write(
            root.join("planning-objects.json"),
            serde_json::to_vec_pretty(&event_rows(&planning))?,
        )?;
        let hold = control
            .hold
            .clone()
            .map(|key| proxy.hold_next_read_matching(key, DelayedS3HoldMode::BeforeForward))
            .transpose()?;
        fs::remove_file(&trigger)?;
        if let Some(hold) = hold {
            let operation = (|| -> Result<()> {
                hold.wait_until_entered(context.remaining("await candidate manifest GET")?)?;
                actor.cancel()?;
                hold.release();
                hold.wait_until_cancelled_read_exited(
                    context.remaining("await actual manifest GET exit")?,
                )?;
                let terminal = actor
                    .done
                    .recv_timeout(context.remaining("await cancelled statement")?)?;
                ensure!(
                    matches!(&terminal, Err(StatementFailure::Trino(error))
                        if error.error_code == 3 && error.error_name == "USER_CANCELED"
                            && error.error_type == "USER_ERROR"),
                    "protected manifest read returned {terminal:?}"
                );
                fs::write(
                    root.join("cancelled-read.json"),
                    serde_json::to_vec_pretty(&json!({
                        "query_id": actor.client_query_id,
                        "terminal": format!("{terminal:?}"),
                        "read_exit": format!("{:?}", hold.read_exit_observation()?),
                    }))?,
                )?;
                Ok(())
            })();
            hold.release();
            fs::write(
                root.join("split-objects.json"),
                serde_json::to_vec_pretty(&event_rows(&proxy.take_event_log()?))?,
            )?;
            return operation;
        }
        let result = actor
            .done
            .recv_timeout(context.remaining("await manifest query result")?)??;
        let events = proxy.take_event_log()?;
        let mut rows = released_rows(&result)?;
        fs::write(
            root.join("split-objects.json"),
            serde_json::to_vec_pretty(&event_rows(&events))?,
        )?;
        fs::write(root.join("rows.json"), serde_json::to_vec_pretty(&rows)?)?;
        for label in &control.skipped {
            ensure!(
                !events.iter().any(|e| e.kind == DelayedS3EventKind::Arrived
                    && e.method == Method::GET
                    && e.object_id.as_ref() == Some(label)),
                "{} opened excluded source {label}",
                control.label
            );
        }
        for label in &control.required {
            ensure!(
                events
                    .iter()
                    .any(|e| e.kind == DelayedS3EventKind::BodyComplete
                        && e.method == Method::GET
                        && e.object_id.as_ref() == Some(label)
                        && e.bytes > 0),
                "{} failed to observe a candidate/delete manifest body for {label}",
                control.label
            );
        }
        if matches!(control.check, Check::Extremes { .. } | Check::AllRows) {
            verify_content_reads(control, &planning, &events)?;
        }
        if control.check == Check::Profile {
            verify_profile(&rows, control.expected.len())?;
        } else {
            rows.sort();
            ensure!(
                rows == control.expected,
                "{} row bag differed: expected {:?}, observed {rows:?}",
                control.label,
                control.expected
            );
        }
        Ok(())
    })();
    let barrier = match fs::remove_file(&trigger) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    };
    actor.settle(context, with_cleanup(result, barrier))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenarios::iceberg_delete_applicability::CATALOG;

    #[test]
    fn manifest_controls_use_the_current_producer_receipt() {
        let root = tempfile::tempdir().unwrap();
        let phase = Phase {
            case: "old".into(),
            ship_dates: None,
            bucket_files: None,
            hour_manifests: None,
            table: "producer.ns.orders".into(),
            snapshot: 48377,
            manifest_list: "s3://warehouse/manifest-list.avro".into(),
            files: Vec::new(),
            manifests: vec![
                Manifest {
                    kind: ManifestKind::Kept,
                    path: "s3://warehouse/kept.avro".into(),
                },
                Manifest {
                    kind: ManifestKind::Prunable,
                    path: "s3://warehouse/skip.avro".into(),
                },
            ],
            independent_rows: vec![(1, 1, "kept".into()), (2, 2, "pruned".into())],
        };
        let labels = BTreeMap::from([
            ("s3://warehouse/kept.avro".into(), "kept-label".into()),
            ("s3://warehouse/skip.avro".into(), "other-label".into()),
        ]);
        let historical = Control::new(
            root.path(),
            "history",
            &phase,
            true,
            Check::Partition,
            &labels,
        )
        .unwrap();
        assert_eq!(
            historical.sql,
            format!("SELECT value FROM {CATALOG}.ns.orders FOR VERSION AS OF 48377 WHERE p = 1")
        );
        assert_eq!(historical.required, ["kept-label"]);
        assert_eq!(historical.skipped, ["other-label"]);
        assert_eq!(historical.expected, ["kept"]);
        let cancellation =
            Control::new(root.path(), "cancel", &phase, false, Check::Cancel, &labels).unwrap();
        let hold = cancellation.hold.unwrap();
        assert_eq!(hold.object_path, "/warehouse/kept.avro");
        assert_eq!(hold.object_id, "kept-label");
    }

    /// The split between required and skipped manifests is private to the control.
    #[test]
    fn hour_controls_read_all_manifests_and_filter_at_the_bound() {
        let root = tempfile::tempdir().unwrap();
        let hours = HourSnapshot {
            table: "producer.ns.events".into(),
            manifests: [
                (493_834, "after"),
                (493_832, "before"),
                (493_833, "at bound"),
            ]
            .map(|(hour, payload)| HourManifest {
                hour,
                path: format!("s3://warehouse/{hour}.avro"),
                payloads: vec![payload.into(), payload.into()],
            })
            .into(),
        };
        let labels: BTreeMap<_, _> = hours
            .manifests
            .iter()
            .map(|m| (m.path.clone(), m.hour.to_string()))
            .collect();
        let control = |label, from_bound, pushdown| {
            Control::hour_range(root.path(), label, &hours, from_bound, pushdown, &labels).unwrap()
        };

        let off = control("off", true, false);
        assert_eq!(off.required, ["493834", "493832", "493833"]);
        assert!(off.skipped.is_empty());
        assert_eq!(off.expected, ["after", "after", "at bound", "at bound"]);

        let from = control("from", true, true);
        assert_eq!(
            from.sql,
            format!(
                "SELECT payload FROM {CATALOG}.ns.events WHERE ts >= TIMESTAMP '2026-05-03 09:00:00'"
            )
        );
        assert_eq!(from.required, off.required);
        assert!(from.skipped.is_empty());
        assert_eq!(from.expected, off.expected);

        let before = control("before", false, true);
        assert!(before.sql.contains(" ts < "));
        assert_eq!(before.required, off.required);
        assert!(before.skipped.is_empty());
        assert_eq!(before.expected, ["before", "before"]);
    }
}
