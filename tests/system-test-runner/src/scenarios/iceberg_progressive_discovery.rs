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
//! Splits handed out while later Iceberg manifests are still being read.
//!
//! These post-planning checks use the split-open barrier to exclude any reads
//! made for statistics. The cold projection scenario starts before submission.

mod cold_projection;
pub(super) use cold_projection::IcebergColdProjection;

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::iceberg_delete_applicability::{
    CATALOG, set_page_cache, source_read_properties, with_cleanup,
};
use super::iceberg_manifest_pruning::{SPLIT_OPEN_TRIGGER, await_split_open, event_rows};
use super::mv_uea7::ManagedMvRestFixture;
use super::paimon::scan_statement_actor::ScanActor;
use super::sql_execution_controls::{
    ManifestSplitOpenTarget, SelectedStatement, SqlIntentOwner, StatementSpec,
};
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::LaunchProfile;
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::delayed_s3::{
    DelayedS3Event, DelayedS3EventKind, DelayedS3HoldMode, DelayedS3Proxy, DelayedS3ReadHold,
    DelayedS3ReadMatch,
};
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use reqwest::Method;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

const NAMESPACE: &str = "progressive";
const PAIRS: &[&str] = &["(1), (2), (3)", "(4), (5), (6)"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Check {
    /// A data file is read while a manifest it does not depend on is held.
    Progress {
        held: &'static str,
        read: &'static str,
    },
    /// One manifest is held, then disappears from the store.
    LateFailure { committed: &'static str },
    /// One manifest is held, then the statement is cancelled.
    Cancel,
    /// A join whose build side leaves one partition of `facts`.
    DynamicFilter { enabled: bool },
}

struct Case {
    name: &'static str,
    /// The table whose splits wait at the barrier.
    table: &'static str,
    sql: &'static str,
    /// Sorted result, where the statement returns rows.
    rows: &'static [i64],
    check: Check,
}

const CASES: &[Case] = &[
    Case {
        name: "second-manifest-held",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows",
        rows: &[1, 3, 4, 5, 6],
        check: Check::Progress {
            held: "deleted_rows-manifest-1",
            read: "deleted_rows-data-0",
        },
    },
    Case {
        name: "first-manifest-held",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows",
        rows: &[1, 3, 4, 5, 6],
        check: Check::Progress {
            held: "deleted_rows-manifest-0",
            read: "deleted_rows-data-1",
        },
    },
    Case {
        name: "second-manifest-held-with-predicate",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows WHERE id >= 3",
        rows: &[3, 4, 5, 6],
        check: Check::Progress {
            held: "deleted_rows-manifest-1",
            read: "deleted_rows-data-0",
        },
    },
    Case {
        name: "first-manifest-held-with-predicate",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows WHERE id <= 4",
        rows: &[1, 3, 4],
        check: Check::Progress {
            held: "deleted_rows-manifest-0",
            read: "deleted_rows-data-1",
        },
    },
    Case {
        name: "other-source",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows \
              UNION ALL SELECT id FROM uea4g_native.progressive.other",
        rows: &[1, 3, 4, 5, 6, 71, 72],
        check: Check::Progress {
            held: "deleted_rows-delete-manifest",
            read: "other-data-0",
        },
    },
    Case {
        name: "dynamic-filter",
        table: "facts",
        sql: "SELECT f.id FROM uea4g_native.progressive.facts f \
              JOIN uea4g_native.progressive.choices c ON f.p = c.p WHERE c.k = 1",
        rows: &[1, 2, 3],
        check: Check::DynamicFilter { enabled: true },
    },
    Case {
        name: "dynamic-filter-off",
        table: "facts",
        sql: "SELECT f.id FROM uea4g_native.progressive.facts f \
              JOIN uea4g_native.progressive.choices c ON f.p = c.p WHERE c.k = 1",
        rows: &[1, 2, 3],
        check: Check::DynamicFilter { enabled: false },
    },
    Case {
        name: "late-failure-select",
        table: "lost_select",
        sql: "SELECT id FROM uea4g_native.progressive.lost_select",
        rows: &[],
        check: Check::LateFailure {
            committed: "lost_select",
        },
    },
    Case {
        name: "late-failure-insert",
        table: "lost_insert",
        sql: "INSERT INTO uea4g_native.progressive.sink \
              SELECT id FROM uea4g_native.progressive.lost_insert",
        rows: &[],
        check: Check::LateFailure { committed: "sink" },
    },
    Case {
        name: "late-failure-delete",
        table: "lost_delete",
        sql: "DELETE FROM uea4g_native.progressive.lost_delete WHERE id % 2 = 0",
        rows: &[],
        check: Check::LateFailure {
            committed: "lost_delete",
        },
    },
    Case {
        name: "cancel",
        table: "deleted_rows",
        sql: "SELECT id FROM uea4g_native.progressive.deleted_rows",
        rows: &[],
        check: Check::Cancel,
    },
];

struct Fixture {
    rest: ManagedMvRestFixture,
    proxy: Option<DelayedS3Proxy>,
    targets: Vec<ManifestSplitOpenTarget>,
}

#[derive(Default)]
pub(super) struct IcebergProgressiveDiscovery {
    fixture: Mutex<Option<Fixture>>,
    intent: SqlIntentOwner,
}

impl Scenario for IcebergProgressiveDiscovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.read",
            secondary: &["iceberg.pruning"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_environment(super::declarations::DOCKER_ENVIRONMENT)
            .with_heavy(super::declarations::PRIVATE_REST)
            .with_observation(ScenarioObservation::DuringExecution(
                "worker reads of data files while one manifest of the same statement is held",
            ));
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs".into(),
            kind: InputKind::Container,
        });
        declaration
    }

    fn name(&self) -> &'static str {
        "connector/iceberg-progressive-discovery"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.lock()?;
        ensure!(slot.is_none(), "progressive fixture launched twice");
        let fixture = slot.insert(Fixture {
            rest: ManagedMvRestFixture::start_with_selected_storage(root, deadline)?,
            proxy: None,
            targets: Vec::new(),
        });
        let proxy = fixture.proxy.insert(fixture.rest.delayed_object_proxy()?);
        fixture.targets = CASES
            .iter()
            .map(|case| {
                let barrier_directory = root.join(case.name);
                fs::create_dir(&barrier_directory)?;
                Ok(ManifestSplitOpenTarget {
                    catalog: CATALOG.into(),
                    namespace: NAMESPACE.into(),
                    table: case.table.into(),
                    barrier_directory: barrier_directory.canonicalize()?,
                })
            })
            .collect::<Result<_>>()?;
        let mut launch = fixture.rest.static_launch_with_properties(
            &root.join("reader-catalog"),
            CATALOG,
            fixture.rest.rest_uri(),
            proxy.endpoint(),
            source_read_properties(),
        )?;
        set_page_cache(&mut launch.config_overlay, false);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let slot = self.lock()?;
        let fixture = slot.as_ref().context("progressive fixture missing")?;
        let statements = CASES
            .iter()
            .map(|case| StatementSpec {
                sql: case.sql.into(),
                faults: vec![],
                observations: vec![],
            })
            .collect();
        Ok(Some(self.intent.freeze_manifest_split_open(
            statements,
            &fixture.targets,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let slot = self.lock()?;
        let fixture = slot.as_ref().context("progressive fixture missing")?;
        let proxy = fixture.proxy.as_ref().context("S3 proxy missing")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let objects = create_tables(&mut session, proxy)?;
        fs::write(
            context.scenario_root().join("objects.json"),
            serde_json::to_vec_pretty(&objects)?,
        )?;
        let baseline = resource_baseline(context)?;
        for (index, (case, target)) in CASES.iter().zip(&fixture.targets).enumerate() {
            Run {
                case,
                root: &target.barrier_directory,
                fixture,
                proxy,
                objects: &objects,
            }
            .execute(context, &mut session, self.intent.take(index)?)
            .with_context(|| case.name)?;
            context.action(format!("verified {}", case.name));
        }
        await_resource_convergence(context, &baseline, "progressive manifest reads")
    }

    fn teardown(&self) -> Result<()> {
        let Some(Fixture {
            mut rest, proxy, ..
        }) = self.lock()?.take()
        else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
    }
}

impl IcebergProgressiveDiscovery {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Option<Fixture>>> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("progressive fixture lock poisoned"))
    }
}

/// Create the inputs and return the location of every object by its label.
/// `<table>-manifest-<n>` and `<table>-data-<n>` belong to the n-th insert.
fn create_tables(
    session: &mut SqlSession,
    proxy: &DelayedS3Proxy,
) -> Result<BTreeMap<String, String>> {
    session.execute(format!("CREATE SCHEMA {CATALOG}.{NAMESPACE}"))?;
    let mut objects = BTreeMap::new();
    let tables: &[(&str, &str, &[&str])] = &[
        ("deleted_rows", "(id BIGINT)", PAIRS),
        ("other", "(id BIGINT)", &["(71), (72)"]),
        (
            "facts",
            "(id BIGINT, p INTEGER) WITH (partitioning = ARRAY['p'])",
            &["(1, 1), (2, 1), (3, 1)", "(4, 2), (5, 2), (6, 2)"],
        ),
        ("choices", "(p INTEGER, k INTEGER)", &["(1, 1), (2, 2)"]),
        ("lost_select", "(id BIGINT)", PAIRS),
        ("lost_insert", "(id BIGINT)", PAIRS),
        ("lost_delete", "(id BIGINT)", PAIRS),
        ("sink", "(id BIGINT)", &["(100)"]),
    ];
    for (table, columns, inserts) in tables {
        objects.extend(populate_table(
            session,
            table,
            columns,
            inserts,
            1,
            *table == "deleted_rows",
        )?);
    }
    for (label, location) in &objects {
        proxy.label_object(&object_path(location)?, label)?;
    }
    Ok(objects)
}

// Identify each insert by set difference, independent of manifest list order.
fn populate_table(
    session: &mut SqlSession,
    table: &str,
    columns: &str,
    inserts: &[&str],
    first_files: usize,
    delete: bool,
) -> Result<BTreeMap<String, String>> {
    session.execute(format!(
        "CREATE TABLE {CATALOG}.{NAMESPACE}.{table} {columns}"
    ))?;
    let mut objects = BTreeMap::new();
    let mut known = BTreeSet::new();
    for (index, values) in inserts.iter().enumerate() {
        session.execute(format!(
            "INSERT INTO {CATALOG}.{NAMESPACE}.{table} VALUES {values}"
        ))?;
        let path = one_new_manifest(session, table, &mut known)?;
        objects.insert(format!("{table}-manifest-{index}"), path);
        let files = added_paths(session, table, "files", "file_path", &mut known)?;
        let count = if index == 0 { first_files } else { 1 };
        ensure!(
            files.len() == count,
            "expected {count} new files for {table} insert {index}, got {files:?}"
        );
        for (ordinal, file) in files.into_iter().enumerate() {
            let suffix = if count == 1 {
                String::new()
            } else {
                format!("-{ordinal}")
            };
            objects.insert(format!("{table}-data-{index}{suffix}"), file);
        }
    }
    if delete {
        session.execute(format!(
            "DELETE FROM {CATALOG}.{NAMESPACE}.{table} WHERE id = 2"
        ))?;
        let path = one_new_manifest(session, table, &mut known)?;
        objects.insert(format!("{table}-delete-manifest"), path);
    }
    Ok(objects)
}

fn one_new_manifest(
    session: &mut SqlSession,
    table: &str,
    known: &mut BTreeSet<String>,
) -> Result<String> {
    let mut added = added_paths(session, table, "manifests", "path", known)?;
    ensure!(
        added.len() == 1,
        "expected one new manifest for {table}, got {added:?}"
    );
    Ok(added.remove(0))
}

fn added_paths(
    session: &mut SqlSession,
    table: &str,
    relation: &str,
    column: &str,
    known: &mut BTreeSet<String>,
) -> Result<Vec<String>> {
    let rows = session
        .execute(format!(
            "SELECT {column} FROM {CATALOG}.{NAMESPACE}.\"{table}${relation}\""
        ))?
        .rows;
    let mut added = Vec::new();
    for row in rows {
        let [TrinoValue::Text(path)] = row.as_slice() else {
            anyhow::bail!("expected one path in {table}${relation}, got {row:?}");
        };
        if known.insert(path.clone()) {
            added.push(path.clone());
        }
    }
    added.sort();
    Ok(added)
}

fn object_path(location: &str) -> Result<String> {
    let path = location
        .strip_prefix("s3://")
        .context("expected an S3 location")?;
    Ok(format!("/{path}"))
}

fn snapshots(session: &mut SqlSession, table: &str) -> Result<Vec<i64>> {
    crate::actors::sql::integer_column(&session.execute(format!(
        "SELECT snapshot_id FROM {CATALOG}.{NAMESPACE}.\"{table}$snapshots\" ORDER BY 1"
    ))?)
}

struct Run<'a> {
    case: &'a Case,
    root: &'a Path,
    fixture: &'a Fixture,
    proxy: &'a DelayedS3Proxy,
    objects: &'a BTreeMap<String, String>,
}

impl Run<'_> {
    fn execute(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
        statement: SelectedStatement,
    ) -> Result<()> {
        let committed = match self.case.check {
            Check::LateFailure { committed } => Some((committed, snapshots(session, committed)?)),
            _ => None,
        };
        let trigger = self.root.join(SPLIT_OPEN_TRIGGER);
        let token = statement.token.clone();
        fs::write(&trigger, format!("token={token}\n"))?;
        self.proxy.take_event_log()?;
        let dynamic_filter = !matches!(self.case.check, Check::DynamicFilter { enabled: false });
        let actor = ScanActor::start_with_setup(
            context,
            self.case.sql.into(),
            Some(statement),
            move |session| {
                session.execute(format!(
                    "SET SESSION enable_dynamic_filtering = {dynamic_filter}"
                ))?;
                session.execute("SET SESSION novarocks_enable_scan_datacache = false")?;
                Ok(())
            },
            Ok,
        );
        let actor = match actor {
            Ok(actor) => actor,
            Err(error) => {
                return with_cleanup(Err(error), fs::remove_file(&trigger).map_err(Into::into));
            }
        };
        let outcome = (|| {
            let marker = await_split_open(context, &actor, &token, self.case.name)?;
            fs::write(self.root.join("phase.txt"), marker)?;
            self.observe(context, &actor, &trigger)
        })();
        let events = self.proxy.take_event_log().and_then(|events| {
            Ok(fs::write(
                self.root.join("objects-read.json"),
                serde_json::to_vec_pretty(&event_rows(&events))?,
            )?)
        });
        let barrier = match fs::remove_file(&trigger) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        };
        actor.settle(
            context,
            with_cleanup(with_cleanup(outcome, events), barrier),
        )?;
        if let Some((table, before)) = committed {
            let after = snapshots(session, table)?;
            ensure!(
                after == before,
                "the failed statement published a snapshot of {table}: {before:?} became {after:?}"
            );
        }
        Ok(())
    }

    fn observe(
        &self,
        context: &mut ScenarioContext,
        actor: &ScanActor<StatementResult>,
        trigger: &Path,
    ) -> Result<()> {
        let (held, read) = match self.case.check {
            Check::DynamicFilter { enabled } => {
                return self.observe_filter(context, actor, trigger, enabled);
            }
            Check::Progress { held, read } => (held.to_owned(), read.to_owned()),
            Check::LateFailure { .. } | Check::Cancel => (
                format!("{}-manifest-1", self.case.table),
                format!("{}-data-0", self.case.table),
            ),
        };
        let hold = self.proxy.hold_next_read_matching(
            DelayedS3ReadMatch {
                method: Method::GET,
                object_path: object_path(&self.objects[&held])?,
                object_id: held.clone(),
                range: None,
            },
            DelayedS3HoldMode::BeforeForward,
        )?;
        let planned = self.proxy.event_log().len();
        fs::remove_file(trigger)?;
        let outcome = (|| {
            hold.wait_until_entered(bounded(context, "hold the manifest read")?)?;
            self.await_read(context, actor, &read)?;
            // Exclude any manifest reads made during planning.
            ensure!(
                !self.proxy.event_log()[planned..].iter().any(|event| {
                    event.object_id.as_deref() == Some(held.as_str())
                        && event.method == Method::GET
                        && event.kind == DelayedS3EventKind::UpstreamStarted
                }),
                "{held} reached the store before its release"
            );
            self.end_held(context, actor, &hold, &held)
        })();
        // Nothing may keep waiting for the store when this case has failed.
        hold.release();
        outcome
    }

    /// Finish a statement whose manifest is still held.
    fn end_held(
        &self,
        context: &mut ScenarioContext,
        actor: &ScanActor<StatementResult>,
        hold: &DelayedS3ReadHold,
        held: &str,
    ) -> Result<()> {
        match self.case.check {
            Check::Cancel => {
                actor.cancel()?;
                // The statement ends although the store has not answered.
                let terminal = receive(context, actor)?;
                ensure!(
                    matches!(&terminal, Err(StatementFailure::Trino(error))
                        if error.error_name == "USER_CANCELED"),
                    "cancelled statement returned {terminal:?}"
                );
                hold.release();
                hold.wait_until_cancelled_read_exited(bounded(
                    context,
                    "end the cancelled manifest read",
                )?)?;
                Ok(())
            }
            Check::LateFailure { .. } => {
                self.fixture
                    .rest
                    .mv_object_store()
                    .delete(&self.objects[held])?;
                hold.release();
                let terminal = receive(context, actor)?;
                fs::write(self.root.join("terminal.txt"), format!("{terminal:?}"))?;
                ensure!(
                    matches!(&terminal, Err(StatementFailure::Trino(error))
                        if error.message.contains("[query.execution.dependency]")),
                    "a lost manifest returned {terminal:?}"
                );
                // The client sees no object names. The coordinator logs them.
                let lost = object_path(&self.objects[held])?;
                let name = lost.rsplit('/').next().unwrap_or(&lost);
                ensure!(
                    context.handle().fe_log_contents()?.lines().any(|line| line
                        .contains("The connector could not enumerate splits")
                        && line.contains(name)),
                    "the coordinator log does not name the lost manifest {name}"
                );
                Ok(())
            }
            _ => {
                hold.release();
                self.verify_rows(receive(context, actor)??)
            }
        }
    }

    fn observe_filter(
        &self,
        context: &mut ScenarioContext,
        actor: &ScanActor<StatementResult>,
        trigger: &Path,
        enabled: bool,
    ) -> Result<()> {
        // The first batch of `facts` waits up to a second for the filter that
        // the two rows of `choices` produce.
        let planned = self.proxy.event_log().len();
        fs::remove_file(trigger)?;
        self.verify_rows(receive(context, actor)??)?;
        let events = self.proxy.event_log().split_off(planned);
        for (label, wanted) in [("facts-manifest-0", true), ("facts-manifest-1", !enabled)] {
            let read = events.iter().any(|event| {
                event.object_id.as_deref() == Some(label)
                    && event.method == Method::GET
                    && event.kind == DelayedS3EventKind::Arrived
            });
            ensure!(read == wanted, "{label}: read={read}, expected {wanted}");
        }
        Ok(())
    }

    fn await_read(
        &self,
        context: &mut ScenarioContext,
        actor: &ScanActor<StatementResult>,
        label: &str,
    ) -> Result<()> {
        let limit = Instant::now() + bounded(context, "read a data file")?;
        while !was_read(&self.proxy.event_log(), label) {
            ensure!(
                !actor.is_finished(),
                "the statement ended before a worker read {label}"
            );
            ensure!(Instant::now() < limit, "no worker read {label}");
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    fn verify_rows(&self, result: StatementResult) -> Result<()> {
        let mut rows = crate::actors::sql::integer_column(&result)?;
        rows.sort_unstable();
        fs::write(
            self.root.join("rows.json"),
            serde_json::to_vec_pretty(&json!({"sql": self.case.sql, "rows": rows}))?,
        )?;
        ensure!(
            rows == self.case.rows,
            "expected {:?}, got {rows:?}",
            self.case.rows
        );
        Ok(())
    }
}

/// A hang must not use up the time left for the exit of the cluster.
fn bounded(context: &ScenarioContext, operation: &str) -> Result<Duration> {
    Ok(context.remaining(operation)?.min(Duration::from_secs(30)))
}

fn receive(
    context: &ScenarioContext,
    actor: &ScanActor<StatementResult>,
) -> Result<std::result::Result<StatementResult, StatementFailure>> {
    actor
        .done
        .recv_timeout(bounded(context, "await the statement")?)
        .context("the statement did not end")
}

fn was_read(events: &[DelayedS3Event], label: &str) -> bool {
    events.iter().any(|event| {
        event.object_id.as_deref() == Some(label)
            && event.method == Method::GET
            && event.kind == DelayedS3EventKind::BodyComplete
            && event.bytes > 0
    })
}
