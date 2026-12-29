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

//! The ordinary runner owns the original roles. Additional policy modes get
//! fresh roles against the same private lake, within the same scenario clock.
use super::{
    declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    mv_recovery::control_plan::{self, FeLaunchIntent},
    mv_uea7::{ManagedMvRestFixture, install_role_local_catalogs, role_local_rest_catalog},
    trino_protocol::query_observation,
};
use crate::{
    actors::{
        sql::{SqlSession, StatementFailure},
        trino_protocol::TrinoClient,
    },
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, CrossProcessClusterOptions, PrimaryFixture, RoleFile, RoleTarget,
    RpcTrustFixture, TestClusterOwner,
    reference_inputs::ReferenceInput,
    resource_registration::{Registration, register},
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::MV_RECOVERY_PHASE;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker, capture_command_until};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tempfile::TempDir;

const SRC: &str = "tests/system-test-runner/src/scenarios";
const CASES: [(&str, &str, &[&str]); 26] = [
    (
        "auth-g2/rule-lifecycle",
        "role.configuration",
        &["read-only", "sources", "local"],
    ),
    ("auth-g2/actions", "iceberg.dml", &["actions", "connector"]),
    (
        "auth-g2/metadata",
        "catalog.listing",
        &["seed", "metadata", "system-only", "catalog-only"],
    ),
    (
        "auth-g2/query-visibility",
        "query.cancel",
        &["default", "queries"],
    ),
    ("auth-g2/change-window", "table-function", &["changes"]),
    (
        "auth-g2/mv-transition",
        "mv.admission",
        &["mv-seed", "other-file", "other-read-only", "mv-system"],
    ),
    (
        "auth-g3/view-access",
        "catalog.view",
        &["view-system", "view-catalog"],
    ),
    (
        "auth-g3/view-functions",
        "table-function",
        &["view-changes"],
    ),
    (
        "auth-g3/view-commands",
        "catalog.view",
        &["view-ddl", "view-restart"],
    ),
    (
        "auth-g3/mv-refresh",
        "mv.refresh",
        &["view-mv-holds", "view-mv-refresh"],
    ),
    (
        "auth-g3/mv-read",
        "mv.storage",
        &["view-mv-read", "view-mv-catalog"],
    ),
    (
        "auth-g3/mv-ownership",
        "mv.lifecycle",
        &["view-mv-ownership"],
    ),
    (
        "auth-g3/mv-maintenance",
        "mv.admission",
        &[
            "view-mv-maintenance",
            "view-mv-maintenance-limited",
            "view-mv-maintenance-read-only",
        ],
    ),
    ("auth-g4/policy-read", "filter", &["g4-read"]),
    ("auth-g4/policy-context", "catalog.view", &["g4-context"]),
    (
        "auth-g4/policy-errors",
        "role.configuration",
        &["g4-errors"],
    ),
    ("auth-g4/policy-insert", "iceberg.dml", &["g4-insert"]),
    (
        "auth-g4/policy-mutations",
        "iceberg.delete",
        &["g4-mutations", "g4-branch"],
    ),
    (
        "auth-g4/policy-metadata",
        "iceberg.metadata",
        &["g4-metadata"],
    ),
    ("auth-g4/policy-events", "table-function", &["g4-events"]),
    ("auth-g4/policy-refresh", "mv.refresh", &["g4-refresh"]),
    ("auth-g4/policy-append", "mv.storage", &["g4-append"]),
    (
        "auth-g4/policy-sources",
        "mv.refresh",
        &["g4-sources", "g4-resume-sources"],
    ),
    ("auth-g4/policy-rewrite", "mv.rewrite", &["g4-rewrite"]),
    ("auth-g4/policy-state", "mv.recovery", &["g4-state"]),
    ("auth-g4/policy-nested", "mv.admission", &["g4-nested"]),
];

/// A refresh paused after its computation, and the statement another session
/// completes before the refresh may publish. `mv_refresh.py` prepares the views
/// and rules, and checks the lake afterwards.
struct HeldRefresh {
    view: &'static str,
    phase: &'static str,
    user: &'static str,
    interruption: &'static str,
    must_succeed: bool,
}

const HELD_REFRESHES: [HeldRefresh; 3] = [
    HeldRefresh {
        view: "held_rows",
        phase: "data-prepared",
        user: "etl",
        interruption: "ALTER MATERIALIZED VIEW lake.g3_held.held_rows SET AUTHORIZATION dana",
        must_succeed: true,
    },
    HeldRefresh {
        view: "held_totals",
        phase: "aggregate-state-committed",
        user: "etl",
        interruption: "ALTER MATERIALIZED VIEW lake.g3_held.held_totals SET AUTHORIZATION dana",
        must_succeed: true,
    },
    // The replaced definition may win or lose against the old refresh.
    HeldRefresh {
        view: "held_swap",
        phase: "data-prepared",
        user: "carol",
        interruption: "CREATE OR REPLACE MATERIALIZED VIEW lake.g3_held.held_swap \
             GRACE PERIOD INTERVAL '0' SECOND AS \
             SELECT id, region, amount * 10 AS amount FROM lake.g3_held.held_orders",
        must_succeed: false,
    },
];

impl HeldRefresh {
    fn directory(&self, scenario_root: &Path) -> PathBuf {
        scenario_root.join(format!("hold-{}", self.view))
    }

    /// The view name also serves as the token of its single grant.
    fn run(&self, cx: &mut ScenarioContext) -> Result<serde_json::Value> {
        let (port, deadline) = (cx.trino_port(), cx.deadline());
        let mut scheduler = SqlSession::new("scheduler", port, deadline)?;
        let mut other = SqlSession::new(self.user, port, deadline)?;
        let directory = self.directory(cx.scenario_root());
        let trigger = directory.join(format!("mv-refresh-at-{}.trigger", self.phase));
        fs::create_dir(&directory)?;
        fs::write(&trigger, format!("token={}\n", self.view))?;
        let sql = format!("REFRESH MATERIALIZED VIEW lake.g3_held.{}", self.view);
        let refresh = thread::spawn(move || scheduler.execute(sql).map(drop));
        let interrupted = self
            .wait_until_held(cx, &refresh)
            .and_then(|()| other.execute("USE lake.g3_held").map_err(Into::into))
            .and_then(|_| other.execute(self.interruption).map_err(Into::into))
            .and_then(|_| {
                ensure!(
                    !refresh.is_finished(),
                    "the refresh of {} did not wait for its interruption",
                    self.view
                );
                Ok(())
            });
        // Always release and join. The statement deadline bounds the join.
        let released = fs::remove_file(&trigger);
        let outcome = refresh.join();
        interrupted.with_context(|| format!("interrupt the held refresh of {}", self.view))?;
        released.with_context(|| format!("release the held refresh of {}", self.view))?;
        let error = match outcome {
            Ok(Ok(())) => None,
            Ok(Err(StatementFailure::Trino(error))) if !self.must_succeed => Some(error),
            Ok(Err(error)) => {
                return Err(error).with_context(|| format!("held refresh of {}", self.view));
            }
            Err(_) => anyhow::bail!("the refresh thread of {} panicked", self.view),
        };
        Ok(json!({
            "view":self.view,"phase":self.phase,"refresh":error.as_ref().map(|error| &error.error_name),
            "message":error.as_ref().map(|error| &error.message),
            "trigger_removed":!trigger.exists(),"refresh_joined":true,
        }))
    }

    fn wait_until_held<T>(&self, cx: &mut ScenarioContext, refresh: &JoinHandle<T>) -> Result<()> {
        let marker = format!(
            "{MV_RECOVERY_PHASE} phase={} token={}",
            self.phase, self.view
        );
        while !cx.handle().fe_log_contents()?.contains(&marker) {
            ensure!(!refresh.is_finished(), "the refresh ended before its hold");
            cx.remaining("wait for a held refresh")?;
            thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    }
}

const STATE_PHASE: &str = "aggregate-state-committed";
const STATE_HOLDS: [(&str, &str); 5] = [
    ("east_to_all", "alice"),
    ("all_to_east", "admin"),
    ("east_to_west", "alice"),
    ("clean_same", "admin"),
    ("clean_append", "admin"),
];

/// The original statement must fail with its FE still held. A second FE
/// observes both private heads before it attempts to refresh the public view.
fn interrupt_after_state(cx: &mut ScenarioContext, view: &str, user: &str) -> Result<()> {
    let directory = cx.scenario_root().join(view);
    fs::create_dir(&directory)?;
    let trigger = directory.join(format!("mv-refresh-at-{STATE_PHASE}.trigger"));
    fs::write(&trigger, format!("token={view}\n"))?;
    let deadline = cx.deadline();
    let mut session = SqlSession::new(user, cx.trino_port(), deadline)?;
    let sql = format!("REFRESH MATERIALIZED VIEW lake.g4_state.{view}");
    let refresh = thread::spawn(move || session.execute(sql).map(drop));
    let marker = format!("{MV_RECOVERY_PHASE} phase={STATE_PHASE} token={view}");
    let original = (|| -> Result<()> {
        while !cx.handle().fe_log_contents()?.contains(&marker) {
            ensure!(!refresh.is_finished(), "refresh ended before {marker}");
            cx.remaining("wait for committed aggregate state")?;
            thread::sleep(Duration::from_millis(50));
        }
        ensure!(!refresh.is_finished(), "refresh left its original hold");
        cx.handle().kill_fe()?;
        Ok(())
    })();
    let release = fs::remove_file(trigger);
    let outcome = refresh.join();
    original?;
    release?;
    ensure!(
        matches!(outcome, Ok(Err(_))),
        "held refresh must fail after coordinator exit"
    );
    cx.action(format!(
        "Interrupted {view} after T committed and joined the original client"
    ));
    cx.handle().restart_fe_until(deadline)?;
    Ok(())
}

struct AuthorizationScenario {
    name: &'static str,
    feature: &'static str,
    stages: &'static [&'static str],
    fixture: Mutex<Option<Fixture>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    CASES
        .into_iter()
        .map(|(name, feature, stages)| {
            Box::new(AuthorizationScenario {
                name,
                feature,
                stages,
                fixture: Mutex::default(),
            }) as Box<dyn Scenario>
        })
        .collect()
}

struct Fixture {
    root: PathBuf,
    registration: Registration,
    files: Option<TempDir>,
    rest: Option<ManagedMvRestFixture>,
    server: Option<ManagedProcess>,
}

impl AuthorizationScenario {
    fn case(&self) -> &str {
        self.name.split_once('/').unwrap().1
    }

    fn needs_spark(&self) -> bool {
        matches!(
            self.case(),
            "actions" | "metadata" | "change-window" | "view-functions"
        )
    }
}

impl Scenario for AuthorizationScenario {
    fn name(&self) -> &'static str {
        self.name
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: self.feature,
            secondary: match self.case() {
                "rule-lifecycle" => &["role.health", "sql.prepared", "catalog.placement"],
                "actions" => &[
                    "sql.session",
                    "iceberg.ddl",
                    "iceberg.refs",
                    "table-maintenance",
                    "statistics",
                ],
                "metadata" => &["catalog.view", "iceberg.read", "iceberg.metadata"],
                "query-visibility" => &["query.admission", "trino.client", "trino.protocol"],
                "change-window" => &["iceberg.read", "trino.interop"],
                "mv-transition" => &["mv.rewrite", "mv.refresh"],
                "view-access" => &["trino.interop", "iceberg.dml", "catalog.listing"],
                "view-functions" => &["catalog.view", "trino.interop"],
                "view-commands" => &["iceberg.rest", "sql.syntax"],
                "mv-refresh" => &["mv.aggregate", "mv.publication"],
                "mv-read" => &[
                    "mv.rewrite",
                    "catalog.view",
                    "sql.prepared",
                    "trino.interop",
                ],
                "mv-ownership" => &["iceberg.rest", "sql.syntax", "trino.interop"],
                "mv-maintenance" => &[
                    "mv.storage",
                    "table-maintenance",
                    "sql.session",
                    "trino.interop",
                    "trino.protocol",
                ],
                "policy-read" => &["projection", "iceberg.ddl", "trino.interop"],
                "policy-context" => &["sql.prepared", "subquery"],
                "policy-errors" => &["projection", "filter"],
                "policy-insert" => &["iceberg.defaults", "subquery", "trino.protocol"],
                "policy-mutations" => &["iceberg.refs", "table-maintenance", "iceberg.dml"],
                "policy-metadata" => &["statistics", "catalog.listing"],
                "policy-events" => &["trino.interop", "iceberg.read"],
                "policy-refresh" => &["mv.aggregate", "mv.publication"],
                "policy-append" => &["mv.refresh", "mv.publication"],
                "policy-sources" => &["subquery", "mv.publication"],
                "policy-rewrite" => &["filter", "mv.publication"],
                "policy-state" => &["mv.aggregate", "mv.publication"],
                "policy-nested" => &["mv.storage", "mv.rewrite"],
                _ => unreachable!("unknown authorization scenario"),
            },
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_fixture(if self.needs_spark() {
                ScenarioFixture::PrivateRestWithSpark
            } else {
                ScenarioFixture::PrivateRest
            });
        // Every mv-transition phase uses only the candidate deployment.
        if !matches!(
            self.case(),
            "mv-transition" | "policy-state" | "policy-rewrite" | "policy-nested"
        ) {
            d = d.with_references(&[ReferenceInput::TrinoImage]);
        }
        let shared = |file: &str| OwnedInput {
            path: format!("{SRC}/{file}"),
            kind: InputKind::Container,
        };
        d.owned_inputs.extend(
            [
                "auth_g2/probe.py",
                "auth_g2/stock.py",
                "auth_g2/client.py",
                "auth_g1/clients.py",
                "mv_uea7.rs",
            ]
            .map(shared),
        );
        d.owned_inputs.push(OwnedInput {
            path: format!(
                "{SRC}/auth_g2/{}.py",
                self.case().replace("policy-", "g4_").replace('-', "_")
            ),
            kind: InputKind::Member,
        });
        if self.name.starts_with("auth-g4/") {
            d.owned_inputs.push(shared("auth_g2/g4_common.py"));
        }
        if self.name.starts_with("auth-g3/mv-") || self.name.starts_with("auth-g4/") {
            d.owned_inputs.push(shared("auth_g2/mvs.py"));
        }
        if matches!(self.case(), "mv-refresh" | "policy-state") {
            d.owned_inputs.push(shared("mv_control_plan.rs"));
        }
        if self.case() == "query-visibility" {
            d = d
                .with_programs(&["java"])
                .with_references(&[ReferenceInput::TrinoJdbcDriver]);
            d.owned_inputs.extend(
                [
                    "auth_g1/IdentityProbe.java",
                    "auth_g2/query_controls.py",
                    "trino_protocol/query_observation.rs",
                ]
                .map(shared),
            );
        }
        if matches!(self.case(), "change-window" | "view-functions") {
            for path in [
                "iceberg-table-changes/prepare.sh",
                "iceberg-table-changes/generate.scala",
                "iru5-commit-interop/SparkCommitInterop.scala",
            ] {
                d.owned_inputs.push(OwnedInput {
                    path: format!("tests/sql/fixtures/{path}"),
                    kind: InputKind::Container,
                });
            }
        }
        d
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut lock = self.fixture.lock().unwrap();
        ensure!(lock.is_none(), "duplicate authorization fixture");
        let fixture = lock.insert(Fixture {
            root: root.canonicalize()?,
            registration: register(
                root,
                self.name.split_once('/').unwrap().0,
                self.case(),
                "Private rule sources, role inputs, JDBC, stock containers and lake objects",
            )?,
            files: None,
            rest: None,
            server: None,
        });
        fixture.files = Some(tempfile::tempdir()?);
        fixture.rest = Some(if self.needs_spark() {
            ManagedMvRestFixture::start_with_spark_unbound(root, deadline)?
        } else {
            ManagedMvRestFixture::start_unbound(root, deadline)?
        });
        let rest = fixture.rest.as_ref().unwrap();
        let private = fixture.files.as_ref().unwrap().path().canonicalize()?;
        let lake = rest.rest_fixture()?;
        let endpoints = lake.endpoints();
        let identity = lake.static_s3_identity();
        let spark = self
            .needs_spark()
            .then(|| lake.runtime_env_file())
            .transpose()?;
        fs::write(
            private.join("fixture.json"),
            serde_json::to_vec(&json!({
                "network":format!("{}_iceberg_net",endpoints.compose_project),
                "warehouse":endpoints.rest_mv_warehouse,"rest":rest.rest_uri(),
                "s3":rest.object_store_endpoint()?,"access":identity.access_key_id,
                "secret":identity.secret_access_key,"spark":spark,
                "case":self.case(),
            }))?,
        )?;
        fs::write(
            root.join("lake.json"),
            serde_json::to_vec_pretty(&lake.runtime_identity()?)?,
        )?;
        fixture.invoke("prepare", deadline)?;
        if self.case() == "rule-lifecycle" {
            fixture.server = Some(ManagedProcess::spawn(
                "authorization rule services".into(),
                fixture.command("serve")?,
                ReadyMarker::FileContains {
                    path: private.join("servers.json"),
                    needle: "https".into(),
                },
                deadline.saturating_duration_since(Instant::now()),
                root.join("rules.log"),
            )?);
        }
        fixture.launch(self.stages[0])
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        // Only the roles launched by the runner can carry these grants.
        if self.case() == "policy-state" {
            let mut launches = Vec::new();
            for (view, _) in STATE_HOLDS {
                launches.push(FeLaunchIntent::MvActions(vec![control_plan::recovery(
                    view,
                    "lake",
                    "g4_state",
                    view,
                    STATE_PHASE,
                    view,
                    &scenario_root.join(view),
                )?]));
            }
            launches.push(FeLaunchIntent::Ordinary);
            return control_plan::plan(cluster_size, deadline, launches).map(Some);
        }
        if self.case() != "mv-refresh" {
            return Ok(None);
        }
        let grants = HELD_REFRESHES
            .iter()
            .map(|held| {
                control_plan::recovery(
                    held.view,
                    "lake",
                    "g3_held",
                    held.view,
                    held.phase,
                    held.view,
                    &held.directory(scenario_root),
                )
            })
            .collect::<Result<_>>()?;
        let launches = vec![FeLaunchIntent::MvActions(grants)];
        control_plan::plan(cluster_size, deadline, launches).map(Some)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let mut lock = self.fixture.lock().unwrap();
        let fixture = lock.as_mut().context("missing authorization fixture")?;
        let image = cx
            .reference()
            .trino_image
            .as_ref()
            .map(|image| {
                ensure!(image.version == "484");
                image.bound_id()
            })
            .transpose()?;
        let dir = fixture.dir()?;
        fs::write(
            dir.join("reference.json"),
            serde_json::to_vec(&json!({
                "image":image,
                "driver":cx.reference().trino_jdbc_driver.as_ref().map(|jar|&jar.path),
                "binary":cx.primary_binary()
            }))?,
        )?;
        let deadline = cx.deadline();
        if self.case() == "query-visibility" {
            let actor = TrinoClient::new(cx.trino_port(), "alice", deadline, cx.scenario_root())?;
            let reader = TrinoClient::new(cx.trino_port(), "bob", deadline, cx.scenario_root())?;
            query_observation::with_original_query(&actor, "SELECT 1", |original| {
                ensure!(reader.get(original.details.uri())?.status == 200);
                original.heartbeat(&actor)?;
                while original.open {
                    original.get(&actor)?.assert_success()?;
                }
                ensure!(query_observation::observe(&reader, &original.id)?.is_some());
                Ok(())
            })?;
        }
        fixture.run(self.stages[0], cx.handle(), deadline)?;
        cx.action(format!("Verified {} on original roles", self.stages[0]));
        if self.case() == "mv-refresh" {
            let mut receipts = Vec::new();
            for held in &HELD_REFRESHES {
                receipts.push(held.run(cx)?);
                cx.action(format!("Interrupted and released {}", held.view));
                fs::write(
                    cx.scenario_root().join("mv-refresh-holds.json"),
                    serde_json::to_vec_pretty(&receipts)?,
                )?;
            }
            fixture.run("view-mv-held", cx.handle(), deadline)?;
            cx.action("Verified held refreshes on original roles");
        }
        if self.case() == "policy-state" {
            for (view, user) in STATE_HOLDS {
                interrupt_after_state(cx, view, user)?;
                fixture.run(&format!("g4-resume-{view}"), cx.handle(), deadline)?;
            }
        }
        for &stage in &self.stages[1..] {
            let config = fixture.launch(stage)?;
            let runtime_root = cx.scenario_root().join(stage);
            fs::create_dir(&runtime_root)?;
            let options = CrossProcessClusterOptions {
                binary: cx.primary_binary().to_owned(),
                role_template_dir: cx.role_template_dir().to_owned(),
                runtime_root,
                cluster_size: 3,
                launch_profile: cx.launch_profile(),
                startup_timeout: cx.remaining("start policy variant")?,
                child_environment: config.child_environment,
                config_overlay: config.config_overlay,
                rpc_trust_fixture: config.rpc_trust_fixture,
            };
            let mut cluster = CrossProcessCluster::launch_with_scenario_deadline(
                options,
                None,
                Default::default(),
                None,
                None,
                None,
                deadline,
            )?;
            let result = fixture.run(stage, &mut cluster, deadline);
            let shutdown = cluster.shutdown();
            fs::write(
                cx.scenario_root().join(format!("{stage}-exit.json")),
                serde_json::to_vec(&json!({"phase":result.is_ok(),"shutdown":shutdown.is_ok()}))?,
            )?;
            shutdown.with_context(|| format!("shut down {stage}"))?;
            result?;
            cx.action(format!("Verified {stage} and closed all roles"));
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let Some(mut f) = self.fixture.lock().unwrap().take() else {
            return Ok(());
        };
        let mut failures = Vec::new();
        if let Some(mut server) = f.server.take()
            && let Err(e) = server
                .interrupt_and_wait(Duration::from_secs(10))
                .and_then(|_| server.release_diagnostics())
        {
            failures.push(e.to_string());
        }
        if f.files.is_some()
            && let Err(e) = f.invoke("cleanup", Instant::now() + Duration::from_secs(60))
        {
            failures.push(e.to_string());
        }
        if let Some(mut rest) = f.rest.take()
            && let Err(e) = rest.shutdown()
        {
            failures.push(e.to_string());
        }
        if let Some(files) = f.files.take()
            && let Err(e) = files.close()
        {
            failures.push(e.to_string());
        }
        let result = if failures.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("{}", failures.join(", ")))
        };
        f.registration.settle(&result)?;
        result
    }
}

impl Fixture {
    fn dir(&self) -> Result<PathBuf> {
        Ok(self
            .files
            .as_ref()
            .context("missing private directory")?
            .path()
            .canonicalize()?)
    }
    fn command(&self, action: &str) -> Result<ManagedCommand> {
        let mut command = ManagedCommand::new("python3");
        command
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/auth_g2/probe.py"))
            .arg(action)
            .arg(self.dir()?)
            .arg(&self.root);
        Ok(command)
    }
    fn invoke(&self, action: &str, deadline: Instant) -> Result<()> {
        let mut command = self.command(action)?;
        command.observe_group_exit_until(deadline);
        let run = capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        ensure!(
            run.group_exit_observed()
                && run.failures.is_empty()
                && !run.timed_out
                && run.output.status.success(),
            "authorization phase {action} failed, see {action}.json"
        );
        run.release_diagnostics()?;
        Ok(())
    }
    fn run(&self, stage: &str, cluster: &mut CrossProcessCluster, deadline: Instant) -> Result<()> {
        let roles = cluster.recheck_live_process_launch_identities()?;
        ensure!(roles.len() == 4);
        fs::write(
            self.root.join(format!("{stage}-roles.json")),
            serde_json::to_vec_pretty(&roles)?,
        )?;
        fs::write(
            self.root.join(format!("{stage}-config.json")),
            cluster.effective_launch_config_evidence().artifact_bytes(),
        )?;
        // The two later policies reuse the exact files published by the first
        // deployment. A REST head alone cannot show a deletion without a commit.
        if matches!(
            stage,
            "view-mv-maintenance-limited" | "view-mv-maintenance-read-only"
        ) {
            let rest = self
                .rest
                .as_ref()
                .context("missing private lake")?
                .rest_fixture()?;
            let paths: Vec<String> =
                serde_json::from_slice(&fs::read(self.root.join("maintenance-files.json"))?)?;
            ensure!(!paths.is_empty(), "missing MV maintenance inventory");
            let observe = |phase: &str| -> Result<_> {
                let mut observed = BTreeMap::new();
                for path in &paths {
                    observed.insert(path, rest.read_object_digest(path)?);
                }
                fs::write(
                    self.root.join(format!("{stage}-{phase}.json")),
                    serde_json::to_vec_pretty(&observed)?,
                )?;
                ensure!(
                    observed.values().all(Option::is_some),
                    "missing MV storage file during {stage}"
                );
                Ok(observed)
            };
            let before = observe("before")?;
            let invoked = self.invoke(stage, deadline);
            let after = observe("after")?;
            ensure!(
                before == after,
                "MV maintenance changed a retained file in {stage}"
            );
            invoked?;
        } else {
            self.invoke(stage, deadline)?;
        }
        ensure!(cluster.recheck_live_process_launch_identities()? == roles);
        Ok(())
    }
    fn launch(&self, stage: &str) -> Result<ScenarioLaunchConfig> {
        let rest = self.rest.as_ref().context("missing private lake")?;
        let dir = self.dir()?;
        let root = dir.join(stage);
        fs::create_dir(&root)?;
        let mut cfg = ScenarioLaunchConfig::default();
        let identity = rest.rest_fixture()?.static_s3_identity();
        let credentials = ("AUTH_S3_KEY", "AUTH_S3_SECRET");
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            env.insert(credentials.0.into(), identity.access_key_id.clone());
            env.insert(credentials.1.into(), identity.secret_access_key.clone());
        }
        let mut catalogs = vec![];
        for name in ["lake", "other"] {
            let mut props = BTreeMap::new();
            let file = if name == "other" {
                stage == "other-file"
            } else {
                matches!(
                    stage,
                    "sources"
                        | "local"
                        | "connector"
                        | "actions"
                        | "metadata"
                        | "catalog-only"
                        | "changes"
                        | "view-catalog"
                        | "view-changes"
                        | "view-mv-catalog"
                        | "g4-read"
                        | "g4-errors"
                        | "g4-branch"
                )
            };
            if file {
                props.insert("iceberg.security".into(), "FILE".into());
                let source = if stage == "sources" {
                    let ports: BTreeMap<String, u16> =
                        serde_json::from_slice(&fs::read(dir.join("servers.json"))?)?;
                    format!("https://127.0.0.1:{}/catalog", ports["https"])
                } else {
                    dir.join("catalog.json").display().to_string()
                };
                props.insert("security.config-file".into(), source);
                props.insert("security.json-pointer".into(), "/rules".into());
                props.insert("security.refresh-period".into(), "100ms".into());
            } else if name == "other" && stage == "other-read-only" {
                props.insert("iceberg.security".into(), "READ_ONLY".into());
            }
            if matches!(stage, "actions" | "connector") && name == "lake" {
                props.insert("iceberg.add-files-procedure.enabled".into(), "true".into());
            }
            let mut catalog = role_local_rest_catalog(
                name,
                rest.rest_uri(),
                &rest.rest_fixture()?.endpoints().rest_mv_warehouse,
                rest.object_store_endpoint()?,
                credentials,
                props,
            );
            catalog.extension = Some(BTreeMap::from([(
                "iceberg.rest.view-storage-table.enabled".into(),
                "true".into(),
            )]));
            catalogs.push(catalog);
        }
        install_role_local_catalogs(&root, &mut cfg, &catalogs)?;
        let overlay = &mut cfg.config_overlay;
        if matches!(stage, "read-only" | "view-mv-maintenance-read-only") {
            overlay.read_only_topology = Some(crate::runner::read_only_topology);
        }
        let auth = matches!(stage, "queries" | "default" | "actions" | "connector");
        if auth {
            cfg.rpc_trust_fixture =
                RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::Dual);
        }
        for target in [RoleTarget::Fe, RoleTarget::AllBe] {
            let path = |file: &str| dir.join(file).display().to_string();
            overlay.set(
                target,
                RoleFile::GroupProvider,
                "group-provider.name",
                "file",
            );
            overlay.set(
                target,
                RoleFile::GroupProvider,
                "file.group-file",
                path("groups"),
            );
            if stage.starts_with("view-") || stage.starts_with("g4-") {
                overlay.set(
                    target,
                    RoleFile::GroupProvider,
                    "file.refresh-period",
                    "100ms",
                );
            }
            if auth {
                for (key, value) in [
                    ("http-server.authentication.type", "PASSWORD,JWT".to_owned()),
                    ("http-server.authentication.jwt.key-file", path("jwt.key")),
                    (
                        "http-server.authentication.allow-insecure-over-http",
                        "true".into(),
                    ),
                    ("http-server.https.enabled", "true".into()),
                    ("http-server.https.port", "0".into()),
                    ("http-server.https.keystore.path", path("server.pem")),
                ] {
                    overlay.set(target, RoleFile::Config, key, value);
                }
                overlay.set(
                    target,
                    RoleFile::PasswordAuthenticator,
                    "password-authenticator.name",
                    "file",
                );
                overlay.set(
                    target,
                    RoleFile::PasswordAuthenticator,
                    "file.password-file",
                    path("passwords"),
                );
            }
            let source = match stage {
                "read-only" | "view-mv-maintenance-read-only" => Some(path("readonly.properties")),
                "connector" | "catalog-only" | "view-catalog" | "view-mv-catalog" | "default"
                | "seed" | "mv-seed" | "other-file" | "other-read-only" | "g4-branch" => None,
                "sources" => Some(format!(
                    "{},{}",
                    path("http.properties"),
                    path("https.properties")
                )),
                _ => Some(path("system.properties")),
            };
            if let Some(files) = source {
                overlay.set(
                    target,
                    RoleFile::Config,
                    "access-control.config-files",
                    files,
                );
            }
        }
        if stage == "queries" {
            overlay.set(RoleTarget::Fe, RoleFile::Config, "query.max-history", "0");
            overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "query.min-expire-age",
                "15s",
            );
        }
        if stage == "sources" {
            for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
                env.insert(
                    "SSL_CERT_FILE".into(),
                    dir.join("ca.pem").display().to_string(),
                );
            }
        }
        Ok(cfg)
    }
}

#[test]
fn authorization_stages_use_distinct_roles_and_require_all_three_workers() {
    let cases = scenarios();
    assert_eq!(cases.len(), 26);
    let maintenance = cases
        .iter()
        .find(|case| case.name() == "auth-g3/mv-maintenance")
        .unwrap();
    assert!(
        maintenance
            .declaration()
            .owned_inputs
            .iter()
            .any(|input| input.path.ends_with("auth_g2/mv_maintenance.py")
                && matches!(input.kind, InputKind::Member))
    );
    let stages = CASES
        .iter()
        .find(|(id, _, _)| *id == maintenance.name())
        .unwrap()
        .2;
    assert_eq!(
        stages,
        &[
            "view-mv-maintenance",
            "view-mv-maintenance-limited",
            "view-mv-maintenance-read-only"
        ]
    );
    for case in cases {
        let d = case.declaration();
        assert!(d.check_fixed_inputs(1).is_err());
        assert_eq!(d.conditions.workers, Some(3));
        assert!(
            d.owned_inputs
                .iter()
                .any(|i| matches!(i.kind, InputKind::Member))
        );
    }
    let stages = CASES
        .iter()
        .flat_map(|(_, _, stages)| stages.iter())
        .collect::<Vec<_>>();
    assert_eq!(
        stages
            .iter()
            .filter(|stage| ***stage == "read-only")
            .count(),
        1
    );
}

#[test]
fn only_held_refresh_and_cold_policy_recovery_request_finite_holds() {
    let root = tempfile::tempdir().unwrap();
    for case in scenarios() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let plan = case
            .test_session_plan(&ScenarioLaunchConfig::default(), root.path(), 3, deadline)
            .unwrap();
        if case.name() == "auth-g4/policy-state" {
            let launches = plan.unwrap().planned_launch_summaries();
            let fe: Vec<_> = launches
                .as_array()
                .unwrap()
                .iter()
                .filter(|l| l["role"] == "fe")
                .collect();
            // One held FE per interrupted state write, then an ordinary FE.
            assert_eq!(fe.len(), 6);
            for launch in &fe[..5] {
                assert_eq!(launch["grants"].as_array().unwrap().len(), 1);
                assert_eq!(launch["grants"][0]["action"], "recovery-hold");
            }
            assert!(fe[5]["grants"].as_array().unwrap().is_empty());
            continue;
        }
        if case.name() != "auth-g3/mv-refresh" {
            assert!(plan.is_none(), "{} requested a control", case.name());
            continue;
        }
        let launches = plan.unwrap().planned_launch_summaries();
        let grants = |launch: &serde_json::Value| {
            launch["grants"]
                .as_array()
                .unwrap()
                .iter()
                .map(|grant| grant["action"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        for launch in launches.as_array().unwrap() {
            let expected = if launch["role"] == "fe" { 3 } else { 0 };
            assert_eq!(grants(launch), vec!["recovery-hold"; expected]);
        }
    }
}
