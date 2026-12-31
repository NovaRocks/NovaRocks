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

//! Trino protocol correctness with an independent HTTP/JSON oracle.
//!
//! These default System assets protect facts not covered by MySQL actors:
//! page acknowledgement/replay, explicit client session changes, statement
//! cancellation, tombstone lifetime and drain across a real FE/BE boundary.
//! Every case requires a fresh 1FE+3BE harness. Catalog cases use a private REST
//! service with a local warehouse. The Trino
//! entrypoint owner maintains these cases with the default functional suite.
pub(super) mod query_observation;

use super::result_delivery_support::{await_idle, metric};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::scenario::{
    ScenarioDeclaration, ScenarioFeatures, ScenarioFixture, ScenarioObservation,
};
use crate::{
    actors::trino_protocol::{QueryDetails, RawResponse, TrinoClient},
    scenario::{Scenario, ScenarioContext, ScenarioLaunchConfig},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::rpc_fault_proxy::{ProxyDirection, ProxyMode, RpcFaultProxyControl};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_cluster_harness::{
    TestClusterOwner, isolated_iceberg_rest::LocalWarehouseRestFixture,
};
use novarocks_observation_markers::{
    CONNECTOR_READER_CLOSE_HELD, FAILED_TASK_FINAL_COUNTERS_HELD,
    NODE_EXECUTION_TERMINATION_COMPLETED, ObservationAction, TASK_CREATE_APPLIED,
    TASK_FINAL_COUNTERS_OBSERVED, TASK_PREPARED_CLIENT_ROOT,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

const WORKERS: usize = 3;
const PAGING_ROWS: usize = 64;
const PAYLOAD_BYTES: usize = 65_536;
const POLL: Duration = Duration::from_millis(25);
const COUNT_DRAIN: Duration = Duration::from_secs(30);
const ROW_DELETE: &str = "DELETE FROM trc1_catalog.first.row_delete WHERE p = 10 AND v = 100";
const METADATA_DELETE: &str = "DELETE FROM trc1_catalog.first.metadata_delete WHERE p = 10";
const APPEND_HOLD: &str = "connector-write-append-hold";
const READER_CLOSE_SQL: &str = "SELECT id FROM trc1_catalog.first.items ORDER BY id";
const READER_CLOSE_HOLD: &str = "connector-read-reader-close-hold";
const ADMIN_CANCEL_SQL: &str = "SELECT sleep(60) FROM TABLE(sequence(1, 1))";
const EXECUTION_FAILURE_SQL: &str = "SELECT SUM(sequential_number) FROM TABLE(sequence(1, 100))";
const EXECUTION_FAILURE: &str = "task-execution-failure-hold-final-counters";

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Case::Paging,
        Case::Interrupted,
        Case::Session,
        Case::Delete,
        Case::Drain,
        Case::Refusals,
        Case::RowBudget,
        Case::UpdateType,
        Case::Completion,
        Case::StatementSize,
        Case::Info,
        Case::QueryObservation,
        Case::QueryHistory,
    ]
    .into_iter()
    .map(|case| {
        Box::new(TrinoProtocol {
            case,
            resource: Mutex::new(None),
            statement_controls: SqlIntentOwner::default(),
        }) as Box<dyn Scenario>
    })
    .collect()
}
#[derive(Clone, Copy)]
enum Case {
    Paging,
    Interrupted,
    Session,
    Delete,
    Drain,
    Refusals,
    RowBudget,
    UpdateType,
    Completion,
    StatementSize,
    Info,
    QueryObservation,
    QueryHistory,
}
#[derive(Clone, Copy)]
enum StatementControls {
    Completion,
    Cancellation,
    History,
}

impl StatementControls {
    fn observation(self) -> ScenarioObservation {
        ScenarioObservation::Prelaunch(match self {
            Self::Completion => "Authorize isolated row DELETE append and reader close holds",
            Self::Cancellation => {
                "Authorize management cancel observation, execution failure and worker-exit fault"
            }
            Self::History => "Authorize execution failure for the query-history witness",
        })
    }
}

impl Case {
    fn controls(self) -> Option<StatementControls> {
        match self {
            Self::Completion => Some(StatementControls::Completion),
            Self::Delete => Some(StatementControls::Cancellation),
            Self::QueryHistory => Some(StatementControls::History),
            _ => None,
        }
    }

    fn uses_private_warehouse(self) -> bool {
        matches!(
            self,
            Self::Session
                | Self::UpdateType
                | Self::Completion
                | Self::QueryObservation
                | Self::Drain
                | Self::Paging
        )
    }
}

struct TrinoProtocol {
    case: Case,
    resource: Mutex<Option<LocalWarehouseRestFixture>>,
    statement_controls: SqlIntentOwner,
}
impl Scenario for TrinoProtocol {
    fn features(&self) -> ScenarioFeatures {
        let (primary, secondary): (&str, &[&str]) = match self.case {
            Case::Session => ("trino.protocol", &["sql.session"]),
            Case::Delete => ("query.cancel", &["task.lifecycle", "trino.protocol"]),
            Case::QueryObservation => ("query.cancel", &["trino.protocol"]),
            Case::Drain => ("coordinator.lifecycle", &["trino.protocol"]),
            Case::Paging
            | Case::Interrupted
            | Case::RowBudget
            | Case::Refusals
            | Case::UpdateType
            | Case::Completion
            | Case::StatementSize
            | Case::QueryHistory
            | Case::Info => ("trino.protocol", &[]),
        };
        ScenarioFeatures { primary, secondary }
    }

    fn name(&self) -> &'static str {
        match self.case {
            Case::Paging => "trino-protocol/paging-ack-and-replay",
            Case::Interrupted => "trino-protocol/interrupted-response-retry",
            Case::Session => "trino-protocol/session-effects",
            Case::Delete => "trino-protocol/delete-cancels",
            Case::Drain => "trino-protocol/drain",
            Case::Refusals => "trino-protocol/refusals",
            Case::RowBudget => "trino-protocol/row-exceeds-page-budget",
            Case::UpdateType => "trino-protocol/ddl-update-type",
            Case::Completion => "trino-protocol/command-completion-shape",
            Case::StatementSize => "trino-protocol/statement-too-large",
            Case::Info => "trino-protocol/info-and-head",
            Case::QueryObservation => "trino-protocol/query-observation-and-kill",
            Case::QueryHistory => "trino-protocol/query-history",
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!()).with_workers(WORKERS);
        if self.case.uses_private_warehouse() {
            declaration = declaration
                .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
                .with_environment(super::declarations::DOCKER_ENVIRONMENT);
        }
        if let Some(controls) = self.case.controls() {
            declaration = declaration.with_observation(controls.observation());
        }
        if matches!(self.case, Case::QueryObservation | Case::QueryHistory) {
            declaration.owned_inputs.push(OwnedInput {
                path: "tests/system-test-runner/src/scenarios/trino_protocol/query_observation.rs"
                    .into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        let overlay = &mut launch.config_overlay;
        match self.case {
            Case::Drain | Case::Paging => {
                if matches!(self.case, Case::Drain) {
                    overlay.set(
                        RoleTarget::Fe,
                        RoleFile::Sidecar,
                        "novarocks.server.coordinator-drain-timeout-ms",
                        COUNT_DRAIN.as_millis().to_string(),
                    );
                }
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Config,
                    "query.max-concurrent-queries",
                    "1",
                );
            }
            Case::Completion => {
                overlay.set(
                    RoleTarget::AllBe,
                    RoleFile::Config,
                    "task.termination-timeout",
                    "1s",
                );
                overlay.set(
                    RoleTarget::AllBe,
                    RoleFile::Config,
                    "log.path",
                    root.join(READER_LOG).to_string_lossy().as_ref(),
                );
                overlay.set(RoleTarget::AllBe, RoleFile::Log, "", "INFO");
                overlay.set(
                    RoleTarget::AllBe,
                    RoleFile::Log,
                    "novarocks_worker::coordination::writer::effects",
                    "DEBUG",
                );
            }
            Case::Session => {
                for (key, value) in [
                    ("query.max-run-time", "45000ms"),
                    ("max-recursion-depth", "3"),
                    ("enable-dynamic-filtering", "false"),
                    ("optimizer.skip-redundant-sort", "false"),
                    ("distributed-sort", "false"),
                ] {
                    overlay.set(RoleTarget::Fe, RoleFile::Config, key, value);
                }
            }
            Case::QueryObservation => query_observation::apply_coordinator_overrides(overlay),
            Case::QueryHistory => query_observation::apply_history_overrides(overlay),
            Case::Delete => {
                super::execution_failure_streaming::keep_visible_prefix_producer_live(overlay);
                // The lost worker is replaced only after the query has failed.
                // A failure within the 30 s registration lifetime lets the
                // coordinator prove that replacement instead of waiting out
                // the whole window again for the close.
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Config,
                    "query.remote-task.max-error-duration",
                    "10s",
                );
                launch.fault_proxies.backend_retained_byte_limits =
                    (0..WORKERS).map(|index| (index, 64 * 1024)).collect();
            }
            _ => {}
        }
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let Some(controls) = self.case.controls() else {
            return Ok(None);
        };
        let selected = match controls {
            StatementControls::Completion => vec![
                StatementSpec {
                    sql: ROW_DELETE.into(),
                    faults: (0..cluster_size)
                        .map(|index| (index, APPEND_HOLD))
                        .collect(),
                    observations: vec![],
                },
                StatementSpec {
                    sql: READER_CLOSE_SQL.into(),
                    faults: (0..cluster_size)
                        .map(|index| (index, READER_CLOSE_HOLD))
                        .collect(),
                    observations: (0..cluster_size)
                        // TaskProtocol publishes the original attempt binding.
                        // The private convergence record has a separate grant.
                        .flat_map(|index| {
                            [
                                ObservationAction::TaskProtocol,
                                ObservationAction::NodeExecutionLifecycle,
                            ]
                            .map(|action| (index, action.as_str(), Some(1)))
                        })
                        .collect(),
                },
            ],
            StatementControls::Cancellation => vec![
                StatementSpec {
                    sql: ADMIN_CANCEL_SQL.into(),
                    faults: vec![],
                    observations: (0..cluster_size)
                        .map(|index| (index, ObservationAction::TaskProtocol.as_str(), None))
                        .collect(),
                },
                StatementSpec {
                    sql: EXECUTION_FAILURE_SQL.into(),
                    faults: (0..cluster_size)
                        .map(|index| (index, EXECUTION_FAILURE))
                        .collect(),
                    observations: vec![],
                },
                StatementSpec {
                    sql: super::execution_failure_streaming::TARGET.into(),
                    faults: (0..cluster_size)
                        .map(|index| (index, super::execution_failure_streaming::ACTION))
                        .collect(),
                    observations: (0..cluster_size)
                        .map(|index| (index, ObservationAction::TaskProtocol.as_str(), None))
                        .collect(),
                },
            ],
            StatementControls::History => vec![StatementSpec {
                sql: EXECUTION_FAILURE_SQL.into(),
                faults: (0..cluster_size)
                    .map(|index| (index, EXECUTION_FAILURE))
                    .collect(),
                observations: vec![],
            }],
        };
        let replacements = if matches!(controls, StatementControls::Cancellation) {
            (0..cluster_size).collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        Ok(Some(self.statement_controls.freeze(
            selected,
            &replacements,
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "Trino protocol cases require 1FE+3BE"
        );
        context.action("verified 1FE+3BE topology for Trino protocol correctness");
        let epoch = Instant::now();
        await_idle(context, "trino", "before", epoch)?;
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("trino-http"),
        )?;
        let outcome = match self.case {
            Case::Paging => paging(context, &actor)
                .and_then(|()| self.verify_insert_delivery(context, &actor, false)),
            Case::Interrupted => interrupted(context, &actor),
            Case::Session => {
                self.prepare_catalog(context, &actor)?;
                session_effects(context, &actor)
            }
            Case::Delete => cancel(context, &actor, &self.statement_controls),
            Case::Drain => self.verify_insert_delivery(context, &actor, true),
            Case::Refusals => refusals(context, &actor),
            Case::RowBudget => row_budget(context, &actor),
            Case::UpdateType => {
                self.prepare_catalog(context, &actor)?;
                update_types(context, &actor)
            }
            Case::Completion => {
                self.prepare_catalog(context, &actor)?;
                {
                    let resource = self
                        .resource
                        .lock()
                        .map_err(|_| anyhow::anyhow!("Trino warehouse cleanup lock poisoned"))?;
                    validation_response(
                        &actor,
                        resource.as_ref().context("missing validation warehouse")?,
                    )?;
                }
                command_completion(context, &actor, &self.statement_controls)
            }
            Case::StatementSize => statement_size(context, &actor),
            Case::Info => info(context, &actor),
            Case::QueryObservation => {
                self.prepare_catalog(context, &actor)?;
                query_observation::run(context, &actor, epoch)
            }
            Case::QueryHistory => {
                query_observation::history(context, &actor, &self.statement_controls.take(0)?)
            }
        };
        if self.case.uses_private_warehouse() {
            let cleanup = success(&actor, "DROP CATALOG IF EXISTS trc1_catalog");
            match (outcome, cleanup) {
                (Err(primary), Err(cleanup)) => {
                    anyhow::bail!("{primary:#}; Trino catalog cleanup: {cleanup:#}")
                }
                (Err(error), _) | (_, Err(error)) => return Err(error),
                (Ok(()), Ok(_)) => context.action(
                    "removed Trino-created catalog attachment through the Trino entrypoint",
                ),
            }
        } else {
            outcome?;
        }
        await_idle(context, "trino", "after", epoch)?;
        if matches!(self.case, Case::Drain) {
            drain(context, &actor)?;
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut warehouse) = self
            .resource
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino warehouse cleanup lock poisoned"))?
            .take()
        {
            warehouse.shutdown()?;
        }
        Ok(())
    }
}
impl TrinoProtocol {
    fn prepare_catalog(&self, context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
        let warehouse = super::connector::create_warehouse(context, "trino-owned")?;
        let create_catalog = super::connector::local_rest_catalog_sql("trc1_catalog", &warehouse);
        *self
            .resource
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino warehouse cleanup lock poisoned"))? =
            Some(warehouse);
        success(actor, &create_catalog)?;
        success(actor, "CREATE SCHEMA trc1_catalog.first")?;
        success(actor, "CREATE SCHEMA trc1_catalog.second")?;
        success(actor, "CREATE TABLE trc1_catalog.first.items (id INT)")?;
        success(
            actor,
            "INSERT INTO trc1_catalog.first.items VALUES (7), (11)",
        )?;
        context.action(
            "created registered local Iceberg catalog, schemas and table through Trino DDL/DML",
        );
        Ok(())
    }
}
pub(super) fn terminal(pages: &[RawResponse]) -> Result<&RawResponse> {
    let terminal = pages.last().context("query omitted all responses")?;
    ensure!(
        terminal.next_uri()?.is_none(),
        "query did not reach a terminal page"
    );
    Ok(terminal)
}

/// Wait until a Task of this query is seen running. Until then an accepted
/// query names the phase it has actually reached.
pub(in crate::scenarios) fn await_running(query: &QueryDetails) -> Result<()> {
    loop {
        let detail = query.read(None)?.assert_success()?;
        match detail["state"].as_str() {
            Some("RUNNING") => return Ok(()),
            Some("QUEUED" | "WAITING_FOR_RESOURCES" | "PLANNING" | "STARTING") => {
                thread::sleep(POLL)
            }
            _ => anyhow::bail!("query {} did not stay running: {detail}", query.id()),
        }
    }
}

/// Wait until a statement held back by its resources goes on.
pub(in crate::scenarios) fn await_past_resources(query: &QueryDetails) -> Result<()> {
    while query.read(None)?.assert_success()?["state"] == "WAITING_FOR_RESOURCES" {
        thread::sleep(POLL);
    }
    Ok(())
}

fn require_detail_state(query: &QueryDetails, state: &str) -> Result<Value> {
    let response = query.read(None)?;
    ensure!(
        response.status == 200,
        "details for {} returned HTTP {}",
        query.id(),
        response.status
    );
    let detail = response.json()?;
    let stats = &detail["queryStats"];
    ensure!(
        detail["state"] == state
            && stats["createTime"].is_string()
            && stats["elapsedTime"].as_str().is_some_and(|elapsed| {
                elapsed
                    .strip_suffix("ms")
                    .is_some_and(|millis| millis.parse::<u64>().is_ok())
            }),
        "expected {state} details with original timing: {detail}"
    );
    if matches!(state, "FINISHED" | "FAILED") {
        ensure!(
            stats["endTime"].is_string(),
            "terminal details omitted end time: {detail}"
        );
    }
    Ok(detail)
}

pub(super) fn require_detail_error(query: &QueryDetails, page: &Value) -> Result<Value> {
    let detail = require_detail_state(query, "FAILED")?;
    let error = &page["error"];
    ensure!(
        detail["errorCode"]
            == json!({
                "code": error["errorCode"],
                "name": error["errorName"],
                "type": error["errorType"],
            }),
        "details changed the original terminal error: {detail}"
    );
    Ok(detail)
}

/// Reads the detail of a returned query once its final statistics settled.
/// They are collected after the last page, so an earlier read can miss them.
pub(super) fn await_settled_detail(
    context: &ScenarioContext,
    query: &QueryDetails,
) -> Result<Value> {
    loop {
        context.remaining("observe settled query detail")?;
        let detail = query.read(None)?.assert_success()?;
        if detail["nova"]["observation"]["state"] == "settled" {
            return Ok(detail);
        }
        thread::sleep(POLL);
    }
}

pub(super) fn query_detail_tasks(detail: &Value) -> impl Iterator<Item = &Value> {
    detail["nova"]["executions"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|execution| execution["attempts"].as_array().into_iter().flatten())
        .flat_map(|attempt| {
            let graph = if attempt["stagesRef"] == "/stages" {
                &detail["stages"]
            } else {
                &attempt["stages"]
            };
            graph["stages"].as_array().into_iter().flatten()
        })
        .flat_map(|stage| stage["tasks"].as_array().into_iter().flatten())
        .map(|task| &task["nova"])
}
pub(super) fn success(actor: &TrinoClient, sql: &str) -> Result<Vec<RawResponse>> {
    let pages = actor.execute(sql)?;
    for page in &pages {
        page.assert_success()?;
    }
    let final_json = terminal(&pages)?.json()?;
    ensure!(
        final_json["stats"]["state"] == "FINISHED",
        "query did not finish: {final_json}"
    );
    ensure!(
        final_json.get("data").is_none(),
        "terminal success page contains data"
    );
    Ok(pages)
}
pub(super) fn require_error(response: &RawResponse, expected: (i64, &str, &str)) -> Result<Value> {
    ensure!(
        response.status == 200,
        "expected a Trino QueryError, got HTTP {}",
        response.status
    );
    let value = response.json()?;
    ensure!(
        value["error"]["errorCode"].as_i64() == Some(expected.0)
            && value["error"]["errorName"].as_str() == Some(expected.1)
            && value["error"]["errorType"].as_str() == Some(expected.2),
        "expected QueryError {expected:?}, got {}",
        value["error"]
    );
    ensure!(
        value.get("nextUri").is_none(),
        "error page contains nextUri"
    );
    for field in ["columns", "data", "updateType", "updateCount"] {
        ensure!(
            value.get(field).is_none(),
            "error page contains success field {field}"
        );
    }
    Ok(value)
}
fn failed_query(actor: &TrinoClient, sql: &str, expected: (i64, &str, &str)) -> Result<Value> {
    let pages = actor.execute(sql)?;
    require_error(terminal(&pages)?, expected)
}
fn paging_sql() -> String {
    format!(
        "SELECT sequential_number AS id, rpad('', {PAYLOAD_BYTES}, 'x') AS payload FROM TABLE(sequence(1, {PAGING_ROWS})) ORDER BY sequential_number"
    )
}
fn assert_row(row: &Value, expected: usize) -> Result<()> {
    let values = row
        .as_array()
        .context("Trino row is not a complete JSON array")?;
    ensure!(values.len() == 2, "Trino row width changed");
    ensure!(
        values[0].as_u64() == Some(expected as u64),
        "row order/content mismatch: {row}"
    );
    let text = values[1]
        .as_str()
        .context("Trino payload is not a string")?;
    ensure!(
        text.len() == PAYLOAD_BYTES && text.bytes().all(|byte| byte == b'x'),
        "Trino row payload changed"
    );
    Ok(())
}
fn paging(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    let before = observation(context, "paging-before")?;
    ensure!(before.active == 0, "Trino registry was active before query");
    let primary_port = context.fe_http_port();
    let primary = TrinoClient::new(
        primary_port,
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("primary-cursor"),
    )?;
    let post = actor.submit(&paging_sql())?;
    post.assert_success()?;
    let mut uri = post.next_uri()?.context("POST omitted initial nextUri")?;
    let initial = uri.clone();
    let mut expected = 1usize;
    let mut data_pages = 0;
    let mut last_data_had_next = false;
    // Resources can be awaited again after planning. Any other phase stays past.
    let mut reached = 0;
    loop {
        let page = actor.get(&uri)?;
        let value = page.assert_success()?;
        let phase = match value["stats"]["state"].as_str() {
            Some("QUEUED") => 0,
            Some("WAITING_FOR_RESOURCES" | "PLANNING") => 1,
            Some("STARTING") => 2,
            Some("RUNNING") => 3,
            Some("FINISHING") => 4,
            Some("FINISHED") => 5,
            _ => anyhow::bail!("unexpected page state: {}", value["stats"]),
        };
        ensure!(
            phase >= reached,
            "a new page went back to an earlier phase: {}",
            value["stats"]
        );
        reached = phase;
        if data_pages == 0 && value.get("data").is_some() {
            let primary_uri = reqwest::Url::parse(&uri)?;
            ensure!(
                primary_uri.port_or_known_default() == Some(primary_port),
                "page URI did not use the primary listener"
            );
            let replay = primary.get(&uri)?;
            ensure!(
                replay.status == 200 && replay.body == page.body,
                "primary replay lost the original page"
            );
            ensure!(
                primary.request(Method::HEAD, &uri, None, &[])?.status == 200,
                "primary heartbeat failed"
            );
        }
        let replay = actor.get(&uri)?;
        ensure!(
            replay.status == page.status && replay.body == page.body,
            "same-token replay changed original response bytes"
        );
        ensure!(
            replay.semantic_headers() == page.semantic_headers(),
            "same-token replay changed response headers"
        );
        let next = page.next_uri()?;
        if let Some(rows) = value.get("data") {
            let rows = rows.as_array().context("Trino data is not an array")?;
            ensure!(!rows.is_empty(), "data page has no complete rows");
            for row in rows {
                assert_row(row, expected)?;
                expected += 1;
            }
            data_pages += 1;
            last_data_had_next = next.is_some();
            ensure!(
                last_data_had_next,
                "last data page omitted its acknowledgement URI"
            );
            if expected == PAGING_ROWS + 1 {
                let settled = await_observation(context, "paging-without-terminal-get", |state| {
                    state.active == 0
                })?;
                ensure!(settled.complete == before.complete + 1 && settled.failed == before.failed);
                let details = actor.bind_query_details(&post)?;
                let history = require_detail_state(&details, "FINISHED")?;
                ensure!(
                    history["resourceGroupId"] == json!(["global"])
                        && history["nova"]["releasedAt"].is_string()
                        && history["nova"]["peakResultBytes"]["replay"]
                            .as_u64()
                            .is_some_and(|bytes| bytes > 0)
                );
                let terminal_uri = next.as_deref().context("missing pending terminal")?;
                ensure!(actor.head(&uri)?.status == 200 && actor.head(terminal_uri)?.status == 200);
                ensure!(
                    actor.get(&uri)?.body == page.body,
                    "settlement changed the last data page"
                );
            }
        }
        match next {
            Some(next) => uri = next,
            None => {
                ensure!(
                    value["stats"]["state"] == "FINISHED" && value.get("data").is_none(),
                    "invalid terminal page: {value}"
                );
                let replay = actor.get(&uri)?;
                ensure!(
                    replay.status == page.status && replay.body == page.body,
                    "terminal tombstone replay changed bytes"
                );
                break;
            }
        }
    }
    ensure!(
        expected == PAGING_ROWS + 1 && data_pages >= 2 && last_data_had_next,
        "multi-page independent row oracle was not covered"
    );
    ensure!(
        actor.get(&initial)?.status == 410,
        "old token did not return 410"
    );
    let unknown = uri
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/18446744073709551615"))
        .context("terminal URI has no token")?;
    ensure!(
        actor.get(&unknown)?.status == 404,
        "unknown token did not return 404"
    );
    let wrong_slug = uri.replacen("/executing/", "/executing/unknown-", 1);
    ensure!(
        actor.get(&wrong_slug)?.status == 404,
        "unknown query URI did not return 404"
    );
    let after = await_observation(context, "paging-after", |snapshot| snapshot.active == 0)?;
    ensure!(
        after.complete == before.complete + 1,
        "query did not settle complete exactly once"
    );
    context.action("verified primary GET, HEAD and identical replay on the outstanding cursor, complete ordered rows, final ACK, tombstone replay, 410/404 and single settlement");
    Ok(())
}
fn interrupted(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    let post = actor.submit(&paging_sql())?;
    let mut uri = post.next_uri()?.context("POST omitted initial URI")?;
    loop {
        let page = actor.get(&uri)?;
        let value = page.assert_success()?;
        if value.get("data").is_some() {
            let mut held = actor.open_get(&uri)?;
            let at_headers = held.observe_held()?;
            ensure!(
                at_headers.read_calls == 0
                    && !at_headers.first_byte_observed
                    && !at_headers.eof_observed,
                "headers were confused with a first body read or EOF"
            );
            let partial = RawResponse {
                status: held.status(),
                headers: held.headers().clone(),
                body: held.read_prefix(128)?,
            };
            let prefix = held.observe_held()?;
            ensure!(
                prefix.first_byte_observed && !prefix.eof_observed && prefix.read_bytes == 128,
                "original strict prefix was not held before EOF"
            );
            let joined = held.interrupt();
            joined.require_clean()?;
            ensure!(
                !joined.observation.eof_observed && joined.observation.read_bytes == 128,
                "interruption drained the response or replaced the original prefix"
            );
            ensure!(
                partial.status == page.status
                    && partial.semantic_headers() == page.semantic_headers(),
                "interrupted original response changed status or repeated headers"
            );
            ensure!(
                page.body.starts_with(&partial.body) && partial.body.len() < page.body.len(),
                "interrupted response did not preserve a strict body prefix"
            );
            let replay = actor.get(&uri)?;
            ensure!(
                replay.status == page.status
                    && replay.body == page.body
                    && replay.semantic_headers() == page.semantic_headers(),
                "interrupted response changed replay bytes/headers"
            );
            while let Some(next) = replay_next(actor, &uri)? {
                uri = next;
            }
            break;
        }
        uri = page
            .next_uri()?
            .context("query ended before interrupted data page")?;
    }
    context.action("held original HTTP headers, observed a strict128-byte prefix before EOF, actually dropped/joined that reader, replayed identical full bytes/headers, and completed the same query");
    Ok(())
}
fn replay_next(actor: &TrinoClient, uri: &str) -> Result<Option<String>> {
    let page = actor.get(uri)?;
    let value = page.assert_success()?;
    let next = page.next_uri()?;
    if next.is_none() {
        ensure!(
            value["stats"]["state"] == "FINISHED",
            "interrupted query did not finish"
        );
    }
    Ok(next)
}
fn single_statement_admission(actor: &TrinoClient) -> Result<()> {
    for sql in [
        "SET SESSION task_concurrency = 4; SELECT 1",
        "SET SESSION task_concurrency = 4; SELECT 'unterminated",
    ] {
        // The raw Trino actor sends the complete text in one POST.
        let pages = actor.execute(sql)?;
        require_error(terminal(&pages)?, (1, "SYNTAX_ERROR", "USER_ERROR"))?;
        for page in &pages {
            ensure!(
                !page.headers.contains_key("x-trino-set-session"),
                "rejected request applied its first SET statement: {sql}"
            );
        }
    }

    failed_query(
        actor,
        "CREATE SCHEMA trc1_catalog.single_statement_boundary; SELECT 1",
        (1, "SYNTAX_ERROR", "USER_ERROR"),
    )?;
    failed_query(
        actor,
        "USE trc1_catalog.single_statement_boundary",
        (5, "NOT_FOUND", "USER_ERROR"),
    )?;
    success(
        actor,
        "CREATE SCHEMA trc1_catalog.single_statement_boundary",
    )?;
    success(actor, "DROP SCHEMA trc1_catalog.single_statement_boundary")?;
    Ok(())
}

fn prepared_session_effects(actor: &TrinoClient) -> Result<()> {
    let definition = success(actor, "PREPARE p FROM SELECT CAST(? AS BIGINT) AS n")?;
    let end = terminal(&definition)?;
    let envelope = end.json()?;
    ensure!(
        envelope["updateType"] == "PREPARE",
        "PREPARE sent wrong update type"
    );
    ensure!(
        envelope["columns"] == json!([]) && envelope.get("updateCount").is_none(),
        "PREPARE sent wrong completion shape: {envelope}"
    );
    let prepared = end
        .headers
        .get("x-trino-added-prepare")
        .context("PREPARE omitted its definition")?
        .to_str()?;
    let replay_uri = definition
        .iter()
        .rev()
        .nth(1)
        .context("PREPARE omitted its poll page")?
        .next_uri()?
        .context("PREPARE omitted terminal URI")?;
    let replay = actor.get(&replay_uri)?;
    ensure!(
        replay.headers.get("x-trino-added-prepare") == end.headers.get("x-trino-added-prepare"),
        "PREPARE terminal replay changed its definition"
    );

    let original = actor.with_session(&[("x-trino-prepared-statement", prepared)]);
    let replacement = actor.with_session(&[("x-trino-prepared-statement", "p=SELECT+22")]);
    let row_pages = success(&original, "EXECUTE p USING 11")?;
    ensure!(
        row_pages
            .iter()
            .any(|page| page.json().is_ok_and(|page| page["data"] == json!([[11]]))),
        "original request did not use its own prepared definition"
    );
    let replacement_rows = success(&replacement, "EXECUTE p")?;
    ensure!(
        replacement_rows
            .iter()
            .any(|page| page.json().is_ok_and(|page| page["data"] == json!([[22]]))),
        "replacement request did not use its own prepared definition"
    );

    let description = success(&original, "DESCRIBE INPUT p")?;
    ensure!(
        description.iter().any(|page| page.json().is_ok_and(|page| {
            page["data"] == json!([[0, "unknown"]])
                && page["columns"][0]["type"] == "integer"
                && page["columns"][1]["type"] == "varchar(7)"
        })),
        "DESCRIBE INPUT returned the wrong position, type or column signature"
    );
    let removed = success(&original, "DEALLOCATE PREPARE p")?;
    let end = terminal(&removed)?;
    ensure!(
        end.json()?["updateType"] == "DEALLOCATE"
            && end
                .headers
                .get("x-trino-deallocated-prepare")
                .is_some_and(|name| name == "p"),
        "DEALLOCATE did not return its original name and shape"
    );
    failed_query(actor, "EXECUTE p", (5, "NOT_FOUND", "USER_ERROR"))?;
    Ok(())
}

fn wide_prepared_description(actor: &TrinoClient) -> Result<()> {
    const ROWS: usize = 65_537;
    let mut sql = String::with_capacity(31 + 2 * ROWS);
    sql.push_str("PREPARE cap1f_wide FROM SELECT ");
    sql.push('1');
    for _ in 1..ROWS {
        sql.push_str(",1");
    }
    let prepared = success(actor, &sql)?;
    let definition = terminal(&prepared)?
        .headers
        .get("x-trino-added-prepare")
        .context("wide PREPARE omitted its definition")?
        .to_str()?;
    let client = actor.with_session(&[("x-trino-prepared-statement", definition)]);
    let mut page = client.submit("DESCRIBE OUTPUT cap1f_wide")?;
    let mut columns = None;
    let mut count = 0;
    let mut previous_uri: Option<String> = None;
    loop {
        let value = page.json()?;
        ensure!(
            value.get("error").is_none(),
            "wide DESCRIBE failed: {value}"
        );
        if let Some(rows) = value.get("data").and_then(serde_json::Value::as_array) {
            let observed = value
                .get("columns")
                .context("data page omitted its columns")?;
            ensure!(observed.as_array().is_some_and(|value| value.len() == 7));
            ensure!(&*columns.get_or_insert_with(|| observed.clone()) == observed);
            for row in rows {
                ensure!(count < ROWS, "wide DESCRIBE returned an extra row");
                let expected = json!([format!("_col{count}"), "", "", "", "integer", 4, false]);
                ensure!(
                    *row == expected,
                    "wide DESCRIBE returned {row}, expected {expected}"
                );
                count += 1;
            }
        }
        let Some(next) = page.next_uri()? else {
            ensure!(value.get("data").is_none());
            ensure!(value.get("columns") == columns.as_ref());
            let uri = previous_uri.context("wide DESCRIBE omitted a terminal request URI")?;
            let replay = client.get(&uri)?.json()?;
            ensure!(
                replay == value,
                "wide DESCRIBE replay changed the terminal page"
            );
            break;
        };
        page = client.get(&next)?;
        previous_uri = Some(next);
    }
    ensure!(
        count == ROWS,
        "wide DESCRIBE returned {count} rows, expected {ROWS}"
    );
    Ok(())
}

fn temporal_language_effects(actor: &TrinoClient) -> Result<()> {
    let sql = "SELECT id, format_datetime(ts,'MMMM'),
        to_iso8601(parse_datetime(format_datetime(ts,'dd MMMM yyyy'),'dd MMMM yyyy')),
        to_iso8601(from_iso8601_timestamp_nanos('2024-03-01T00:00:00.123456789')),
        format('%1$tB %1$tT %1$tz', ts)
        FROM (SELECT id,from_unixtime(DOUBLE '1709251200'+id,'UTC') ts
              FROM trc1_catalog.first.items) AS events ORDER BY id";
    thread::scope(|scope| -> Result<()> {
        let mut requests = Vec::new();
        for (language, zone, month, suffix) in [
            ("en-US", "UTC", "March", "Z"),
            ("fr-FR", "Europe/Paris", "mars", "+01:00"),
            ("zh-CN", "Asia/Shanghai", "三月", "+08:00"),
        ] {
            let client = actor.with_session(&[
                ("x-trino-language", language),
                ("x-trino-time-zone", zone),
                ("x-trino-client-capabilities", "PARAMETRIC_DATETIME"),
            ]);
            requests.push(scope.spawn(move || -> Result<()> {
                let (columns, rows) = result_rows_and_columns(&client, sql)?;
                let expected = [7, 11].map(|id| {
                    json!([
                        id,
                        month,
                        format!("2024-03-01T00:00:00.000{suffix}"),
                        format!("2024-03-01T00:00:00.123456789{suffix}"),
                        format!("{month} 00:00:{id:02} +0000")
                    ])
                });
                ensure!(
                    rows == expected
                        && columns[2]["type"] == "varchar(32)"
                        && columns[3]["type"] == "varchar(38)"
                        && columns[4]["type"] == "varchar",
                    "Unexpected {language}/{zone} temporal result: {columns} {rows:?}"
                );
                Ok(())
            }));
        }
        for request in requests {
            request
                .join()
                .map_err(|_| anyhow::anyhow!("Temporal session request panicked"))??;
        }
        Ok(())
    })?;
    let client = actor.with_session(&[("x-trino-language", "ar-EG")]);
    let (_, rows) = result_rows_and_columns(
        &client,
        "SELECT to_iso8601(DATE '2024-03-01'), IF(false, format_datetime(TIMESTAMP '2024-03-01 00:00:00','MMMM'), 'ok')",
    )?;
    ensure!(rows == [json!(["2024-03-01", "ok"])]);
    failed_query(
        &client,
        "SELECT TRY(format_datetime(TIMESTAMP '2024-03-01 00:00:00','MMMM'))",
        (13, "NOT_SUPPORTED", "USER_ERROR"),
    )?;
    Ok(())
}

fn partial_topn_effects(actor: &TrinoClient) -> Result<()> {
    let mut session = actor.clone();
    let pages = success(&session, "SET SESSION use_partial_topn = false")?;
    let set = terminal(&pages)?;
    ensure!(
        set.headers
            .get("x-trino-set-session")
            .is_some_and(|v| v == "use_partial_topn=false"),
        "missing Boolean partial TopN override"
    );
    session.apply_effects(set)?;
    let (_, visible) = result_rows_and_columns(
        &session,
        "SHOW SESSION LIKE 'use!_partial!_topn' ESCAPE '!'",
    )?;
    ensure!(
        visible.is_empty(),
        "hidden partial TopN appeared in SHOW SESSION"
    );
    let pages = success(
        &session,
        "WITH SESSION use_partial_topn = true SELECT id FROM trc1_catalog.first.items ORDER BY id LIMIT 1",
    )?;
    let end = terminal(&pages)?;
    ensure!(
        !end.headers.contains_key("x-trino-set-session")
            && !end.headers.contains_key("x-trino-clear-session"),
        "single-statement partial TopN override escaped its request"
    );
    let pages = success(&session, "RESET SESSION use_partial_topn")?;
    let reset = terminal(&pages)?;
    ensure!(
        reset
            .headers
            .get("x-trino-clear-session")
            .is_some_and(|v| v == "use_partial_topn"),
        "partial TopN reset omitted its session effect"
    );
    session.apply_effects(reset)?;
    failed_query(
        &actor.with_session(&[("x-trino-session", "use_partial_topn=1")]),
        "SELECT 1",
        (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
    )?;
    Ok(())
}

fn session_effects(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    partial_topn_effects(actor)?;
    configured_session_defaults(actor)?;
    context.action("checked the FE deployment defaults, independent connection, resets and immediate query expiry");
    single_statement_admission(actor)?;
    prepared_session_effects(actor)?;
    wide_prepared_description(actor)?;
    context.action("verified all 65,537 descriptor rows and replayed the successful terminal page");
    context.action("verified one POST cannot apply the first SET or CREATE in a rejected batch");
    let client = actor.with_session(&[
        ("x-trino-catalog", "trc1_catalog"),
        ("x-trino-schema", "first"),
    ]);
    let selected = success(&client, "SELECT id FROM items ORDER BY id")?;
    let rows: Vec<_> = selected
        .iter()
        .map(RawResponse::json)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter_map(|page| page.get("data").cloned())
        .flat_map(|data| data.as_array().cloned().unwrap_or_default())
        .collect();
    ensure!(
        rows == vec![json!([7]), json!([11])],
        "catalog/schema headers did not resolve unqualified table: {rows:?}"
    );
    let mut stateful = client.clone();
    let pages = success(&stateful, "USE trc1_catalog.second")?;
    let end = terminal(&pages)?;
    ensure!(
        end.headers
            .get("x-trino-set-catalog")
            .context("USE omitted Set-Catalog")?
            == "trc1_catalog",
        "USE returned wrong catalog"
    );
    ensure!(
        end.headers
            .get("x-trino-set-schema")
            .context("USE omitted Set-Schema")?
            == "second",
        "USE returned wrong schema"
    );
    for header in ["x-trino-set-session", "x-trino-clear-session"] {
        ensure!(
            !end.headers.contains_key(header),
            "qualified USE emitted unexpected session effect {header}"
        );
    }
    stateful.apply_effects(end)?;
    success(&stateful, "DROP SCHEMA trc1_catalog.second")?;
    let pages = success(&stateful, "USE trc1_catalog.first")?;
    ensure!(
        terminal(&pages)?
            .headers
            .get("x-trino-set-schema")
            .context("USE after stale schema omitted effect")?
            == "first",
        "USE failed to replace dropped current schema"
    );
    for (sql, expected_effect) in [
        ("SET SESSION task_concurrency = 2 + 2", "task_concurrency=4"),
        (
            "SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 1",
            "novarocks_global_runtime_filter_probe_min_selectivity=1.0",
        ),
    ] {
        let pages = success(actor, sql)?;
        let end = terminal(&pages)?;
        let effects = end
            .headers
            .get_all("x-trino-set-session")
            .iter()
            .map(|value| value.to_str().context("Set-Session effect is not text"))
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            effects == vec![expected_effect],
            "SET returned wrong evaluated effect: expected {expected_effect}, got {effects:?}"
        );
        for header in [
            "x-trino-set-catalog",
            "x-trino-set-schema",
            "x-trino-clear-session",
        ] {
            ensure!(
                !end.headers.contains_key(header),
                "SET emitted unrelated effect {header}"
            );
        }
    }
    session_time_zone_effects(actor)?;
    temporal_language_effects(actor)?;
    context.action("verified typed time zone assignment and LOCAL reset across client requests");
    let pages = success(actor, "SET SESSION query_max_run_time = '1s'")?;
    let end = terminal(&pages)?;
    ensure!(
        end.headers
            .get_all("x-trino-set-session")
            .iter()
            .any(|value| value == "query_max_run_time=1s"),
        "SET omitted typed Set-Session effect"
    );
    let mut timed = actor.clone();
    timed.apply_effects(end)?;
    failed_query(
        &timed,
        "SELECT sleep(3)",
        (131075, "EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES"),
    )?;
    let extended = success(
        &timed,
        "WITH SESSION query_max_run_time = '20s' SELECT sleep(3)",
    )?;
    let end = terminal(&extended)?;
    ensure!(
        !end.headers.contains_key("x-trino-set-session")
            && !end.headers.contains_key("x-trino-clear-session"),
        "WITH SESSION emitted a persistent timeout effect"
    );
    require_session_property(&timed, "query_max_run_time", "1s", "45000.00ms")?;
    failed_query(
        &actor.with_session(&[("x-trino-session", "trc_unknown_property=1")]),
        "SELECT 1",
        (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
    )?;
    for (raw, expected) in [
        ("trc_nocatalog.x=1", (44, "CATALOG_NOT_FOUND", "USER_ERROR")),
        (
            "trc1_catalog.x=1",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "TASK_CONCURRENCY=1",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "catalog=trc1_catalog",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "enable_dynamic_filtering=yes",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "task_concurrency=abc",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "trc_nocatalog.x=1,trc_unknown_property=1",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
        (
            "trc_unknown_property=1,trc_nocatalog.x=1",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        ),
    ] {
        let request = actor.with_session(&[("x-trino-session", raw)]);
        let pages = request.execute("SELECT 1")?;
        require_error(terminal(&pages)?, expected)?;
        for page in &pages {
            for header in [
                "x-trino-set-session",
                "x-trino-clear-session",
                "x-trino-set-catalog",
                "x-trino-set-schema",
            ] {
                ensure!(
                    !page.headers.contains_key(header),
                    "refused session header {raw} emitted effect {header}"
                );
            }
        }
    }
    failed_query(
        &actor.with_session(&[("x-trino-time-zone", "Mars/Olympus")]),
        "SELECT 1",
        (13, "NOT_SUPPORTED", "USER_ERROR"),
    )?;
    let only_schema = actor.request(
        Method::POST,
        &format!("{}/v1/statement", actor.base()),
        Some("SELECT 1"),
        &[("x-trino-schema", "first")],
    )?;
    ensure!(
        only_schema.status == 400,
        "schema without catalog did not fail during POST syntax validation"
    );
    context.action("verified name headers, qualified USE without session clearing, evaluated SET effects, exact double rendering, typed 14/44 refusals, strict header decoding and system-before-catalog validation in both mixed orders");
    Ok(())
}
fn temporal_session_results(actor: &TrinoClient) -> Result<()> {
    // Keep the same value zone across requests. Only the implicit conversion
    // and the zero-argument call should consume the request time zone.
    let sql = "SELECT id, current_timezone(), timezone(TIMESTAMP '2021-01-01 00:00:00'),
                      timezone(t), timezone_hour(t), timezone_minute(t),
                      timezone(CAST(t AS TIMESTAMP(9) WITH TIME ZONE)),
                      timezone_minute(CAST(t AS TIMESTAMP(9) WITH TIME ZONE)),
                      year_of_week(t), yow(t), parse_duration('42.8ms'),
                      typeof(parse_duration('42.8ms'))
               FROM (SELECT id, from_unixtime(DOUBLE '-2208988807' + id, 'Africa/Accra') AS t
                     FROM trc1_catalog.first.items) v ORDER BY id";
    for zone in ["UTC", "America/St_Johns", "Asia/Tokyo"] {
        let client = actor.with_session(&[
            ("x-trino-time-zone", zone),
            ("x-trino-client-capabilities", "PARAMETRIC_DATETIME,VARIANT"),
        ]);
        let (columns, rows) = result_rows_and_columns(&client, sql)?;
        let expected = [7, 11].map(|id| {
            json!([
                id,
                zone,
                zone,
                "Africa/Accra",
                0,
                0,
                "Africa/Accra",
                0,
                1899,
                1899,
                "0 00:00:00.043",
                "interval day(9) to second(6)"
            ])
        });
        ensure!(rows == expected, "Temporal results for {zone}: {rows:?}");
        ensure!(
            columns[10]["type"] == "interval day to second"
                && columns[10]["typeSignature"]
                    == json!({"rawType":"interval day to second","arguments":[]}),
            "Unexpected interval projection: {}",
            columns[10]
        );
    }
    Ok(())
}

fn session_time_zone_effects(actor: &TrinoClient) -> Result<()> {
    temporal_session_results(actor)?;
    let mut client = actor.with_session(&[
        ("x-trino-time-zone", "UTC"),
        ("x-trino-client-capabilities", "PARAMETRIC_DATETIME"),
    ]);
    let verify_zone = |request: &TrinoClient, expected: &str| -> Result<()> {
        let pages = success(request, "SELECT TIMESTAMP '2024-01-01 00:00:00' AT LOCAL")?;
        let rows = pages
            .iter()
            .map(RawResponse::assert_success)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter_map(|value| value["data"].as_array().cloned())
            .flatten()
            .collect::<Vec<_>>();
        ensure!(
            rows == [json!([format!("2024-01-01 00:00:00 {expected}")])],
            "expected effective zone {expected} after the session effect, got {rows:?}"
        );
        Ok(())
    };
    verify_zone(&client, "UTC")?;
    for (sql, effect, zone) in [
        (
            "SET TIME ZONE 'Asia/Shanghai'",
            "time_zone_id=Asia%2FShanghai",
            "Asia/Shanghai",
        ),
        (
            "SET TIME ZONE INTERVAL '-05:30' HOUR TO MINUTE",
            "time_zone_id=-05%3A30",
            "-05:30",
        ),
    ] {
        let pages = success(&client, sql)?;
        let end = terminal(&pages)?;
        ensure!(end.json()?["updateType"] == "SET TIME ZONE");
        ensure!(
            end.headers
                .get("x-trino-set-session")
                .context("SET TIME ZONE omitted effect")?
                == effect
        );
        ensure!(!end.headers.contains_key("x-trino-clear-session"));
        client.apply_effects(end)?;
        verify_zone(&client, zone)?;
    }
    for (sql, expected) in [
        (
            "SET TIME ZONE 'Mars/Olympus'",
            (13, "NOT_SUPPORTED", "USER_ERROR"),
        ),
        ("SET TIME ZONE 42", (58, "TYPE_MISMATCH", "USER_ERROR")),
        (
            "SET TIME ZONE INTERVAL '00:00:01' HOUR TO SECOND",
            (59, "INVALID_LITERAL", "USER_ERROR"),
        ),
        (
            "SET TIME ZONE INTERVAL '14:01' HOUR TO MINUTE",
            (7, "INVALID_FUNCTION_ARGUMENT", "USER_ERROR"),
        ),
    ] {
        let pages = client.execute(sql)?;
        require_error(terminal(&pages)?, expected)?;
        ensure!(
            pages
                .iter()
                .all(|page| !page.headers.contains_key("x-trino-set-session")
                    && !page.headers.contains_key("x-trino-clear-session"))
        );
    }
    verify_zone(&client, "-05:30")?;
    let pages = success(&client, "SET TIME ZONE LOCAL")?;
    let end = terminal(&pages)?;
    ensure!(end.json()?["updateType"] == "SET TIME ZONE");
    ensure!(
        end.headers
            .get("x-trino-clear-session")
            .context("LOCAL omitted effect")?
            == "time_zone_id"
    );
    ensure!(!end.headers.contains_key("x-trino-set-session"));
    client.apply_effects(end)?;
    verify_zone(&client, "UTC")?;
    Ok(())
}

fn configured_session_defaults(actor: &TrinoClient) -> Result<()> {
    let mut configured = actor.clone();
    for (name, default, changed, sql_value) in [
        ("query_priority", "1", "0", "0"),
        ("query_max_run_time", "45000.00ms", "2s", "'2s'"),
        ("max_recursion_depth", "3", "2", "2"),
        ("enable_dynamic_filtering", "false", "true", "true"),
        ("skip_redundant_sort", "false", "true", "true"),
        ("distributed_sort", "false", "true", "true"),
    ] {
        require_session_property(&configured, name, default, default)?;
        let set = success(&configured, &format!("SET SESSION {name} = {sql_value}"))?;
        configured.apply_effects(terminal(&set)?)?;
        require_session_property(&configured, name, changed, default)?;
        require_session_property(actor, name, default, default)?;

        let reset = success(&configured, &format!("RESET SESSION {name}"))?;
        configured.apply_effects(terminal(&reset)?)?;
        require_session_property(&configured, name, default, default)?;
    }
    require_sort_switches_follow_the_statement(actor)?;
    let timeout = (131075, "EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES");
    failed_query(
        &actor.with_session(&[("x-trino-session", "query_max_run_time=0s")]),
        "SELECT sleep(3)",
        timeout,
    )?;
    failed_query(
        actor,
        "WITH SESSION query_max_run_time = '0s' SELECT sleep(3)",
        timeout,
    )?;
    require_session_property(actor, "query_max_run_time", "45000.00ms", "45000.00ms")
}

/// The deployment turns two planning switches off. The plan shows which value a
/// statement used.
fn require_sort_switches_follow_the_statement(deployment: &TrinoClient) -> Result<()> {
    require_switch_follows_the_statement(
        deployment,
        "skip_redundant_sort",
        "SELECT x FROM (SELECT x FROM (VALUES 3, 1, 2) v(x) ORDER BY x) t",
        |plan| !plan.contains("SORT BY"),
    )?;
    require_switch_follows_the_statement(
        deployment,
        "distributed_sort",
        "SELECT x FROM (VALUES 3, 1, 2) v(x) ORDER BY x",
        |plan| plan.contains("scope=Lane"),
    )
}

/// `enabled` recognizes the plan of a statement that ran with the value true.
fn require_switch_follows_the_statement(
    deployment: &TrinoClient,
    name: &str,
    query: &str,
    enabled: fn(&str) -> bool,
) -> Result<()> {
    let planned = |client: &TrinoClient, with: &str| -> Result<bool> {
        let pages = success(client, &format!("EXPLAIN {with} {query}"))?;
        let mut plan = String::new();
        for page in &pages {
            plan.push_str(&page.assert_success()?["data"].to_string());
        }
        Ok(enabled(&plan))
    };
    ensure!(
        !planned(deployment, "")?,
        "{name}: a plan uses the deployment value"
    );
    let mut client = deployment.clone();
    let set = success(&client, &format!("SET SESSION {name} = true"))?;
    client.apply_effects(terminal(&set)?)?;
    ensure!(
        planned(&client, "")?,
        "{name}: a plan uses the session value"
    );
    ensure!(
        !planned(&client, &format!("WITH SESSION {name} = false"))?,
        "{name}: a plan uses the statement value"
    );
    ensure!(
        planned(&client, "")?,
        "{name}: the next statement reads the session"
    );
    ensure!(
        !planned(deployment, "")?,
        "{name}: another client is not affected"
    );
    let reset = success(&client, &format!("RESET SESSION {name}"))?;
    client.apply_effects(terminal(&reset)?)?;
    ensure!(
        !planned(&client, "")?,
        "{name}: RESET restores the deployment value"
    );
    Ok(())
}

pub(super) fn require_session_property(
    actor: &TrinoClient,
    name: &str,
    expected_value: &str,
    expected_default: &str,
) -> Result<()> {
    let pages = success(actor, &format!("SHOW SESSION LIKE '{name}'"))?;
    let rows: Vec<Value> = pages
        .iter()
        .map(RawResponse::assert_success)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter_map(|page| page["data"].as_array().cloned())
        .flatten()
        .collect();
    ensure!(
        rows.len() == 1
            && rows[0].as_array().is_some_and(|row| row.len() == 5)
            && rows[0][0] == name
            && rows[0][1] == expected_value
            && rows[0][2] == expected_default,
        "expected session property {name} value {expected_value}, default {expected_default}: {rows:?}"
    );
    Ok(())
}

fn cancel(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    controls: &SqlIntentOwner,
) -> Result<()> {
    let before = observation(context, "delete-before")?;
    let post = actor.submit("SELECT sleep(60)")?;
    let details = actor.bind_query_details(&post)?;
    let initial = post.next_uri()?.context("POST omitted nextUri")?;
    let running = actor.get(&initial)?;
    running.assert_success()?;
    let uri = running
        .next_uri()?
        .context("long query ended before DELETE")?;
    ensure!(
        observation(context, "delete-running")?.active == 1,
        "DELETE input never entered active execution"
    );
    require_original_statement_held(context, "delete-running")?;
    await_running(&details)?;
    ensure!(
        actor.delete(&uri)?.status == 204,
        "DELETE did not return 204"
    );
    let terminal = actor.get(&uri)?;
    let error = require_error(&terminal, (3, "USER_CANCELED", "USER_ERROR"))?;
    require_detail_error(&details, &error)?;
    ensure!(
        actor.delete(&uri)?.status == 204,
        "repeated DELETE is not idempotent"
    );
    let replay = actor.get(&uri)?;
    require_error(&replay, (3, "USER_CANCELED", "USER_ERROR"))?;
    ensure!(
        terminal.body == replay.body,
        "DELETE replay changed its error page bytes"
    );
    let after = await_observation(context, "delete-after", |snapshot| snapshot.active == 0)?;
    ensure!(
        after.client_cancel == before.client_cancel + 1,
        "DELETE did not settle exactly once: {before:?} -> {after:?}"
    );
    context.action(
        "verified active DELETE, repeated cancellation, USER_CANCELED tombstone and one settlement",
    );
    administratively_cancel_running_statement(context, actor, &controls.take(0)?)?;
    fail_running_statement(context, actor, &controls.take(1)?, None)?;
    lose_running_backend(context, actor, &controls.take(2)?)
}

fn administratively_cancel_running_statement(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: &SelectedStatement,
) -> Result<()> {
    let control = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("trino-admin-cancel"),
    )?;
    let post = actor.submit(ADMIN_CANCEL_SQL)?;
    let mut cleanup_uri = post.next_uri()?;
    let result = (|| -> Result<()> {
        let page = post.assert_success()?;
        let id = page["id"]
            .as_str()
            .context("missing administrator target query id")?;
        let _observation = selected.arm_client_query(context, id, ADMIN_CANCEL_SQL)?;
        let first = cleanup_uri
            .as_ref()
            .context("no first GET for administrator target")?;
        let running = actor.get(first)?;
        cleanup_uri = running.next_uri()?;
        require_original_statement_held(context, "admin-cancel-running")?;
        let target = await_selected_task_marker(context, selected, TASK_CREATE_APPLIED)?;
        let proxy = context.handle().rpc_data_fault_proxy(target)?;
        ensure!(
            proxy.active_connections() > 0,
            "selected BE has no FE RPC connection"
        );
        let paused = PausedObservationReply::new(proxy);
        success(
            &control,
            &format!(
                "CALL system.runtime.kill_query(query_id => '{id}', message => 'cancel the original statement')"
            ),
        )?;
        loop {
            let uri = cleanup_uri
                .as_ref()
                .context("administrator target omitted its continuation")?;
            let page = actor.get(uri)?;
            if let Some(next) = page.next_uri()? {
                cleanup_uri = Some(next);
                continue;
            }
            let error = require_error(&page, (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"))?;
            ensure!(
                error["id"] == id,
                "administrator error belongs to another query"
            );
            ensure!(
                error["stats"].get("physicalWrittenBytes").is_none(),
                "the paused BE could not supply a complete Task receipt: {error}"
            );
            context.action(format!(
                "received query {id} administrator error while BE[{target}] replies were paused"
            ));
            drop(paused);
            await_idle(context, "trino", "admin-cancel-recovered", Instant::now())?;
            let replay = actor.get(uri)?;
            ensure!(
                page.body == replay.body,
                "administrator cancellation replay changed bytes"
            );
            context.action(format!(
                "retained original administrator cancellation pages for query {id}"
            ));
            return Ok(());
        }
    })();
    finish_raw_registered(actor, cleanup_uri, result)
}

struct PausedObservationReply(RpcFaultProxyControl);

impl PausedObservationReply {
    fn new(proxy: RpcFaultProxyControl) -> Self {
        proxy.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Paused);
        Self(proxy)
    }
}
impl Drop for PausedObservationReply {
    fn drop(&mut self) {
        self.0
            .set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
    }
}

fn await_selected_task_marker(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    marker: &str,
) -> Result<usize> {
    loop {
        for index in 0..context.handle().be_count() {
            let Some(binding) = context.handle().selected_execution_observation_binding(
                index,
                ObservationAction::TaskProtocol.as_str(),
                &selected.token,
                None,
            )?
            else {
                continue;
            };
            let execution = binding.execution()?;
            let id = format!(
                "execution_id={}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
            if context
                .handle()
                .be_log_contents(index)?
                .lines()
                .any(|line| {
                    line.contains(marker) && line.split_ascii_whitespace().any(|field| field == id)
                })
            {
                return Ok(index);
            }
        }
        thread::sleep(POLL.min(context.remaining("observe exact original Task")?));
    }
}

fn fail_running_statement(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: &SelectedStatement,
    history_min_age: Option<Duration>,
) -> Result<()> {
    use super::writer_statement_actor::combine;
    let submitted = Instant::now();
    let post = actor.submit(EXECUTION_FAILURE_SQL)?;
    let details = actor.bind_query_details(&post)?;
    let mut cleanup_uri = post.next_uri()?;
    let mut armed = selected.faults.clone();
    let result = (|| -> Result<()> {
        let initial = post.assert_success()?;
        let id = initial["id"]
            .as_str()
            .context("execution failure POST omitted query identity")?;
        let observation = selected.arm_client_query(context, id, EXECUTION_FAILURE_SQL)?;
        loop {
            let uri = cleanup_uri
                .as_ref()
                .context("execution failure lost its continuation")?;
            let page = actor.get(uri)?;
            if let Some(next) = page.next_uri()? {
                page.assert_success()?;
                cleanup_uri = Some(next);
                continue;
            }
            let error = require_error(&page, (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"))?;
            ensure!(
                error["id"] == id,
                "execution error belongs to another query"
            );
            ensure!(
                error["stats"].get("physicalWrittenBytes").is_none(),
                "failed execution counted work without its complete Task receipt: {error}"
            );
            let target = super::query_lifecycle::await_token_scoped_marker(
                context,
                FAILED_TASK_FINAL_COUNTERS_HELD,
                std::slice::from_ref(&selected.token),
            )?;
            let log = context.handle().be_log_contents(target)?;
            let held = log
                .lines()
                .find(|line| {
                    line.contains(FAILED_TASK_FINAL_COUNTERS_HELD)
                        && line.split_ascii_whitespace().any(|field| {
                            field.strip_prefix("token=") == Some(selected.token.as_str())
                        })
                })
                .context("the selected backend lost its held receipt evidence")?;
            let stamp = ["execution_id=", "stage=", "task=", "backend=", "version="]
                .into_iter()
                .map(|key| {
                    held.split_ascii_whitespace()
                        .find(|field| field.starts_with(key))
                        .with_context(|| format!("held final counters marker omitted {key}"))
                })
                .collect::<Result<Vec<_>>>()?;
            let observed_here = |log: &str| {
                log.lines().any(|line| {
                    line.contains(TASK_FINAL_COUNTERS_OBSERVED)
                        && stamp.iter().all(|expected| {
                            line.split_ascii_whitespace()
                                .any(|field| field == *expected)
                        })
                })
            };
            ensure!(
                !observed_here(&context.handle().fe_log_contents()?),
                "the original statement accepted its Task receipt before the runner released it"
            );
            let task = MarkedTask::parse(held)?;
            let version = marker_value(held, "version=")?.parse::<u64>()?;
            let pending = require_detail_error(&details, &error)?;
            task.require_pending(&pending)?;
            context.action(format!(
                "received query {id} execution failure with held receipt {}",
                stamp.join(" ")
            ));
            if let Some(min_age) = history_min_age {
                for value in [410, 411] {
                    success(actor, &format!("SELECT {value}"))?;
                }
                let pending = require_detail_error(&details, &error)?;
                task.require_pending(&pending)?;
                ensure!(
                    pending["pruned"] == false && submitted.elapsed() < min_age,
                    "pending history compacted or reached its minimum age before release: {pending}"
                );
            }
            release_selected_faults(context, &selected.token, armed.drain(..))?;
            while !observed_here(&context.handle().fe_log_contents()?) {
                thread::sleep(
                    POLL.min(context.remaining("observe the same late Task receipt in FE")?),
                );
            }
            let snapshot = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &observation,
                    false,
                    selected.deadline,
                )?;
            ensure!(
                snapshot.execution_id.as_deref() == stamp[0].strip_prefix("execution_id="),
                "held receipt belongs to another execution: {snapshot:?}"
            );
            ensure!(
                matches!(
                    snapshot.failure_site,
                    Some(novarocks_cluster_harness::QueryLifecycleFailureSite::Task {
                        phase: novarocks_execution_types::TaskFailurePhase::Execution,
                        ..
                    })
                ),
                "the original conclusion did not come from Task execution: {snapshot:?}"
            );
            let detail = snapshot
                .failure_detail
                .context("original Task did not report failure detail")?;
            ensure!(
                error["error"]["message"] == format!("[query.execution.unexpected] {detail}"),
                "public error lost the original Task failure"
            );
            loop {
                context.remaining("observe late Task details at original infoUri")?;
                let late = require_detail_error(&details, &error)?;
                if let Some(min_age) = history_min_age {
                    ensure!(
                        submitted.elapsed() < min_age,
                        "pending history reached its minimum age before observing count-only pruning"
                    );
                    if late["pruned"] == true {
                        ensure!(
                            late["stages"]["outputStageId"].is_string()
                                && late["nova"].get("executions").is_none(),
                            "pruned pending history lost its output summary or retained Task details: {late}"
                        );
                        break;
                    }
                } else if let Some((_, task)) = task.find(&late)
                    && task["observation"]["state"] == "settled"
                {
                    ensure!(
                        task["exitCounters"]["version"] == version
                            && task["operatorSummaries"].is_array(),
                        "late original Task omitted its final counters or operator summaries: {task}"
                    );
                    break;
                }
                thread::sleep(POLL);
            }
            ensure!(
                actor.get(uri)?.body == page.body,
                "execution failure replay changed bytes"
            );
            context.action(format!(
                "retained query {id}'s original failure and replay after FE accepted {}",
                stamp.join(" ")
            ));
            return Ok(());
        }
    })();
    let releases = release_selected_faults(context, &selected.token, armed.drain(..));
    combine(finish_raw_registered(actor, cleanup_uri, result), releases)
}

pub(super) fn marker_value<'a>(marker: &'a str, key: &str) -> Result<&'a str> {
    marker
        .split_ascii_whitespace()
        .find_map(|field| field.strip_prefix(key))
        .with_context(|| format!("Task marker omitted {key}"))
}

pub(super) struct MarkedTask<'a> {
    execution: String,
    attempt: u64,
    stage: u64,
    task: u64,
    backend: &'a str,
}

impl<'a> MarkedTask<'a> {
    pub(super) fn parse(marker: &'a str) -> Result<Self> {
        let execution = marker_value(marker, "execution_id=")?;
        let pieces: Vec<_> = execution.split(':').collect();
        let [high, low, attempt] = pieces.as_slice() else {
            anyhow::bail!("invalid execution marker {execution}");
        };
        let execution =
            novarocks_execution_types::QueryId::new(high.parse()?, low.parse()?).to_string();
        Ok(Self {
            execution,
            attempt: attempt.parse()?,
            stage: marker_value(marker, "stage=")?.parse()?,
            task: marker_value(marker, "task=")?.parse()?,
            backend: marker_value(marker, "backend=")?,
        })
    }

    pub(super) fn find<'b>(&self, detail: &'b Value) -> Option<(&'b str, &'b Value)> {
        let execution = detail["nova"]["executions"]
            .as_array()?
            .iter()
            .find(|execution| execution["executionId"] == self.execution)?;
        let attempt = execution["attempts"]
            .as_array()?
            .iter()
            .find(|attempt| attempt["attemptId"] == self.attempt)?;
        let graph = if attempt["stagesRef"] == "/stages" {
            &detail["stages"]
        } else {
            &attempt["stages"]
        };
        let stage = graph["stages"]
            .as_array()?
            .iter()
            .find(|stage| stage["nova"]["stageId"] == self.stage)?;
        let task = stage["tasks"]
            .as_array()?
            .iter()
            .map(|task| &task["nova"])
            .find(|task| task["taskId"] == self.task && task["workerProcessId"] == self.backend)?;
        Some((stage["stageId"].as_str()?, task))
    }

    pub(super) fn require_pending(&self, detail: &Value) -> Result<()> {
        let (stage, task) = self
            .find(detail)
            .context("original Task is absent from details")?;
        ensure!(
            task["acceptance"] == "accepted"
                && matches!(
                    task["observation"]["state"].as_str(),
                    Some("pending" | "running")
                )
                && task["observation"]["missing"]
                    .as_array()
                    .is_some_and(|missing| {
                        missing.iter().any(|entry| {
                            entry["reason"] == "pending"
                                && entry["scope"]["executionId"] == self.execution
                                && entry["scope"]["attemptId"] == self.attempt
                                && entry["scope"]["stageId"] == stage
                                && entry["scope"]["taskId"] == self.task
                        })
                    })
                && task.get("exitCounters").is_none()
                && task.get("operatorSummaries").is_none(),
            "held Task did not expose an incomplete original receipt: {task}"
        );
        Ok(())
    }
}

pub(super) fn release_selected_faults(
    context: &mut ScenarioContext,
    token: &str,
    armed: impl IntoIterator<Item = (usize, &'static str)>,
) -> Result<()> {
    let mut result = Ok(());
    for (index, action) in armed {
        result = super::writer_statement_actor::combine(
            result,
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, action, token),
        );
    }
    result
}

const READER_LOG: &str = "reader-application-log/novarocks.INFO";

fn original_reader_retired(
    context: &ScenarioContext,
    execution: &str,
    backend: &str,
) -> Result<bool> {
    let path = context.scenario_root().join(READER_LOG);
    let log = match fs::read_to_string(path) {
        Ok(log) => log,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).context("read original Worker retirement evidence"),
    };
    let mut parts = execution.split(':');
    let high = format!("query_high={} ", parts.next().context("reader query high")?);
    let low = format!("query_low={} ", parts.next().context("reader query low")?);
    let attempt = format!("attempt={} ", parts.next().context("reader attempt")?);
    let worker = format!("backend={backend} ");
    Ok(log.lines().any(|line| {
        line.contains(novarocks_observation_markers::NODE_RESOURCES_RETIRED)
            && line.contains(&high)
            && line.contains(&low)
            && line.contains(&attempt)
            && line.contains(&worker)
    }))
}

fn same_worker_finished(context: &mut ScenarioContext, index: usize, process: &str) -> Result<()> {
    use super::task_creation::{
        RawBackendSession, RawCreate, ensure_accepted, observe_task_terminal_and_stopped,
        raw_create_identity,
    };
    use novarocks_proto::novarocks as proto;

    let next = RawBackendSession::establish(context, index)?;
    ensure!(
        next.backend.to_string() == process,
        "reader holder's worker changed"
    );
    let mut create = RawCreate::values(&next, 1);
    create.pipeline_dop = 1;
    ensure_accepted(&next, &create)?;
    observe_task_terminal_and_stopped(
        context,
        &next,
        &raw_create_identity(&create),
        proto::TaskState::Finished,
    )?;
    ensure!(
        next.release(context)? == proto::TaskOperationOutcome::Accepted,
        "fresh same-worker NodeExecution did not release"
    );
    Ok(())
}

fn original_reader_close_details(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: &SelectedStatement,
) -> Result<()> {
    use super::writer_statement_actor::combine;

    // Independent committed files give the scan Tasks separate work on the live BEs.
    for (start, end) in [(101, 200), (201, 300), (301, 400)] {
        success(
            actor,
            &format!(
                "INSERT INTO trc1_catalog.first.items SELECT CAST(sequential_number AS INT) FROM TABLE(sequence({start}, {end}))"
            ),
        )?;
    }
    let control = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("trino-reader-close-control"),
    )?;
    let baseline = context.detached_work("reader-close-before")?;
    let roles = context.recheck_live_process_launch_identities()?;
    let timeout = context.remaining("original reader coordinator")?;
    let coordinator = context
        .handle()
        .coordinator_identity(timeout)?
        .1
        .to_string();
    let post = actor.submit(READER_CLOSE_SQL)?;
    let details = actor.bind_query_details(&post)?;
    let mut cleanup_uri = post.next_uri()?;
    let mut armed = selected.faults.clone();
    let result = (|| -> Result<()> {
        post.assert_success()?;
        selected.arm_client_query(context, details.id(), READER_CLOSE_SQL)?;
        let page = actor.get(
            cleanup_uri
                .as_deref()
                .context("scan omitted its first GET")?,
        )?;
        page.assert_success()?;
        cleanup_uri = page.next_uri()?;
        ensure!(
            cleanup_uri.is_some(),
            "scan ended before its original reader close"
        );

        let backend = super::query_lifecycle::await_token_scoped_marker(
            context,
            CONNECTOR_READER_CLOSE_HELD,
            std::slice::from_ref(&selected.token),
        )?;
        let log = context.handle().be_log_contents(backend)?;
        let held = log
            .lines()
            .find(|line| {
                line.contains(CONNECTOR_READER_CLOSE_HELD)
                    && marker_value(line, "token=").is_ok_and(|token| token == selected.token)
            })
            .context("original connector reader close marker is absent")?;
        let task = MarkedTask::parse(held)?;
        let binding = context
            .handle()
            .selected_execution_observation_binding(
                backend,
                ObservationAction::NodeExecutionLifecycle.as_str(),
                &selected.token,
                Some(task.attempt),
            )?
            .context("missing original reader NodeExecution observation binding")?;
        ensure!(
            binding.process()?.to_string() == task.backend
                && binding.execution()?.query_id().to_string() == task.execution,
            "reader NodeExecution observation names a different Task owner"
        );
        let node: u64 = marker_value(held, "plan_node=")?.parse()?;
        let split: u64 = marker_value(held, "split_sequence=")?.parse()?;
        ensure!(
            task.backend == context.handle().worker_process_id(backend)?.to_string(),
            "reader close marker referred to a different process"
        );
        for &(index, action) in &selected.faults {
            if index != backend {
                context.handle().end_selected_query_lifecycle_fault(
                    index,
                    action,
                    &selected.token,
                )?;
                armed.retain(|(candidate, _)| *candidate != index);
            }
        }
        loop {
            context
                .remaining("observe an exited scan Task while a sibling reader close is held")?;
            let live = require_detail_state(&details, "RUNNING")?;
            task.require_pending(&live)?;
            if query_detail_tasks(&live).any(|sibling| {
                sibling["workerProcessId"] != task.backend
                    && sibling["acceptance"] == "accepted"
                    && sibling["exitCounters"]["version"].as_u64().is_some()
                    && sibling["operatorSummaries"]
                        .as_array()
                        .is_some_and(|operators| {
                            operators.iter().any(|operator| {
                                operator["operatorKind"] == "scan"
                                    && operator["metrics"]["readerCloses"]
                                        .as_u64()
                                        .is_some_and(|count| count > 0)
                            })
                        })
            }) {
                break;
            }
            thread::sleep(POLL);
        }
        context.action(format!(
            "observed an exited scan Task at {} while the original BE[{backend}] reader close remained held",
            details.id()
        ));
        success(
            &control,
            &format!(
                "CALL system.runtime.kill_query(query_id => '{}', message => 'original reader close held')",
                details.id()
            ),
        )?;
        let (terminal_uri, terminal_page, error) = loop {
            context.remaining("await the original scan failure before reader close")?;
            let uri = cleanup_uri
                .as_ref()
                .context("scan omitted its terminal page")?;
            let page = actor.get(uri)?;
            if let Some(next) = page.next_uri()? {
                page.assert_success()?;
                cleanup_uri = Some(next);
            } else {
                let error = require_error(&page, (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"))?;
                break (uri.clone(), page, error);
            }
        };
        ensure!(
            error["id"] == details.id(),
            "held scan returned a different statement's terminal page"
        );
        let pending = require_detail_error(&details, &error)?;
        task.require_pending(&pending)?;
        context.action(format!(
            "observed failed query {} before closing BE[{backend}] Task {} scan node {node} split {split}",
            details.id(),
            task.task
        ));
        let execution = marker_value(held, "execution_id=")?;
        context.wait_detached_work("reader-close-held", &baseline, Some(backend), "task", 1, 1)?;
        same_worker_finished(context, backend, task.backend)?;
        task.require_pending(&require_detail_error(&details, &error)?)?;
        context.wait_detached_work(
            "reader-close-sibling-finished",
            &baseline,
            Some(backend),
            "task",
            1,
            1,
        )?;
        ensure!(
            context
                .handle()
                .i4_node_execution_records(backend, &selected.token, task.attempt)?
                .iter()
                .all(Option::is_none)
                && !original_reader_retired(context, execution, task.backend)?,
            "held reader produced early NodeExecution convergence or retirement"
        );
        context.action(format!("only the held Task detached on BE[{backend}], which finished and released a fresh Task before the held reader exited"));
        release_selected_faults(context, &selected.token, armed.drain(..))?;
        loop {
            context.remaining("observe original reader counters after close release")?;
            let late = require_detail_error(&details, &error)?;
            if let Some((_, task)) = task.find(&late)
                && task["observation"]["state"] == "settled"
            {
                let scan = task["operatorSummaries"]
                    .as_array()
                    .and_then(|operators| {
                        operators.iter().find(|operator| {
                            operator["operatorKind"] == "scan" && operator["planNodeId"] == node
                        })
                    })
                    .context("actual Task exit omitted the original held scan node")?;
                let opens = scan["metrics"]["readerOpens"].as_u64();
                let closes = scan["metrics"]["readerCloses"].as_u64();
                ensure!(
                    task["exitCounters"]["version"].as_u64().is_some()
                        && opens.is_some_and(|count| count > 0)
                        && closes == opens,
                    "reader close release did not settle original reader counters: {scan}"
                );
                break;
            }
            thread::sleep(POLL);
        }
        loop {
            context.remaining("wait for original abort receipt and physical retirement")?;
            let [expired, completed] = context.handle().i4_node_execution_records(
                backend,
                &selected.token,
                task.attempt,
            )?;
            ensure!(
                expired.is_none(),
                "held reader lost its original abort to abandonment"
            );
            if let Some(line) = completed {
                ensure!(
                    line.split_ascii_whitespace().next()
                        == Some(NODE_EXECUTION_TERMINATION_COMPLETED)
                        && marker_value(&line, "execution_id=")? == execution
                        && marker_value(&line, "backend=")? == task.backend
                        && marker_value(&line, "coordinator=")? == coordinator
                        && marker_value(&line, "cause=")? == "QUERY_FAILED"
                        && marker_value(&line, "close_epoch=")?.parse::<u64>()? > 0,
                    "reader close did not publish the original Abort receipt"
                );
                if original_reader_retired(context, execution, task.backend)? {
                    fs::write(
                        context.scenario_root().join("reader-abort-receipt.txt"),
                        line,
                    )?;
                    break;
                }
            }
            thread::sleep(POLL);
        }
        context.wait_detached_work(
            "reader-close-retired",
            &baseline,
            Some(backend),
            "task",
            0,
            1,
        )?;
        ensure!(
            context.recheck_live_process_launch_identities()? == roles,
            "reader recovery replaced a role process"
        );
        let replay = actor.get(&terminal_uri)?;
        ensure!(
            replay.status == terminal_page.status && replay.body == terminal_page.body,
            "reader close changed the original terminal page"
        );
        context.action(format!(
            "read final reader opens and closes for query {} after releasing the exact BE reader and replayed the original failure",
            details.id()
        ));
        Ok(())
    })();
    let released = release_selected_faults(context, &selected.token, armed.drain(..));
    combine(finish_raw_registered(actor, cleanup_uri, result), released)
}

fn lose_running_backend(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: &SelectedStatement,
) -> Result<()> {
    use super::execution_failure_streaming::{TARGET, await_original_visible_page};
    use super::writer_statement_actor::combine;

    let post = actor.submit(TARGET)?;
    let details = actor.bind_query_details(&post)?;
    let mut cleanup_uri = post.next_uri()?;
    let mut lost = None;
    let result = (|| -> Result<(Value, String)> {
        let original = post.assert_success()?;
        let id = original["id"]
            .as_str()
            .context("backend-loss POST omitted query identity")?;
        let _observation = selected.arm_client_query(context, id, TARGET)?;
        let first = cleanup_uri
            .clone()
            .context("backend-loss POST omitted its first GET")?;
        let (_, next) = await_original_visible_page(actor, id, first)?;
        cleanup_uri = Some(next);
        let target = await_selected_task_marker(context, selected, TASK_PREPARED_CLIENT_ROOT)?;
        let before = context.handle().worker_process_id(target)?;
        lost = Some((target, before));
        // The original visible-prefix action still holds the next root read.
        // The selected process exits before a later Task reply can arrive.
        context.handle().kill_be(target)?;
        loop {
            let uri = cleanup_uri
                .as_ref()
                .context("backend-loss query lost its continuation")?;
            let page = actor.get(uri)?;
            ensure!(
                page.status == 200,
                "backend-loss query returned HTTP {}",
                page.status
            );
            let body = page.json()?;
            ensure!(
                body["id"] == id,
                "backend loss changed the original client query id"
            );
            if let Some(next) = page.next_uri()? {
                cleanup_uri = Some(next);
                continue;
            }
            ensure!(
                body["error"]["errorName"] == "REMOTE_HOST_GONE"
                    && body["stats"].get("totalSplits").is_none(),
                "lost Task was treated as fully measured, successful or another failure: {body}"
            );
            ensure!(
                actor.get(uri)?.body == page.body,
                "backend-loss replay changed bytes"
            );
            context.action(format!(
                "retained query {id} failure with missing final counters after BE[{target}] exit"
            ));
            return Ok((body, before.to_string()));
        }
    })();
    let mut cleanup = Ok(());
    for &(index, action) in &selected.faults {
        if !lost.is_some_and(|(target, _)| index == target) {
            cleanup = combine(
                cleanup,
                context
                    .handle()
                    .end_selected_query_lifecycle_fault(index, action, &selected.token),
            );
        }
    }
    if let Some((target, before)) = lost {
        let deadline = context.deadline();
        let restored = context
            .handle()
            .restart_be_until(target, deadline)
            .and_then(|()| {
                ensure!(
                    context.handle().worker_process_id(target)? != before,
                    "replacement reused the lost BE identity"
                );
                Ok(())
            });
        cleanup = combine(cleanup, restored);
    }
    let (body, original_process) =
        combine(finish_raw_registered(actor, cleanup_uri, result), cleanup)?;
    loop {
        context.remaining("observe the original lost Task in details")?;
        let detail = require_detail_error(&details, &body)?;
        if query_detail_tasks(&detail).any(|task| {
            task["workerProcessId"] == original_process
                && task["acceptance"] == "accepted"
                && task["observation"]["state"] == "settled"
                && task.get("operatorSummaries").is_none()
                && task["observation"]["missing"]
                    .as_array()
                    .is_some_and(|missing| {
                        missing.iter().any(|entry| {
                            entry["reason"] == "lost" && entry["scope"]["taskId"] == task["taskId"]
                        })
                    })
        }) {
            break;
        }
        thread::sleep(POLL);
    }
    context.action(format!(
        "observed a typed lost Task for query {} from original BE process {original_process}",
        details.id()
    ));
    Ok(())
}

fn await_terminal_count(context: &mut ScenarioContext, expected: u64) -> Result<()> {
    loop {
        let budget = context
            .remaining("observe original terminal delivery")?
            .min(Duration::from_secs(2));
        let response = context
            .handle()
            .coordinator_management_get("/novarocks/v1/cluster", budget)?;
        ensure!(
            response.status == 200,
            "cluster observation returned {}",
            response.status
        );
        let state: Value = serde_json::from_str(&response.body)?;
        ensure!(
            state["schema_version"] == 8,
            "unexpected coordinator schema"
        );
        let workload = &state["workload"];
        let governance = &workload["governance"];
        let pending = governance["pending_terminal_deliveries"]
            .as_u64()
            .context("missing pending terminal count")?;
        let mut settled = true;
        for field in [
            &workload["active"]["statement"],
            &governance["admitted_queries"],
            &governance["queued_queries"],
            &governance["active_executions"],
            &governance["remote_tracking"]["active"],
        ] {
            settled &= field
                .as_u64()
                .context("missing statement or execution count")?
                == 0;
        }
        if settled && pending == expected {
            return Ok(());
        }
        thread::sleep(POLL);
    }
}

fn insert_to_count(actor: &TrinoClient) -> Result<(String, String)> {
    let mut page = actor.submit("INSERT INTO trc1_catalog.first.delivery VALUES (37)")?;
    let id = page.assert_success()?["id"]
        .as_str()
        .context("missing INSERT identity")?
        .to_owned();
    loop {
        let value = page.assert_success()?;
        ensure!(value["id"] == id, "INSERT identity changed");
        let next = page
            .next_uri()?
            .context("INSERT ended without a count acknowledgement URI")?;
        if let Some(data) = value.get("data") {
            ensure!(
                *data == json!([[1]])
                    && value["updateType"] == "INSERT"
                    && value["updateCount"] == 1,
                "incorrect INSERT count: {value}"
            );
            return Ok((id, next));
        }
        ensure!(
            value.get("updateCount").is_none(),
            "premature INSERT count: {value}"
        );
        page = actor.get(&next)?;
    }
}

fn check_insert_terminal(page: &RawResponse, id: &str) -> Result<()> {
    let value = page.assert_success()?;
    ensure!(
        value["id"] == id
            && page.next_uri()?.is_none()
            && value["stats"]["state"] == "FINISHED"
            && value["updateCount"] == 1
            && value["updateType"] == "INSERT"
            && value.get("data").is_none(),
        "not the original INSERT terminal: {value}"
    );
    Ok(())
}

fn finish_insert(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    id: &str,
    uri: &str,
    drain_only: bool,
) -> Result<()> {
    // The second statement needs the single permit and reads the committed row
    // before the client acknowledges the count page.
    let (_, rows) = result_rows_and_columns(actor, "SELECT id FROM trc1_catalog.first.delivery")?;
    ensure!(
        rows == [json!([37])],
        "unexpected committed INSERT rows: {rows:?}"
    );
    await_terminal_count(context, 1)?;
    if drain_only {
        let signal = Instant::now();
        context.handle().begin_fe_drain()?;
        super::coordinator_lifecycle::wait_for_drain_observation(context)?;
        let draining = signal.elapsed();
        require_no_be_work(&require_error(
            &actor.submit("SELECT 1")?,
            (65545, "SERVER_SHUTTING_DOWN", "INTERNAL_ERROR"),
        )?)?;
        await_terminal_count(context, 1)?;
        let requested = signal.elapsed();
        check_insert_terminal(&actor.get(uri)?, id)?;
        let received = signal.elapsed();
        // The signal precedes the drain cut. Process exit bounds cleanup from above.
        let deadline = context.deadline().min(signal + COUNT_DRAIN);
        context.handle().wait_fe_exit_until(deadline)?;
        let exited = signal.elapsed();
        ensure!(
            exited < COUNT_DRAIN,
            "first terminal delivery did not end drain early"
        );
        context.action(format!("INSERT {id} reached Draining at {draining:?} after SIGTERM, delivered its terminal GET at {requested:?}..{received:?} and exited by {exited:?} within {COUNT_DRAIN:?}"));
    } else {
        let barrier = std::sync::Barrier::new(2);
        let get = || {
            barrier.wait();
            actor.get(uri)
        };
        let (first, second) = thread::scope(|scope| -> Result<_> {
            let other = scope.spawn(get);
            let first = get();
            let second = other
                .join()
                .map_err(|_| anyhow::anyhow!("concurrent terminal GET panicked"))?;
            Ok((first?, second?))
        })?;
        check_insert_terminal(&first, id)?;
        check_insert_terminal(&second, id)?;
        await_terminal_count(context, 0)?;
        let replay = actor.get(uri)?;
        check_insert_terminal(&replay, id)?;
        ensure!(
            first.body == second.body && first.body == replay.body,
            "INSERT terminal bytes changed on replay"
        );
        await_terminal_count(context, 0)?;
    }
    Ok(())
}

impl TrinoProtocol {
    fn verify_insert_delivery(
        &self,
        context: &mut ScenarioContext,
        actor: &TrinoClient,
        drain_only: bool,
    ) -> Result<()> {
        let warehouse = super::connector::create_warehouse(context, "terminal-delivery")?;
        let attach = super::connector::local_rest_catalog_sql("trc1_catalog", &warehouse);
        *self
            .resource
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino warehouse cleanup lock poisoned"))? =
            Some(warehouse);
        success(actor, &attach)?;
        success(actor, "CREATE SCHEMA trc1_catalog.first")?;
        success(actor, "CREATE TABLE trc1_catalog.first.delivery (id INT)")?;
        let outcome = (|| -> Result<()> {
            let (id, uri) = insert_to_count(actor)?;
            if let Err(error) = finish_insert(context, actor, &id, &uri, drain_only) {
                let _ = actor.delete(&uri);
                return Err(error);
            }
            if drain_only {
                let deadline = context.deadline();
                context.handle().restart_fe_until(deadline)?;
                success(actor, &attach)?;
            }
            let (_, rows) =
                result_rows_and_columns(actor, "SELECT id FROM trc1_catalog.first.delivery")?;
            ensure!(
                rows == [json!([37])],
                "original INSERT did not leave exactly one row: {rows:?}"
            );
            Ok(())
        })();
        let dropped = success(actor, "DROP TABLE IF EXISTS trc1_catalog.first.delivery");
        match (outcome, dropped) {
            (Err(error), Err(cleanup)) => {
                anyhow::bail!("{error:#}. Table cleanup failed: {cleanup:#}")
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
            (Ok(()), Ok(_)) => Ok(()),
        }
    }
}

pub(super) fn drain(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    let post = actor.submit("SELECT sleep(5)")?;
    let details = actor.bind_query_details(&post)?;
    let running = actor.get(&post.next_uri()?.context("POST omitted initial URI")?)?;
    let mut uri = running
        .next_uri()?
        .context("drain input ended before drain")?;
    ensure!(
        observation(context, "drain-running")?.active == 1,
        "drain input did not enter execution"
    );
    require_original_statement_held(context, "drain-running")?;
    await_running(&details)?;
    let detail = require_detail_state(&details, "RUNNING")?;
    ensure!(
        detail["queryStats"]["executionStartTime"].is_string()
            && detail["queryStats"].get("endTime").is_none(),
        "running details lost execution timing: {detail}"
    );
    context.handle().begin_fe_drain()?;
    loop {
        context.remaining("observe Trino FE drain")?;
        let state = context
            .handle()
            .coordinator_local_get("/readyz", Duration::from_secs(1))?;
        if state.status == 503 {
            break;
        }
        thread::sleep(POLL);
    }
    let refusal = actor.submit("SELECT 1")?;
    require_no_be_work(&require_error(
        &refusal,
        (65545, "SERVER_SHUTTING_DOWN", "INTERNAL_ERROR"),
    )?)?;
    let refused_details = actor.bind_query_details(&refusal)?;
    ensure!(
        refused_details.read(None)?.status == 410,
        "drain refusal unexpectedly registered query details"
    );
    loop {
        let page = actor.get(&uri)?;
        let value = page.assert_success()?;
        if let Some(next) = page.next_uri()? {
            uri = next;
        } else {
            ensure!(
                value["stats"]["state"] == "FINISHED",
                "pre-drain query failed: {value}"
            );
            break;
        }
    }
    let deadline = context.deadline();
    context.handle().wait_fe_exit_until(deadline)?;
    context.action("rejected new Trino POST during drain, finished admitted query, and observed successful actual FE exit");
    Ok(())
}
fn refusals(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    for estimate in [
        "CPU_TIME=bad-unit",
        "CPU_TIME=1s,cpu_time=2s",
        "PEAK_MEMORY=9EB",
        "EXECUTION_TIME=1e20s",
        "CPU_TIME=%zz,CPU_TIME=1s",
    ] {
        let response = actor
            .with_session(&[("x-trino-resource-estimate", estimate)])
            .submit("SELECT 1")?;
        ensure!(
            response.status == 400,
            "invalid estimate reached query registration"
        );
        let body = String::from_utf8_lossy(&response.body);
        ensure!(
            body.starts_with("Invalid X-Trino-Resource-Estimate ") && !body.contains(estimate),
            "expected a redacted estimate error"
        );
    }
    success(
        &actor.with_session(&[(
            "x-trino-resource-estimate",
            "CPU_TIME=bad,CPU_TIME=1%73,cpu_time=1000ms,PEAK_MEMORY=0B",
        )]),
        "SELECT 1",
    )?;
    let invalid_property = (14, "INVALID_SESSION_PROPERTY", "USER_ERROR");
    for header in [
        "query_priority=bad",
        "query_priority=2147483648",
        "query_priority=-2147483649",
    ] {
        let failed = failed_query(
            &actor.with_session(&[("x-trino-session", header)]),
            "SELECT 1",
            invalid_property,
        )?;
        require_no_be_work(&failed)?;
    }
    for sql in [
        "SET SESSION query_priority = 2147483648",
        "WITH SESSION query_priority = -2147483649 SELECT 1",
    ] {
        failed_query(actor, sql, invalid_property)?;
    }
    context.action("checked pre-registration estimate errors and signed priority decoding");
    let submit = format!("{}/v1/statement", actor.base());
    let submitted = actor.request(
        Method::POST,
        &submit,
        Some("SELECT current_user"),
        &[("host", "sql.example"), ("x-trino-user", "alternate")],
    )?;
    let value = submitted.assert_success()?;
    ensure!(
        value["infoUri"]
            .as_str()
            .is_some_and(|uri| uri.starts_with("http://sql.example/v1/query/")),
        "public Host was not retained"
    );
    let uri = reqwest::Url::parse(&submitted.next_uri()?.context("missing initial page")?)?;
    ensure!(uri.host_str() == Some("sql.example"));
    let local = format!("{}{}", actor.base(), uri.path());
    ensure!(actor.request(Method::DELETE, &local, None, &[])?.status == 204);
    ensure!(
        actor
            .request(
                Method::POST,
                &submit,
                Some("SELECT 1"),
                &[("host", "invalid@host")]
            )?
            .status
            == 400
    );
    ensure!(
        actor
            .request(Method::HEAD, &submit, None, &[("x-trino-user", "")])?
            .status
            == 401
    );
    for (name, value) in [
        ("x-trino-transaction-id", "123"),
        ("x-trino-role", "system=ALL"),
        ("x-trino-path", "catalog.schema"),
    ] {
        failed_query(
            &actor.with_session(&[(name, value)]),
            "SELECT 1",
            (13, "NOT_SUPPORTED", "USER_ERROR"),
        )?;
    }
    ensure!(
        actor
            .with_session(&[("x-trino-extra-credential", "key=value")])
            .submit("SELECT 1")?
            .status
            == 400,
        "cleartext extra credentials reached statement registration"
    );
    let invalid = actor
        .with_session(&[("x-trino-prepared-statement", "p=SELECT+%29")])
        .submit("SELECT 1")?;
    ensure!(
        invalid.status == 400,
        "invalid prepared definition reached statement registration"
    );
    let wrong_arity = failed_query(
        actor,
        "EXECUTE IMMEDIATE 'SELECT ?, ?' USING 1",
        (80, "INVALID_PARAMETER_USAGE", "USER_ERROR"),
    )?;
    require_no_be_work(&wrong_arity)?;
    ensure!(
        wrong_arity["error"]["errorLocation"].is_object(),
        "prepared arity diagnostic lost its source"
    );
    let pages = actor.execute("SELECT CAST(1 AS mystery) AS wide_value")?;
    let error = require_error(terminal(&pages)?, (58, "TYPE_MISMATCH", "USER_ERROR"))?;
    let details = actor.bind_query_details(pages.first().context("missing original POST")?)?;
    let detail = require_detail_error(&details, &error)?;
    ensure!(
        detail["nova"]["nodes"] == 0 && detail.get("stages").is_none(),
        "analysis failure unexpectedly recorded BE work: {detail}"
    );
    ensure!(
        actor
            .request(
                Method::GET,
                details.uri(),
                None,
                &[("x-trino-user", "wrong-user")]
            )?
            .status
            == 200,
        "default query visibility did not allow a different identified user"
    );
    ensure!(
        actor
            .get(&format!(
                "{}/v1/query/20000101_000000_00000_aaaaa",
                actor.base()
            ))?
            .status
            == 410,
        "a never registered query ID did not return HTTP 410"
    );
    ensure!(
        error["error"]["message"]
            .as_str()
            .context("missing refusal message")?
            .contains("Unknown type: mystery"),
        "unknown type error omitted the original type name"
    );
    ensure!(
        error["error"]["errorLocation"]["lineNumber"] == 1
            && error["error"]["errorLocation"]["columnNumber"] == 18,
        "unknown type error omitted the original declaration location"
    );
    context.action("verified public Host, self-reported user, malformed Host and anonymous HEAD refusals, unsupported feature errors and the unknown type diagnostic");

    temporal_result_capabilities(actor)?;
    context.action("verified independently negotiated temporal metadata, signed interval keys, and terminal legacy MAP collision refusal");
    Ok(())
}

fn temporal_result_capabilities(actor: &TrinoClient) -> Result<()> {
    let exact = actor.with_session(&[
        ("x-trino-time-zone", "UTC"),
        (
            "x-trino-client-capabilities",
            "PARAMETRIC_DATETIME,PARAMETRIC_INTERVAL",
        ),
    ]);
    let legacy = actor.with_session(&[
        ("x-trino-time-zone", "UTC"),
        ("x-trino-client-capabilities", ""),
    ]);
    let datetimes = actor.with_session(&[
        ("x-trino-time-zone", "UTC"),
        ("x-trino-client-capabilities", "PARAMETRIC_DATETIME"),
    ]);
    let intervals = actor.with_session(&[
        ("x-trino-time-zone", "UTC"),
        ("x-trino-client-capabilities", "PARAMETRIC_INTERVAL"),
    ]);
    // These assertions use the two independent Trino 484 capability projections.
    let scalar_sql = "SELECT ARRAY[TIMESTAMP '2024-01-01 00:00:00.123456 America/New_York'] AS zoned, TIME '12:00:00.123456 +05:30' AS clock, INTERVAL '1 00:00:00.123' DAY TO SECOND AS elapsed";
    for (client, exact_datetime, exact_interval) in [
        (&legacy, false, false),
        (&exact, true, true),
        (&datetimes, true, false),
        (&intervals, false, true),
    ] {
        let datetime_args = if exact_datetime {
            json!([{"kind":"LONG","value":6}])
        } else {
            json!([])
        };
        let interval_args = if exact_interval {
            json!([
                {"kind":"LONG","value":2}, {"kind":"LONG","value":5},
                {"kind":"LONG","value":1}, {"kind":"LONG","value":6},
            ])
        } else {
            json!([])
        };
        let timestamp = if exact_datetime {
            "timestamp(6) with time zone"
        } else {
            "timestamp with time zone"
        };
        let time = if exact_datetime {
            "time(6) with time zone"
        } else {
            "time with time zone"
        };
        let interval = if exact_interval {
            "INTERVAL DAY(1) TO SECOND(6)"
        } else {
            "interval day to second"
        };
        let expected_columns = json!([
            {"name":"zoned", "type":format!("array({timestamp})"), "typeSignature": {
                "rawType":"array", "arguments":[{"kind":"TYPE","value":{
                    "rawType":"timestamp with time zone","arguments":datetime_args
                }}]
            }},
            {"name":"clock", "type":time, "typeSignature": {
                "rawType":"time with time zone", "arguments":datetime_args
            }},
            {"name":"elapsed", "type":interval, "typeSignature": {
                "rawType":"interval day to second", "arguments":interval_args
            }}
        ]);
        let datetime_fraction = if exact_datetime { "123456" } else { "123" };
        let interval_fraction = if exact_interval { "123000" } else { "123" };
        let expected_row = json!([
            [format!(
                "2024-01-01 00:00:00.{datetime_fraction} America/New_York"
            )],
            format!("12:00:00.{datetime_fraction}+05:30"),
            format!("1 00:00:00.{interval_fraction}"),
        ]);
        let (columns, rows) = result_rows_and_columns(client, scalar_sql)?;
        ensure!(
            columns == expected_columns,
            "unexpected temporal column signatures: {columns}"
        );
        ensure!(
            rows == [expected_row],
            "unexpected temporal result: {rows:?}"
        );
    }

    // The installed MAP_AGG produces the same typed keys and values as the
    // reference MAP constructor. Nest this result to exercise recursion and
    // make sure the containing array never publishes a partially rendered row.
    let collision_sql = "SELECT ARRAY[MAP_AGG(k, v)] AS times FROM (VALUES (INTERVAL '0.0001' SECOND, 1), (INTERVAL '0.0002' SECOND, 2)) AS inputs(k, v)";
    let exact_map_signature = json!({
        "rawType":"map", "arguments":[
            {"kind":"TYPE", "value":{"rawType":"interval day to second", "arguments":[
                {"kind":"LONG","value":5},{"kind":"LONG","value":5},
                {"kind":"LONG","value":1},{"kind":"LONG","value":4}
            ]}},
            {"kind":"TYPE", "value":{"rawType":"integer","arguments":[]}}
        ]
    });
    let (columns, exact_rows) = result_rows_and_columns(&exact, collision_sql)?;
    ensure!(
        columns
            == json!([{
                "name":"times", "type":"array(map(INTERVAL SECOND(1, 4), integer))", "typeSignature":{
                    "rawType":"array","arguments":[{"kind":"TYPE","value":exact_map_signature}]
                }
            }])
    );
    ensure!(exact_rows == [json!([[{"0 00:00:00.0001":1,"0 00:00:00.0002":2}]])]);
    let pages = legacy.execute(collision_sql)?;
    let error = require_error(terminal(&pages)?, (13, "NOT_SUPPORTED", "USER_ERROR"))?;
    ensure!(
        error["error"]["message"]
            == "Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL"
    );
    for page in pages {
        ensure!(
            page.json()?.get("data").is_none(),
            "colliding keys leaked a row"
        );
    }

    let signed_sql = "SELECT MAP_AGG(k, v) AS times FROM (VALUES (INTERVAL '-0.0006' SECOND, 1), (INTERVAL '0.0005' SECOND, 2)) AS inputs(k, v)";
    let (columns, exact_rows) = result_rows_and_columns(&exact, signed_sql)?;
    ensure!(
        columns
            == json!([{
                "name":"times", "type":"map(INTERVAL SECOND(1, 4), integer)", "typeSignature":exact_map_signature
            }])
    );
    let (_, legacy_rows) = result_rows_and_columns(&legacy, signed_sql)?;
    ensure!(exact_rows == [json!([{"-0 00:00:00.0006":1,"0 00:00:00.0005":2}])]);
    ensure!(legacy_rows == [json!([{"-0 00:00:00.001":1,"0 00:00:00.001":2}])]);
    Ok(())
}

fn result_rows_and_columns(client: &TrinoClient, sql: &str) -> Result<(Value, Vec<Value>)> {
    let pages = success(client, sql)?;
    let mut columns = None;
    let mut rows = Vec::new();
    for page in pages {
        let mut value = page.json()?;
        if let Some(metadata) = value.get_mut("columns") {
            if let Some(previous) = &columns {
                ensure!(
                    previous == metadata,
                    "column signatures changed while paging"
                );
            } else {
                columns = Some(metadata.take());
            }
        }
        if let Some(data) = value.get_mut("data").and_then(Value::as_array_mut) {
            rows.append(data);
        }
    }
    Ok((columns.context("missing temporal columns")?, rows))
}

fn row_budget(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    let before = observation(context, "row-budget-before")?;
    let fields = ('a'..='g')
        .map(|letter| format!("rpad('', 1048576, '{letter}') AS field_{letter}"))
        .collect::<Vec<_>>()
        .join(", ");
    let (columns, rows) = result_rows_and_columns(actor, &format!("SELECT {fields}"))?;
    ensure!(rows.len() == 1, "seven-field row was split or lost");
    let row = rows[0].as_array().context("missing oversized row")?;
    ensure!(row.len() == 7, "unexpected number of fields");
    for (index, expected) in (b'a'..=b'g').enumerate() {
        ensure!(
            columns[index]["name"] == format!("field_{}", char::from(expected))
                && row[index].as_str().is_some_and(
                    |text| text.len() == 1048576 && text.bytes().all(|b| b == expected)
                ),
            "oversized field {index} changed"
        );
    }
    let after = await_observation(context, "row-budget-after", |snapshot| snapshot.active == 0)?;
    ensure!(
        after.complete == before.complete + 1 && after.failed == before.failed,
        "oversized row did not complete exactly once"
    );
    context
        .action("validated all seven independent 1 MiB fields and the original success settlement");
    Ok(())
}
fn update_types(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    for (sql, expected) in [
        (
            "CREATE TABLE trc1_catalog.first.update_type (id INT)",
            "CREATE TABLE",
        ),
        ("DROP TABLE trc1_catalog.first.update_type", "DROP TABLE"),
        ("SET SESSION query_max_run_time = '60s'", "SET SESSION"),
    ] {
        assert_raw_completion(actor, sql, expected, RawCompletionExpectation::Empty)?;
    }
    context.action("verified DDL and SET updateType names with no row columns");
    Ok(())
}

/// Independent scenario expectations, never derived from a returned counter,
/// SQL text, writer metric or adapter type. CTAS's explicit original fixture
/// calls this same raw oracle with its own finite source-row formula.
#[derive(Clone, Copy)]
pub(in crate::scenarios) enum RawCompletionExpectation {
    Empty,
    Counted(u64),
    NoCount,
    OptimizeMetrics([u64; 3]),
}

pub(in crate::scenarios) fn assert_raw_completion(
    actor: &TrinoClient,
    sql: &str,
    update_type: &str,
    expected: RawCompletionExpectation,
) -> Result<String> {
    raw_completion(actor, actor.submit(sql)?, update_type, expected).map(|(id, _)| id)
}

fn raw_completion(
    actor: &TrinoClient,
    post: RawResponse,
    update_type: &str,
    expected: RawCompletionExpectation,
) -> Result<(String, Value)> {
    let mut cleanup_uri = post.next_uri().ok().flatten();
    let phase = (|| -> Result<(String, Value)> {
        let initial = post.assert_success()?;
        let query_id = initial["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("POST omitted query identity")?
            .to_owned();
        ensure!(
            initial["stats"]["state"] == "QUEUED",
            "POST did not register a queued query"
        );
        for field in ["updateType", "columns", "data", "updateCount"] {
            ensure!(
                initial.get(field).is_none(),
                "pre-admission POST exposed {field}"
            );
        }
        let mut uri = post
            .next_uri()?
            .context("POST omitted original continuation")?;
        let columns = match expected {
            RawCompletionExpectation::Empty => json!([]),
            RawCompletionExpectation::OptimizeMetrics(_) => json!([
                {"name":"metric_name","type":"varchar","typeSignature":{"rawType":"varchar","arguments":[{"kind":"LONG","value":2147483647}]}},
                {"name":"metric_value","type":"bigint","typeSignature":{"rawType":"bigint","arguments":[]}},
            ]),
            RawCompletionExpectation::Counted(_) | RawCompletionExpectation::NoCount => {
                json!([{"name":"rows","type":"bigint","typeSignature":{"rawType":"bigint","arguments":[]}}])
            }
        };
        let mut admitted = false;
        let mut data_seen = false;
        let mut metrics_seen = 0usize;
        loop {
            // Only this current page and its same-token replay are in memory;
            // no complete-query Vec<RawResponse> is retained by this oracle.
            let page = actor.get(&uri)?;
            cleanup_uri = Some(uri.clone());
            let value = page.assert_success()?;
            ensure!(
                value["id"].as_str() == Some(query_id.as_str()),
                "completion query identity changed"
            );
            let replay = actor.get(&uri)?;
            ensure!(
                page.status == replay.status
                    && page.body == replay.body
                    && page.semantic_headers() == replay.semantic_headers(),
                "completion same-token replay changed bytes or repeated headers"
            );
            let next = page.next_uri()?;
            // The wire cannot expose the internal admission timestamp. Before
            // its first visible metadata only the entirely absent shape is
            // legal; adapter gated tests prove immediate actual-admission
            // publication. Once visible, both static fields must persist.
            let any_completion_field = ["updateType", "columns", "data", "updateCount"]
                .iter()
                .any(|name| value.get(*name).is_some());
            if !admitted && !any_completion_field {
                ensure!(next.is_some(), "success ended before observable admission");
            } else {
                admitted = true;
                ensure!(
                    value["updateType"].as_str() == Some(update_type),
                    "completion updateType changed or disappeared: {value}"
                );
                ensure!(
                    value.get("columns") == Some(&columns),
                    "completion static columns changed or disappeared: {value}"
                );
                match expected {
                    RawCompletionExpectation::Empty => {
                        ensure!(
                            value.get("data").is_none() && value.get("updateCount").is_none(),
                            "Empty completion exposed data or a fabricated count"
                        );
                    }
                    RawCompletionExpectation::Counted(count) => {
                        if let Some(data) = value.get("data") {
                            ensure!(
                                !data_seen && *data == json!([[count]]),
                                "count data must be exactly one independently expected bigint cell"
                            );
                            ensure!(next.is_some(), "count data omitted its acknowledgement URI");
                            data_seen = true;
                        }
                        if data_seen {
                            ensure!(
                                value.get("updateCount") == Some(&json!(count)),
                                "actual count did not persist from its first data page"
                            );
                        } else {
                            ensure!(
                                value.get("updateCount").is_none(),
                                "updateCount appeared before the actual count data page"
                            );
                        }
                    }
                    RawCompletionExpectation::OptimizeMetrics(counts) => {
                        ensure!(
                            value.get("updateCount").is_none(),
                            "OPTIMIZE fabricated an updateCount"
                        );
                        if let Some(data) = value.get("data") {
                            let rows = data
                                .as_array()
                                .context("OPTIMIZE data is not a row array")?;
                            ensure!(
                                !rows.is_empty() && next.is_some(),
                                "OPTIMIZE data omitted its acknowledgement URI"
                            );
                            let names = [
                                "rewritten_data_files_count",
                                "removed_delete_files_count",
                                "added_data_files_count",
                            ];
                            for row in rows {
                                ensure!(
                                    metrics_seen < names.len(),
                                    "OPTIMIZE repeated a metric row"
                                );
                                ensure!(
                                    *row == json!([names[metrics_seen], counts[metrics_seen]]),
                                    "OPTIMIZE metric differs from independent expectation: {row}"
                                );
                                metrics_seen += 1;
                            }
                            data_seen = true;
                        }
                    }
                    RawCompletionExpectation::NoCount => {
                        ensure!(
                            value.get("updateCount").is_none(),
                            "NoCount fabricated an updateCount"
                        );
                        if let Some(data) = value.get("data") {
                            ensure!(
                                !data_seen && *data == json!([[null]]),
                                "NoCount data must be exactly one NULL cell, never zero"
                            );
                            ensure!(
                                next.is_some(),
                                "NULL count data omitted its acknowledgement URI"
                            );
                            data_seen = true;
                        }
                    }
                }
            }
            if let Some(next) = next {
                uri = next;
                continue;
            }
            ensure!(
                admitted && value["stats"]["state"] == "FINISHED",
                "completion omitted admission or actual terminal success"
            );
            ensure!(
                value.get("data").is_none(),
                "terminal success still contains data"
            );
            match expected {
                RawCompletionExpectation::Empty => ensure!(!data_seen, "Empty produced a row"),
                RawCompletionExpectation::OptimizeMetrics(_) => ensure!(
                    data_seen && metrics_seen == 3,
                    "OPTIMIZE omitted its three metric rows"
                ),
                RawCompletionExpectation::Counted(_) | RawCompletionExpectation::NoCount => {
                    ensure!(data_seen, "rows-bigint completion omitted its one data row")
                }
            }
            return Ok((query_id, value));
        }
    })();
    finish_raw_registered(actor, cleanup_uri, phase)
}

/// Check the wire representation independently of the planner's types.
fn json_plan(actor: &TrinoClient, sql: &str) -> Result<Value> {
    json_plan_with_warning(actor, sql, false)
}

fn json_plan_with_warning(actor: &TrinoClient, sql: &str, logical: bool) -> Result<Value> {
    let mut page = actor.submit(sql)?;
    let mut cleanup = page.next_uri()?;
    let check = (|| -> Result<Value> {
        let initial = page.assert_success()?;
        let id = initial["id"].as_str().context("missing explanation query ID")?;
        let mut columns = None;
        let mut plan = None;
        loop {
            let body = page.assert_success()?;
            ensure!(body["id"] == id && body.get("updateType").is_none()
                && body.get("updateCount").is_none(), "invalid plan envelope: {body}");
            let expected=if logical && (body.get("data").is_some()||body.get("nextUri").is_none()){
                json!([{"warningCode":{"code":5,"name":"DEPRECATED_SYNTAX"},"message":"EXPLAIN TYPE LOGICAL is deprecated. Please use EXPLAIN TYPE DISTRIBUTED instead."}])
            }else{json!([])};
            ensure!(body["warnings"]==expected,"wrong plan warnings: {body}");
            if let Some(fields) = body.get("columns") {
                if let Some(previous) = &columns {
                    ensure!(previous == fields, "changed plan type: {fields}");
                } else { columns = Some(fields.clone()); }
            }
            if let Some(data) = body.get("data") {
                let text = data[0][0].as_str().context("plan must be a string")?;
                ensure!(plan.is_none() && *data == json!([[text]]), "expected one plan cell");
                let n=text.chars().count();
                ensure!(columns == Some(json!([{"name":"Query Plan","type":format!("varchar({n})"),
                    "typeSignature":{"rawType":"varchar","arguments":[{"kind":"LONG","value":n}]}}])),
                    "wrong plan column {columns:?} for {n} code points");
                plan = Some(serde_json::from_str(text)?);
            }
            let Some(uri) = page.next_uri()? else {
                ensure!(body["stats"]["state"] == "FINISHED", "plan did not finish: {body}");
                return plan.context("missing plan data");
            };
            cleanup=Some(uri.clone());
            page=actor.get(&uri)?;
            let replay=actor.get(&uri)?;
            ensure!(page.status==replay.status && page.body==replay.body
                && page.semantic_headers()==replay.semantic_headers(),"plan replay changed");
        }
    })().with_context(||format!("checking {sql}"));
    finish_raw_registered(actor, cleanup, check)
}

fn distributed_response(actor: &TrinoClient) -> Result<()> {
    let client = actor.with_session(&[(
        "x-trino-prepared-statement",
        "p=SELECT+%3F+AS+%22%E8%A1%A8%22%22%F0%9F%8C%8D%22",
    )]);
    for (options, statement, logical) in [
        ("FORMAT JSON", r#"SELECT 1 AS "表""🌍""#, false),
        (
            "TYPE DISTRIBUTED, FORMAT JSON",
            r#"SELECT 1 AS "表""🌍""#,
            false,
        ),
        ("TYPE LOGICAL, FORMAT JSON", r#"SELECT 1 AS "表""🌍""#, true),
        (
            "TYPE LOGICAL, TYPE DISTRIBUTED, FORMAT JSON, FORMAT TEXT",
            "EXECUTE p USING 1",
            true,
        ),
        (
            "FORMAT JSON, TYPE DISTRIBUTED, TYPE LOGICAL",
            r#"EXECUTE IMMEDIATE 'SELECT ? AS "表""🌍"' USING 1"#,
            false,
        ),
    ] {
        let plan = json_plan_with_warning(
            &client,
            &format!("EXPLAIN ({options}) {statement}"),
            logical,
        )?;
        let fragments = plan.as_object().context("missing fragments")?;
        // A constant can still be gathered into a separate result fragment.
        let mut roots = fragments.values().filter(|root| root["name"] == "Output");
        let root = roots.next().context("missing output fragment")?;
        ensure!(
            roots.next().is_none()
                && root["descriptor"]["columnNames"] == r#"[表"🌍]"#
                && root["outputs"][0]["type"] == "integer"
                && root["estimates"] == json!([]),
            "wrong constant plan: {plan}"
        );
    }
    let mut remote = false;
    let mut aggregate = false;
    let mut scan = false;
    let plan = json_plan(
        actor,
        "EXPLAIN (FORMAT JSON) SELECT count(*) FROM trc1_catalog.first.items WHERE id >= 7",
    )?;
    let fragments = plan.as_object().context("missing aggregate fragments")?;
    let mut pending = Vec::new();
    for (id, root) in fragments {
        ensure!(id.parse::<u32>().is_ok(), "bad fragment key {id}");
        pending.push(root);
    }
    while let Some(node) = pending.pop() {
        let fields = node.as_object().context("invalid plan node")?;
        ensure!(
            fields.len() == 7
                && node["id"].is_string()
                && node["name"].is_string()
                && node["descriptor"]
                    .as_object()
                    .context("descriptor")?
                    .values()
                    .all(Value::is_string)
                && node["details"]
                    .as_array()
                    .context("details")?
                    .iter()
                    .all(Value::is_string)
                && node["outputs"]
                    .as_array()
                    .context("outputs")?
                    .iter()
                    .all(|v| v["name"].is_string() && v["type"].is_string()),
            "invalid node: {node}"
        );
        for estimate in node["estimates"].as_array().context("estimates")? {
            for field in [
                "outputRowCount",
                "outputSizeInBytes",
                "cpuCost",
                "memoryCost",
                "networkCost",
            ] {
                ensure!(
                    estimate[field].is_number() || estimate[field] == "NaN",
                    "invalid local estimate: {estimate}"
                );
            }
            ensure!(
                estimate.get("maxMemory").is_none(),
                "IO estimate on local node"
            );
        }
        let children = node["children"].as_array().context("children")?;
        match node["name"].as_str() {
            Some("RemoteSource") => {
                let sources: Vec<u32> = serde_json::from_str(
                    node["descriptor"]["sourceFragmentIds"]
                        .as_str()
                        .context("source fragments")?,
                )?;
                ensure!(
                    sources.len() == 1
                        && fragments.contains_key(&sources[0].to_string())
                        && children.is_empty(),
                    "invalid remote reference: {node}"
                );
                remote = true;
            }
            Some("Aggregate") => aggregate = true,
            Some("TableScan") => {
                ensure!(
                    node["descriptor"]["table"] == "trc1_catalog.first.items",
                    "wrong table: {node}"
                );
                scan = true;
            }
            _ => {}
        }
        pending.extend(children);
    }
    ensure!(
        remote && aggregate && scan,
        "incomplete distributed aggregate: {plan}"
    );
    Ok(())
}

fn io_response(actor: &TrinoClient) -> Result<()> {
    let items = json!({"catalog":"trc1_catalog","schemaTable":{"schema":"first","table":"items"}});
    let report =
        json!({"catalog":"trc1_catalog","schemaTable":{"schema":"second","table":"report"}});
    let unknown = json!({"outputRowCount":"NaN","outputSizeInBytes":"NaN","cpuCost":"NaN","maxMemory":"NaN","networkCost":"NaN"});
    let range = json!({"none":false,"columnConstraints":[{"columnName":"id","type":"integer","domain":{
        "nullsAllowed":false,"ranges":[{"low":{"value":"7","bound":"EXACTLY"},"high":{"value":"11","bound":"BELOW"}}]}}]});
    let select = "SELECT id FROM trc1_catalog.first.items WHERE id >= 7 AND id < 11";
    for (options, enabled) in [
        ("TYPE IO", "true"),
        ("TYPE IO, FORMAT TEXT", "false"),
        ("FORMAT JSON, TYPE IO", "true"),
    ] {
        let setting = format!("novarocks_enable_connector_static_predicate_pushdown={enabled}");
        let client = actor.with_session(&[("x-trino-session", &setting)]);
        let plan = json_plan(&client, &format!("EXPLAIN ({options}) {select}"))?;
        let inputs = plan["inputTableColumnInfos"]
            .as_array()
            .context("inputs missing")?;
        ensure!(
            plan.get("outputTable").is_none()
                && inputs.len() == 1
                && inputs[0]["table"] == items
                && inputs[0]["constraint"] == range,
            "unexpected IO plan: {plan}"
        );
        for estimate in [&inputs[0]["estimate"], &plan["estimate"]] {
            for key in [
                "outputRowCount",
                "outputSizeInBytes",
                "cpuCost",
                "maxMemory",
                "networkCost",
            ] {
                ensure!(
                    estimate[key].is_number() || estimate[key] == "NaN",
                    "invalid {key}: {estimate}"
                );
            }
        }
        ensure!(
            result_rows_and_columns(&client, select)?.1 == [json!([7])],
            "wrong retained filter"
        );
    }
    let constant = json_plan(actor, "EXPLAIN (TYPE IO) SELECT 1")?;
    ensure!(
        constant["inputTableColumnInfos"] == json!([]) && constant.get("outputTable").is_none(),
        "constant input: {constant}"
    );
    let system = json_plan(
        actor,
        "EXPLAIN (TYPE IO) SELECT * FROM system.runtime.nodes",
    )?;
    ensure!(
        system["inputTableColumnInfos"][0]["table"]
            == json!({"catalog":"system","schemaTable":{"schema":"runtime","table":"nodes"}}),
        "system identity: {system}"
    );
    for (second, count) in [
        (select, 1),
        ("SELECT id FROM trc1_catalog.first.items WHERE id=11", 2),
    ] {
        let union = json_plan(
            actor,
            &format!("EXPLAIN (TYPE IO) {select} UNION ALL {second}"),
        )?;
        ensure!(
            union["inputTableColumnInfos"]
                .as_array()
                .is_some_and(|v| v.len() == count),
            "wrong input deduplication: {union}"
        );
    }
    let unicode = json_plan(
        actor,
        "EXPLAIN (TYPE IO) SELECT label FROM trc1_catalog.second.labels WHERE label = '报表🍎\"'",
    )?;
    ensure!(
        unicode["inputTableColumnInfos"][0]["constraint"]["columnConstraints"][0]["domain"]["ranges"]
            [0]["low"]["value"]
            == "报表🍎\"",
        "wrong escaped character endpoint: {unicode}"
    );
    let empty = json_plan(
        actor,
        "EXPLAIN (TYPE IO) INSERT INTO trc1_catalog.second.report VALUES (8)",
    )?;
    ensure!(
        empty == json!({"inputTableColumnInfos":[],"outputTable":report,"estimate":unknown}),
        "VALUES target: {empty}"
    );
    let client = actor.with_session(&[
        ("x-trino-catalog", "trc1_catalog"),
        ("x-trino-schema", "first"),
        (
            "x-trino-prepared-statement",
            "p=INSERT+INTO+second.report+SELECT+id+FROM+items+WHERE+id%3E%3D%3F",
        ),
    ]);
    for statement in [
        "EXECUTE p USING 100",
        "EXECUTE IMMEDIATE 'INSERT INTO second.report SELECT id FROM items WHERE id >= ?' USING 100",
        "INSERT INTO second.report SELECT id FROM items WHERE id >= 100",
    ] {
        let plan = json_plan(&client, &format!("EXPLAIN (TYPE IO) {statement}"))?;
        let input = &plan["inputTableColumnInfos"][0];
        ensure!(
            plan["outputTable"] == report
                && input["table"] == items
                && plan["estimate"] == unknown
                && input["constraint"]["columnConstraints"][0]["domain"]["ranges"][0]["low"]
                    == json!({"bound":"EXACTLY","value":"100"}),
            "incorrect IO assignment: {plan}"
        );
    }
    ensure!(
        result_rows_and_columns(actor, "SELECT * FROM trc1_catalog.second.report")?
            .1
            .is_empty(),
        "IO inserted data"
    );
    Ok(())
}

/// Compare the real REST pointer, snapshot metadata and warehouse contents
/// independently of the coordinator that returns the validation result.
fn validation_response(actor: &TrinoClient, warehouse: &LocalWarehouseRestFixture) -> Result<()> {
    fn files(dir: &Path, paths: &mut Vec<std::path::PathBuf>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                files(&entry.path(), paths)?;
            } else {
                paths.push(entry.path());
            }
        }
        Ok(())
    }
    let state = || -> Result<_> {
        let location = warehouse.table_metadata_location("first", "items")?;
        let path = reqwest::Url::parse(&location)?
            .to_file_path()
            .map_err(|_| anyhow::anyhow!("expected private file metadata"))?
            .canonicalize()?;
        ensure!(
            path.starts_with(warehouse.warehouse_path()),
            "metadata outside private warehouse"
        );
        let metadata: Value = serde_json::from_slice(&fs::read(path)?)?;
        let snapshot = metadata["current-snapshot-id"]
            .as_i64()
            .context("missing source snapshot")?;
        let mut paths = Vec::new();
        files(warehouse.warehouse_path(), &mut paths)?;
        paths.sort();
        let (_, rows) =
            result_rows_and_columns(actor, "SELECT id FROM trc1_catalog.first.items ORDER BY id")?;
        ensure!(
            rows == [json!([7]), json!([11])],
            "validation changed items: {rows:?}"
        );
        Ok((location, snapshot, paths))
    };
    success(actor, "CREATE TABLE trc1_catalog.second.report (id INT)")?;
    success(
        actor,
        "CREATE TABLE trc1_catalog.second.labels (label VARCHAR)",
    )?;
    let before = state()?;
    distributed_response(actor)?;
    io_response(actor)?;
    ensure!(state()? == before, "IO changed the warehouse");
    for sql in [
        "EXPLAIN (TYPE VALIDATE) SELECT id FROM trc1_catalog.first.items",
        "EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'INSERT INTO trc1_catalog.first.items SELECT id FROM trc1_catalog.first.items LIMIT ?' USING 1 + 1",
        "EXPLAIN (TYPE VALIDATE) INSERT INTO trc1_catalog.first.items SELECT id FROM trc1_catalog.first.items",
    ] {
        let post = actor.submit(sql)?;
        let mut cleanup = post.next_uri()?;
        let check = (|| -> Result<()> {
            let initial = post.assert_success()?;
            let id = initial["id"]
                .as_str()
                .context("missing validation query ID")?;
            let mut seen = false;
            let mut columns = false;
            let mut page = post;
            loop {
                let body = page.assert_success()?;
                ensure!(
                    body["id"] == id
                        && body.get("updateType").is_none()
                        && body.get("updateCount").is_none(),
                    "validation exposed an update or changed identity: {body}"
                );
                if let Some(fields) = body.get("columns") {
                    ensure!(
                        *fields
                            == json!([{"name":"Valid","type":"boolean","typeSignature":{"rawType":"boolean","arguments":[]}}]),
                        "unexpected validation columns: {fields}"
                    );
                    columns = true;
                }
                if let Some(data) = body.get("data") {
                    ensure!(
                        columns && !seen && *data == json!([[true]]),
                        "unexpected validation rows: {body}"
                    );
                    seen = true;
                }
                let Some(uri) = page.next_uri()? else {
                    ensure!(
                        seen && body["stats"]["state"] == "FINISHED",
                        "missing validation result: {body}"
                    );
                    return Ok(());
                };
                cleanup = Some(uri.clone());
                page = actor.get(&uri)?;
                let replay = actor.get(&uri)?;
                ensure!(
                    page.status == replay.status
                        && page.body == replay.body
                        && page.semantic_headers() == replay.semantic_headers(),
                    "validation replay changed"
                );
            }
        })();
        finish_raw_registered(actor, cleanup, check)?;
        ensure!(state()? == before, "validation changed the warehouse");
    }
    Ok(())
}

fn command_completion(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    statement_controls: &SqlIntentOwner,
) -> Result<()> {
    use RawCompletionExpectation::{Counted, Empty, NoCount, OptimizeMetrics};
    // Same private REST warehouse owner as the existing session/DDL
    // cases. Format3 row lineage is the already supported P01 DML input.
    for (sql, update_type, expected) in [
        (
            "CREATE TABLE trc1_catalog.first.completion_items (id INT, v INT) WITH (format_version = 3)",
            "CREATE TABLE",
            Empty,
        ),
        (
            "INSERT INTO trc1_catalog.first.completion_items VALUES (1, 10), (2, 20)",
            "INSERT",
            Counted(2),
        ),
        (
            "UPDATE trc1_catalog.first.completion_items SET v = v + 1 WHERE id = 1",
            "UPDATE",
            Counted(1),
        ),
        (
            "DELETE FROM trc1_catalog.first.completion_items WHERE id = 2",
            "DELETE",
            Counted(1),
        ),
        (
            "MERGE INTO trc1_catalog.first.completion_items t USING (SELECT 1 AS id, 100 AS v UNION ALL SELECT 3, 300) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
            "MERGE",
            Counted(2),
        ),
        (
            "UPDATE trc1_catalog.first.completion_items SET v = 0 WHERE id = 99",
            "UPDATE",
            Counted(0),
        ),
        // An empty table has no files to rewrite: all three procedure
        // metrics are independently known zeros, with no update count.
        (
            "CREATE TABLE trc1_catalog.first.completion_optimize_empty (id INT)",
            "CREATE TABLE",
            Empty,
        ),
        (
            "ALTER TABLE trc1_catalog.first.completion_optimize_empty EXECUTE optimize",
            "ALTER TABLE EXECUTE",
            OptimizeMetrics([0, 0, 0]),
        ),
        // ANALYZE finishes its original collection/publication in this same
        // statement and retains Trino's NULL count result.
        (
            "ANALYZE trc1_catalog.first.completion_items",
            "ANALYZE",
            NoCount,
        ),
    ] {
        let (query_id, page) = raw_completion(actor, actor.submit(sql)?, update_type, expected)?;
        if update_type == "INSERT" {
            require_physical_write(&page)?;
        }
        context.action(format!(
            "raw completion shape/replay verified client_query_id={query_id}"
        ));
    }
    let rows = success(
        actor,
        "SELECT id, v FROM trc1_catalog.first.completion_items ORDER BY id",
    )?;
    let mut actual = Vec::new();
    for page in rows {
        if let Some(data) = page.json()?.get("data").and_then(Value::as_array) {
            actual.extend(data.iter().cloned());
        }
    }
    ensure!(
        actual == vec![json!([1, 100]), json!([3, 300])],
        "ordinary DML changed independently expected surviving rows"
    );
    // Repeat each count and terminal GET via the same raw client. Two updates
    // to one physical row produce two values but advance the table only once.
    let snapshots = || -> Result<u64> {
        let pages = success(
            actor,
            r#"SELECT count(*) FROM trc1_catalog.first."completion_items$snapshots""#,
        )?;
        for page in pages {
            if let Some(count) = page.json()?["data"][0][0].as_u64() {
                return Ok(count);
            }
        }
        anyhow::bail!("missing snapshot count for ordered MERGE")
    };
    let before = snapshots()?;
    let statement = "MERGE INTO trc1_catalog.first.completion_items t
        USING (VALUES (1,10), (1,20)) s(id, delta) ON t.id=s.id
        WHEN MATCHED AND s.delta=10 THEN UPDATE SET v=t.v+s.delta
        WHEN MATCHED THEN UPDATE SET v=t.v+s.delta";
    let (query_id, _) = raw_completion(actor, actor.submit(statement)?, "MERGE", Counted(2))?;
    ensure!(
        snapshots()? == before + 1,
        "MERGE replay changed snapshot count"
    );
    let mut actual = Vec::new();
    for page in success(
        actor,
        "SELECT id, v FROM trc1_catalog.first.completion_items ORDER BY id, v",
    )? {
        if let Some(data) = page.json()?.get("data").and_then(Value::as_array) {
            actual.extend(data.iter().cloned());
        }
    }
    ensure!(
        actual == vec![json!([1, 110]), json!([1, 120]), json!([3, 300])],
        "ordered MERGE replay changed the result rows"
    );
    context.action(format!(
        "ordered MERGE replay verified client_query_id={query_id}"
    ));
    concurrent_delete_statistics(context, actor, statement_controls)?;
    original_reader_close_details(context, actor, &statement_controls.take(1)?)?;
    let truncated = success(actor, "TRUNCATE TABLE trc1_catalog.first.completion_items")?;
    require_no_be_work(&terminal(&truncated)?.json()?)?;
    let after = success(
        actor,
        "SELECT count(*) FROM trc1_catalog.first.completion_items",
    )?;
    ensure!(
        after
            .iter()
            .any(|page| page.json().is_ok_and(|value| value["data"] == json!([[0]]))),
        "TRUNCATE did not leave the independent table empty"
    );
    context.action("raw Empty/INSERT2/UPDATE1/DELETE1/MERGE2/UPDATE0/OPTIMIZE-metrics/ANALYZE-NULL passed; raw CTAS remains mandatory in the original explicit fenced REST supplement");
    Ok(())
}

fn require_no_be_work(page: &Value) -> Result<()> {
    let stats = page.get("stats").context("missing statement statistics")?;
    for field in [
        "nodes",
        "totalSplits",
        "queuedSplits",
        "runningSplits",
        "completedSplits",
        "physicalInputBytes",
        "internalNetworkInputBytes",
        "processedBytes",
        "processedRows",
        "physicalWrittenBytes",
    ] {
        ensure!(
            stats[field].as_u64() == Some(0),
            "expected known zero {field}: {stats}"
        );
    }
    ensure!(
        stats["scheduled"] == false && stats.get("rootStage").is_none(),
        "a statement with no BE work exposed a scheduled stage: {stats}"
    );
    Ok(())
}

fn require_physical_write(page: &Value) -> Result<()> {
    let stats = page.get("stats").context("missing statement statistics")?;
    for field in [
        "nodes",
        "totalSplits",
        "completedSplits",
        "physicalWrittenBytes",
    ] {
        ensure!(
            stats[field].as_u64().is_some_and(|count| count > 0),
            "missing real {field}: {stats}"
        );
    }
    Ok(())
}

fn concurrent_delete_statistics(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    controls: &SqlIntentOwner,
) -> Result<()> {
    use super::writer_statement_actor::combine;

    for table in ["row_delete", "metadata_delete"] {
        success(
            actor,
            &format!(
                "CREATE TABLE trc1_catalog.first.{table} (id INT, p INT, v INT) WITH (partitioning = ARRAY['p'], format_version = 3)"
            ),
        )?;
        success(
            actor,
            &format!(
                "INSERT INTO trc1_catalog.first.{table} VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)"
            ),
        )?;
    }
    let metadata = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("trino-metadata-delete"),
    )?;
    let selected = controls.take(0)?;
    let post = actor.submit(ROW_DELETE)?;
    let row_details = actor.bind_query_details(&post)?;
    let initial = post.assert_success()?;
    let id = initial["id"]
        .as_str()
        .context("row-level DELETE omitted client identity")?;
    let first_uri = post
        .next_uri()?
        .context("row-level DELETE omitted its first GET")?;
    let release = |context: &mut ScenarioContext| {
        release_selected_faults(context, &selected.token, selected.faults.iter().copied())
    };
    if let Err(error) = selected.arm_client_query(context, id, ROW_DELETE) {
        return combine(
            finish_raw_registered(actor, Some(first_uri), Err(error)),
            release(context),
        );
    }
    let (metadata_details, row_id) = thread::scope(|scope| -> Result<_> {
        let row = scope.spawn(move || {
            raw_completion(actor, post, "DELETE", RawCompletionExpectation::Counted(1))
        });
        let overlapped = (|| -> Result<_> {
            loop {
                let mut hit = false;
                for &(backend, action) in &selected.faults {
                    hit |= context.handle().selected_query_lifecycle_fault_hit(
                        backend,
                        action,
                        &selected.token,
                    )?;
                }
                ensure!(
                    !row.is_finished(),
                    "row-level DELETE completed before the append hold"
                );
                if hit {
                    context.action(format!(
                        "row-level DELETE {id} reached its original writer hold"
                    ));
                    break;
                }
                thread::sleep(
                    POLL.min(context.remaining("observe the original row-level writer hold")?),
                );
            }
            let post = metadata.submit(METADATA_DELETE)?;
            let details = metadata.bind_query_details(&post)?;
            let (metadata_id, page) = raw_completion(
                &metadata,
                post,
                "DELETE",
                RawCompletionExpectation::Counted(2),
            )?;
            ensure!(
                !row.is_finished(),
                "row-level DELETE exited before metadata DELETE finished"
            );
            require_no_be_work(&page)?;
            ensure!(
                details.id() == metadata_id,
                "metadata DELETE changed its identity"
            );
            context.action(format!(
                "metadata DELETE {metadata_id} completed with row-level DELETE {id} still held"
            ));
            Ok(details)
        })();
        let released = release(context);
        if released.is_err() && !row.is_finished() {
            let _ = actor.delete(&first_uri);
        }
        let row_result = row
            .join()
            .map_err(|_| anyhow::anyhow!("row-level DELETE client panicked"))
            .and_then(|result| result);
        let metadata_details = combine(overlapped, released)?;
        let (row_id, page) = row_result?;
        require_physical_write(&page)?;
        ensure!(
            page["stats"]["physicalInputBytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0),
            "row-level DELETE did not report its actual scan: {page}"
        );
        Ok((metadata_details, row_id))
    })?;
    ensure!(
        row_details.id() == row_id && row_id != metadata_details.id(),
        "overlapping statements changed or shared a client identity"
    );
    let metadata_detail = require_detail_state(&metadata_details, "FINISHED")?;
    ensure!(
        metadata_detail["nova"]["nodes"] == 0
            && metadata_detail["nova"]["executions"].is_array()
            && query_detail_tasks(&metadata_detail).next().is_none(),
        "metadata DELETE recorded a BE Task: {metadata_detail}"
    );
    let row_detail = require_detail_state(&row_details, "FINISHED")?;
    let worker_processes = (0..context.handle().be_count())
        .map(|index| {
            context
                .handle()
                .worker_process_id(index)
                .map(|id| id.to_string())
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        row_detail["nova"]["nodes"]
            .as_u64()
            .is_some_and(|nodes| nodes >= 1)
            && query_detail_tasks(&row_detail).any(|task| {
                task["acceptance"] == "accepted"
                    && task["taskId"].as_u64().is_some_and(|id| id != 0)
                    && task["workerProcessId"]
                        .as_str()
                        .is_some_and(|process| worker_processes.iter().any(|id| id == process))
            }),
        "row-level DELETE omitted its actual BE work: {row_detail}"
    );
    let metadata_id = metadata_details.id();
    for (table, expected) in [
        ("row_delete", json!([[2], [3]])),
        ("metadata_delete", json!([[3]])),
    ] {
        let pages = success(
            actor,
            &format!("SELECT id FROM trc1_catalog.first.{table} ORDER BY id"),
        )?;
        let mut rows = Vec::new();
        for page in pages {
            if let Some(data) = page.json()?.get("data").and_then(Value::as_array) {
                rows.extend(data.iter().cloned());
            }
        }
        ensure!(
            json!(rows) == expected,
            "overlapping DELETE changed unexpected rows in {table}"
        );
    }
    context.action(format!(
        "metadata DELETE {metadata_id} completed with known zero BE work while row-level DELETE {row_id} held its actual writer"
    ));
    Ok(())
}

fn finish_raw_registered<T>(
    actor: &TrinoClient,
    cleanup_uri: Option<String>,
    result: Result<T>,
) -> Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(primary) => match cleanup_uri {
            Some(uri) => match actor.delete(&uri) {
                Ok(response) if response.status == 204 => Err(primary),
                Ok(response) => anyhow::bail!(
                    "{primary:#}; original raw-query cleanup returned HTTP {}",
                    response.status
                ),
                Err(cleanup) => {
                    anyhow::bail!("{primary:#}; original raw-query cleanup: {cleanup:#}")
                }
            },
            None => anyhow::bail!(
                "{primary:#}; original raw-query cleanup UNKNOWN: no valid returned continuation"
            ),
        },
    }
}

pub(super) fn assert_raw_query_size(actor: &TrinoClient, sql: &str, too_large: bool) -> Result<()> {
    let post = actor.submit(sql)?;
    let mut cleanup_uri = post.next_uri().ok().flatten();
    let phase = (|| -> Result<()> {
        let initial = post.assert_success()?;
        let query_id = initial["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("query-size POST omitted original identity")?;
        ensure!(
            initial["stats"]["state"] == "QUEUED",
            "query-size POST was not queued"
        );
        for field in ["updateType", "columns", "data", "updateCount"] {
            ensure!(
                initial.get(field).is_none(),
                "query-size pre-admission POST exposed {field}"
            );
        }
        let mut uri = post
            .next_uri()?
            .context("query-size POST omitted normal registered continuation")?;
        let mut value_seen = false;
        loop {
            let page = actor.get(&uri)?;
            cleanup_uri = Some(uri.clone());
            ensure!(
                page.status == 200,
                "query size used an HTTP transport error instead of a registered result"
            );
            let value = page.json()?;
            ensure!(
                value["id"].as_str() == Some(query_id),
                "query-size identity changed"
            );
            let replay = actor.get(&uri)?;
            ensure!(
                page.status == replay.status
                    && page.body == replay.body
                    && page.semantic_headers() == replay.semantic_headers(),
                "query-size same-token replay changed bytes or repeated headers"
            );
            let next = page.next_uri()?;
            if too_large {
                for field in ["updateType", "columns", "data", "updateCount"] {
                    ensure!(
                        value.get(field).is_none(),
                        "oversized query exposed success field {field}"
                    );
                }
                if let Some(error) = value.get("error") {
                    ensure!(
                        error["errorCode"] == 35
                            && error["errorName"] == "QUERY_TEXT_TOO_LARGE"
                            && error["errorType"] == "USER_ERROR",
                        "query size lost literal35 identity: {error}"
                    );
                    ensure!(next.is_none(), "query-size error retained a continuation");
                    return Ok(());
                }
                ensure!(
                    next.is_some(),
                    "oversized query ended without its required error"
                );
            } else {
                ensure!(
                    value.get("error").is_none(),
                    "exact-limit query failed: {}",
                    value["error"]
                );
                ensure!(
                    value.get("updateType").is_none() && value.get("updateCount").is_none(),
                    "exact-limit SELECT became a completion"
                );
                if let Some(data) = value.get("data") {
                    ensure!(
                        !value_seen && *data == json!([[1]]),
                        "exact-limit input did not return exactly one integer1"
                    );
                    ensure!(
                        next.is_some(),
                        "exact-limit data omitted its acknowledgement URI"
                    );
                    value_seen = true;
                }
                if next.is_none() {
                    ensure!(
                        value["stats"]["state"] == "FINISHED"
                            && value_seen
                            && value.get("data").is_none(),
                        "exact-limit query did not finish after its actual one-row data page"
                    );
                    return Ok(());
                }
            }
            uri = next.context("query-size page omitted continuation")?;
        }
    })();
    finish_raw_registered(actor, cleanup_uri, phase)
}
fn statement_size(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    // Independent Trino default contract; do not import product constants.
    const UTF16_UNITS: usize = 1_000_000;
    fn padded(bytes: usize) -> String {
        const PREFIX: &str = "SELECT 1 /*";
        const SUFFIX: &str = "*/";
        format!(
            "{PREFIX}{}{SUFFIX}",
            "x".repeat(bytes - PREFIX.len() - SUFFIX.len())
        )
    }
    for (bytes, too_large) in [
        (UTF16_UNITS, false),
        (UTF16_UNITS + 1, true),
        (3 * UTF16_UNITS + 1, true),
    ] {
        let sql = padded(bytes);
        ensure!(
            sql.len() == bytes && sql.encode_utf16().count() == bytes,
            "independent query-size byte/code-unit input changed"
        );
        assert_raw_query_size(actor, &sql, too_large)?;
    }
    context.action("default1000000UTF16 exact SQL accepted; +1unit and3000001-byte legal comment SQL produced registered QueryError35/QUERY_TEXT_TOO_LARGE/USER_ERROR with exact replay");
    Ok(())
}

fn info(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    let response = actor.get(&format!("{}/v1/info", actor.base()))?;
    ensure!(response.status == 200, "ServerInfo did not return HTTP 200");
    let info = response.json()?;
    ensure!(
        info["nodeVersion"]["version"]
            .as_str()
            .is_some_and(|version| !version.is_empty())
            && info["coordinator"] == true
            && info["starting"] == false
            && info["environment"]
                .as_str()
                .is_some_and(|environment| !environment.is_empty())
            && info["uptime"].as_str().is_some(),
        "invalid ServerInfo shape: {info}"
    );
    let head = actor.head(&format!("{}/v1/statement", actor.base()))?;
    ensure!(
        head.status == 200 && head.body.is_empty(),
        "HEAD statement endpoint has wrong shape"
    );
    let post = actor.submit("SELECT 1")?;
    let queued = post.assert_success()?;
    let id = queued["id"]
        .as_str()
        .context("queued result omitted query ID")?;
    ensure!(
        id.len() == 27
            && id
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'),
        "invalid client query ID shape: {id}"
    );
    let details = actor.bind_query_details(&post)?;
    let queued_detail = require_detail_state(&details, "QUEUED")?;
    ensure!(
        queued_detail["query"] == "SELECT 1"
            && queued_detail["queryStats"]
                .get("executionStartTime")
                .is_none()
            && queued_detail["queryStats"].get("endTime").is_none(),
        "queued details changed the original statement or timing: {queued_detail}"
    );
    let uri = post.next_uri()?.context("POST omitted URI for heartbeat")?;
    let components = uri.rsplit('/').take(2).collect::<Vec<_>>();
    ensure!(
        components.len() == 2
            && components[0] == "0"
            && components[1].len() == 32
            && components[1]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "initial nextUri lacks frozen token 0 / 128-bit slug"
    );
    let heartbeat = actor.head(&uri)?;
    ensure!(
        heartbeat.status == 200 && heartbeat.body.is_empty(),
        "query HEAD failed"
    );
    ensure!(
        observation(context, "head-before-first-get")?.active == 0,
        "HEAD or details GET started query execution"
    );
    let mut next = Some(uri);
    let result = (|| -> Result<()> {
        let mut rows = Vec::new();
        while let Some(uri) = next.as_ref() {
            let page = actor.get(uri)?;
            let body = page.assert_success()?;
            if let Some(data) = body["data"].as_array() {
                rows.extend(data.iter().cloned());
            }
            let continuation = page.next_uri()?;
            if continuation.is_none() {
                ensure!(
                    body["id"] == id && body["stats"]["state"] == "FINISHED",
                    "original query did not finish: {body}"
                );
            }
            next = continuation;
        }
        ensure!(
            rows == [json!([1])],
            "unexpected original SELECT rows: {rows:?}"
        );
        Ok(())
    })();
    finish_raw_registered(actor, next, result)?;
    let finished = require_detail_state(&details, "FINISHED")?;
    ensure!(
        finished["queryStats"]["executionStartTime"].is_string()
            && finished["queryStats"]["createTime"] == queued_detail["queryStats"]["createTime"],
        "finished detail changed the original creation time or omitted start: {finished}"
    );
    let metadata = success(actor, "DROP CATALOG IF EXISTS trino_info_probe_absent")?;
    let metadata = actor.bind_query_details(metadata.first().context("missing metadata POST")?)?;
    let metadata = require_detail_state(&metadata, "FINISHED")?;
    ensure!(
        metadata["nova"]["nodes"] == 0 && query_detail_tasks(&metadata).next().is_none(),
        "metadata-only command recorded a BE Task: {metadata}"
    );
    context.action(
        "verified ServerInfo and HEAD and read queued, finished and metadata-only details at the original infoUri",
    );
    Ok(())
}
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub(super) struct Observation {
    pub(super) active: u64,
    pub(super) complete: u64,
    pub(super) failed: u64,
    pub(super) client_cancel: u64,
    pub(super) abandoned: u64,
}
pub(super) fn observation(context: &mut ScenarioContext, label: &str) -> Result<Observation> {
    timed_observation(context, label).map(|(snapshot, _)| snapshot)
}

pub(super) fn timed_observation(
    context: &mut ScenarioContext,
    label: &str,
) -> Result<(Observation, Instant)> {
    let response = context
        .handle()
        .coordinator_management_get("/metrics?type=json", Duration::from_secs(1))?;
    let returned = Instant::now();
    ensure!(
        response.status == 200,
        "Trino metric source unavailable: HTTP {}",
        response.status
    );
    let value: Value = serde_json::from_str(&response.body)?;
    let rows = value
        .as_array()
        .context("FE metric response is not an array")?;
    let observation = Observation {
        active: metric(rows, "novarocks_trino_queries_active", &[])?,
        complete: metric(
            rows,
            "novarocks_trino_query_settlements_total",
            &[("outcome", "complete")],
        )?,
        failed: metric(
            rows,
            "novarocks_trino_query_settlements_total",
            &[("outcome", "failed")],
        )?,
        client_cancel: metric(
            rows,
            "novarocks_trino_query_settlements_total",
            &[("outcome", "client_cancel")],
        )?,
        abandoned: metric(
            rows,
            "novarocks_trino_query_settlements_total",
            &[("outcome", "abandoned")],
        )?,
    };
    let directory = context
        .scenario_root()
        .join(format!("trino-metrics-{label}"));
    fs::create_dir_all(&directory)?;
    let sequence = fs::read_dir(&directory)?.count();
    use std::io::Write;
    let mut raw = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.join(format!("snapshot-{sequence:06}.json")))?;
    raw.write_all(response.body.as_bytes())?;
    Ok((observation, returned))
}
pub(super) fn require_original_statement_held(
    context: &mut ScenarioContext,
    label: &str,
) -> Result<()> {
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/cluster", Duration::from_secs(1))?;
    ensure!(
        response.status == 200,
        "original statement observation is unavailable"
    );
    let value: Value = serde_json::from_str(&response.body)?;
    ensure!(
        value["schema_version"] == 8,
        "unsupported coordinator schema"
    );
    let active = value["workload"]["active"]["statement"]
        .as_u64()
        .context("original active-statement observation is absent")?;
    let positions = value["workload"]["governance"]["result_window_positions"]
        .as_array()
        .context("original result-window positions are absent")?;
    ensure!(
        positions.len() == 4,
        "original result-window dimensions changed"
    );
    let client = positions[0]
        .as_u64()
        .context("Client result-window position is not a count")?;
    // The published ResultWindowClass order is Client, Local, Internal, Closing.
    // This is the original workload's allocation observation, independent of registry phase.
    ensure!(
        active > 0 && client > 0,
        "original statement/window released before protocol settlement: {value}"
    );
    fs::write(
        context
            .scenario_root()
            .join(format!("trino-original-owner-{label}.json")),
        response.body,
    )?;
    Ok(())
}
pub(super) fn await_observation(
    context: &mut ScenarioContext,
    label: &str,
    predicate: impl Fn(&Observation) -> bool,
) -> Result<Observation> {
    loop {
        context.remaining("observe Trino registry settlement")?;
        let snapshot = observation(context, label)?;
        if predicate(&snapshot) {
            return Ok(snapshot);
        }
        thread::sleep(POLL);
    }
}
