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

//! Public typed layout, strict single-statement admission and explicit effects.
//! MySQL packet sequencing and negotiated batches have no Trino carrier.

use super::connector::{create_catalog, create_warehouse, with_cleanup};
use super::exchange_flow::{await_fault_exit, await_flow_idle, capture_healthy};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession, TrinoValue};
use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::task_evidence::ended_normally;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::rpc_root_reply_fault::{
    ExchangeFaultAction, ExchangeFaultCandidate, ExchangeFaultSelector, RootReplyFaultBounds,
    RootReplyFaultControl,
};
use novarocks_cluster_harness::{
    CrossProcessRootReplyFaultConfig, CrossProcessRpcFaultProxyConfig, LaunchProfile,
    QueryLifecycleStatementObservation, TestClusterOwner,
};
use novarocks_execution_types::StageId;
use novarocks_observation_markers::{
    EXCHANGE_GRANT_ONLY_PROBE, EXCHANGE_SNAPSHOT, ObservationAction, TASK_CONSTANT_IPC_RECORD,
    TASK_TERMINAL_RETAINED, TASK_VALUES_CAST_SOURCE, TASK_VALUES_SOURCE,
};
use novarocks_result_types::RootProfileV1;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Mutex,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

const REQUIRED_BACKENDS: usize = 3;

const TWO_ROW_QUERY: &str =
    "SELECT v FROM (SELECT CAST(1 AS BIGINT) AS v UNION ALL SELECT CAST(2 AS BIGINT)) t ORDER BY v";
const JSON_PATH_SQL: &str = r#"WITH documents AS (
    SELECT n, n % BIGINT '3' AS bucket, ARRAY[doc, doc, doc] AS payload
    FROM (
        SELECT n, JSON_QUERY(concat('{"doc":{"v":', CAST(n AS VARCHAR), '}}'),
                             'strict $.doc' RETURNING JSON ERROR ON ERROR) AS doc
        FROM json_value_output.fixture.numbers
    ) AS source_rows
), ranked AS (
    SELECT n, payload, row_number() OVER (PARTITION BY bucket ORDER BY n) AS pick
    FROM documents
)
SELECT n, payload, JSON_VALUE(payload[pick], 'strict $.v' RETURNING BIGINT ERROR ON ERROR) AS found
FROM ranked ORDER BY n"#;
const JSON_PATH_QUERY_ID: &str = "builtin.scalar/__json_path_query/v1@";
const JSON_PATH_VALUE_ID: &str = "builtin.scalar/__json_path_value/v1@";
const ROUTE_POLL: Duration = Duration::from_millis(20);
const ROUTE_OBSERVATIONS: [ObservationAction; 2] = [
    ObservationAction::TaskProtocol,
    ObservationAction::ExchangeSnapshot,
];

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(TypedLayout::default()),
        Box::new(SingleStatementEffects),
        Box::new(DeepWideTypes::default()),
        Box::new(OrderedAggregateDepth::default()),
    ]
}

#[derive(Default)]
struct TypedLayout {
    observe: AtomicBool,
    intent: SqlIntentOwner,
}
struct SingleStatementEffects;
#[derive(Default)]
struct DeepWideTypes {
    observe: AtomicBool,
    intent: SqlIntentOwner,
}

#[derive(Default)]
struct OrderedAggregateDepth {
    observe: AtomicBool,
    intent: SqlIntentOwner,
}

impl Scenario for TypedLayout {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.result")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "JSON-path Task observations for the fault-scenario profile",
            ))
    }
    fn name(&self) -> &'static str {
        "query-output/typed-layout"
    }

    fn configure_launch_profile(&self, profile: LaunchProfile) {
        self.observe
            .store(profile == LaunchProfile::FaultScenario, Ordering::Relaxed);
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut config = ScenarioLaunchConfig::default();
        if self.observe.load(Ordering::Relaxed) {
            config.rpc_root_reply_fault = Some(CrossProcessRootReplyFaultConfig {
                backend_indices: (0..REQUIRED_BACKENDS).collect(),
                bounds: RootReplyFaultBounds::default(),
            });
            config.fault_proxies = CrossProcessRpcFaultProxyConfig {
                // The existing separate Control proxy budget used by exchange/control-liveness.
                backend_retained_byte_limits: (0..REQUIRED_BACKENDS)
                    .map(|index| (index, 1024 * 1024))
                    .collect(),
            };
        }
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        if !self.observe.load(Ordering::Relaxed) {
            return Ok(None);
        }
        ensure!(
            cluster_size == REQUIRED_BACKENDS,
            "the JSON path witness requires three BEs"
        );
        let specs = (0..2)
            .map(|_| StatementSpec {
                sql: JSON_PATH_SQL.to_owned(),
                faults: vec![],
                observations: (0..cluster_size)
                    .flat_map(|index| {
                        ROUTE_OBSERVATIONS.map(|action| (index, action.as_str(), None))
                    })
                    .collect(),
            })
            .collect();
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fault = if context.launch_profile() == LaunchProfile::FaultScenario {
            context.recheck_live_process_launch_identities()?;
            Some(context.handle().rpc_exchange_fault(0)?)
        } else {
            None
        };
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("query-output resource baseline missing")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let result = session.execute(TWO_ROW_QUERY)?;
        ensure!(
            result.is_result_set() && result.update_type.is_none() && result.update_count.is_none(),
            "ordinary query changed its result shape: {result:?}"
        );
        ensure!(
            result.columns.len() == 1
                && result.columns[0].name == "v"
                && result.columns[0].type_signature.raw_type == "bigint"
                && result.columns[0].type_signature.arguments.is_empty(),
            "original two-row query changed its column layout: {result:?}"
        );
        ensure!(
            sql::integer_column(&result)? == [1, 2],
            "original ordered two-row query changed its rows: {result:?}"
        );
        context.action("verified original one-column ordered two-row typed result");
        let raw = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("row-map-http"),
        )?;
        let pages = raw.execute(
            r#"SELECT ROW(7 AS "id", CAST(NULL AS INTEGER), 9) AS payload,
                MAP(ARRAY[MAP(ARRAY[2, 1], ARRAY['a"b', 'x=y,{z}'])], ARRAY[7]) AS keyed"#,
        )?;
        let (columns, rows) = read_typed_pages(&pages, "ROW/MAP")?;
        ensure!(
            columns[0]["type"] == "row(id integer, integer, integer)"
                && columns[0]["typeSignature"]["rawType"] == "row"
                && columns[0]["typeSignature"]["arguments"][0]["value"]["fieldName"]["name"]
                    == "id"
                && columns[0]["typeSignature"]["arguments"][1]["kind"] == "NAMED_TYPE"
                && columns[0]["typeSignature"]["arguments"][1]["value"].get("fieldName")
                    == Some(&serde_json::Value::Null)
                && columns[1]["typeSignature"]["rawType"] == "map",
            "ROW field declarations changed: {columns}"
        );
        ensure!(
            rows == [json!([[7, null, 9], {"{2=a\"b, 1=x=y,{z}}": 7}])],
            "ROW/MAP result changed its field positions or key text: {rows:?}"
        );
        context.action("verified anonymous ROW declarations and MAP key text on raw Trino pages");
        let result = with_number_files(
            context,
            &mut session,
            "json_value_output",
            "json-value-output",
            |context, session, table| {
                json_value_pages(context, session, table)?;
                if let Some(fault) = &fault {
                    json_path_exchange(
                        context,
                        session,
                        fault,
                        self.intent.take(0)?,
                        self.intent.take(1)?,
                    )?;
                }
                Ok(())
            },
        );
        let result = result.and_then(|()| {
            if fault.is_some() {
                require_three_backends(context)?;
                context.recheck_live_process_launch_identities()?;
            }
            Ok(())
        });
        let deadline = context.deadline();
        let convergence = context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline);
        with_cleanup(result, convergence)
    }
}

pub(super) fn read_typed_pages(pages: &[RawResponse], label: &str) -> Result<(Value, Vec<Value>)> {
    let mut columns = None;
    let mut rows = Vec::new();
    for page in pages {
        let value = page.json()?;
        ensure!(
            page.status == 200 && value.get("error").is_none(),
            "{label} result page failed (HTTP {}): {:?}",
            page.status,
            value.get("error")
        );
        if let Some(page_columns) = value.get("columns") {
            if let Some(previous) = &columns {
                ensure!(
                    previous == page_columns,
                    "{label} metadata changed between pages"
                );
            } else {
                columns = Some(page_columns.clone());
            }
        }
        if let Some(data) = value.get("data").and_then(Value::as_array) {
            rows.extend(data.iter().cloned());
        }
    }
    let terminal = pages
        .last()
        .with_context(|| format!("{label} omitted its terminal page"))?;
    ensure!(
        terminal.next_uri()?.is_none() && terminal.json()?["stats"]["state"] == "FINISHED",
        "{label} did not reach its original terminal page"
    );
    Ok((
        columns.with_context(|| format!("{label} omitted column metadata"))?,
        rows,
    ))
}

fn with_number_files(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    catalog: &str,
    fixture: &str,
    run: impl FnOnce(&mut ScenarioContext, &mut SqlSession, &str) -> Result<()>,
) -> Result<()> {
    let schema = format!("{catalog}.fixture");
    let table = format!("{schema}.numbers");
    let warehouse = create_warehouse(context, fixture)?;
    let result = (|| -> Result<()> {
        create_catalog(session, catalog, &warehouse)?;
        session.execute(format!("CREATE SCHEMA {schema}"))?;
        session.execute(format!("CREATE TABLE {table} (n BIGINT NOT NULL)"))?;
        // Independent files give the original scheduler distinct scan splits.
        for n in 1..=9 {
            sql::expect_update_count(
                &session.execute(format!("INSERT INTO {table} VALUES (BIGINT '{n}')"))?,
                1,
            )?;
        }
        let counts = sql::integer_column(&session.execute(format!(
            "SELECT record_count FROM {schema}.\"numbers$files\""
        ))?)?;
        ensure!(counts == [1; 9], "expected nine independent source files");
        run(context, session, &table)
    })();
    let cleanup = session
        .execute(format!("DROP CATALOG IF EXISTS {catalog}"))
        .map(|_| ())
        .context("drop the original fixture catalog");
    with_cleanup(result, cleanup)
}

fn json_value_pages(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    table: &str,
) -> Result<()> {
    // The document itself makes the row exceed a Root segment.
    let wide = RootProfileV1::SEGMENT_BYTES;
    let sql = format!(
        r#"WITH source AS (
               SELECT n, n % 3 AS bucket,
                      CASE n
                          WHEN 1 THEN CAST(NULL AS JSON)
                          WHEN 2 THEN JSON 'null'
                          WHEN 3 THEN json_parse(concat(rpad('', 1024, '['), CAST(n AS VARCHAR), rpad('', 1024, ']')))
                          WHEN 8 THEN CAST(rpad(CAST(n AS VARCHAR), {wide}, 'q') AS JSON)
                          ELSE json_parse(concat('{{"b":', CAST(n AS VARCHAR), ',"a":1,"a":2}}'))
                      END AS doc
               FROM {table}
           ), grouped AS (
               SELECT bucket, array_agg(doc ORDER BY n) AS documents
               FROM source GROUP BY bucket
           )
           SELECT bucket, documents[1] AS direct, documents AS nested
           FROM grouped ORDER BY bucket"#
    );
    let root = context.scenario_root().join("json-value-http");
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root,
    )?;
    let plan = session.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' {sql}"
    ))?;
    let mut plan_text = String::new();
    for row in &plan.rows {
        let [TrinoValue::Text(line)] = row.as_slice() else {
            anyhow::bail!("unexpected JSON value EXPLAIN row: {row:?}");
        };
        plan_text.push_str(line);
        plan_text.push('\n');
    }
    std::fs::write(root.join("source-plan.txt"), &plan_text)?;
    ensure!(
        plan_text.contains("EDGE GRAPH"),
        "JSON value source plan has no Exchange"
    );
    let before = json_value_exchange_metrics(context, &root, "before")?;
    let pages = client.execute(&sql)?;
    let after = json_value_exchange_metrics(context, &root, "after")?;
    let (columns, rows) = read_typed_pages(&pages, "JSON value")?;
    ensure!(
        columns[1]["type"] == "json"
            && columns[1]["typeSignature"] == json!({"rawType":"json", "arguments":[]})
            && columns[2]["type"] == "array(json)"
            && columns[2]["typeSignature"]["arguments"][0]
                == json!({"kind":"TYPE", "value":{"rawType":"json", "arguments":[]}}),
        "unexpected JSON value column declarations: {columns}"
    );
    let object = |n| format!(r#"{{"b":{n},"a":1,"a":2}}"#);
    let depth = format!("{}3{}", "[".repeat(1024), "]".repeat(1024));
    let large_document = format!("\"8{}\"", "q".repeat(wide - 1));
    let expected = [
        json!([0, depth, [depth, object(6), object(9)]]),
        json!([1, null, [null, object(4), object(7)]]),
        json!([2, "null", ["null", object(5), large_document]]),
    ];
    ensure!(
        rows == expected,
        "JSON value values differ across direct and aggregate array fields (expected three ordered buckets)"
    );
    let senders = before
        .iter()
        .zip(&after)
        .filter(|(before, after)| after.0 > before.0 && after.1 > before.1)
        .count();
    ensure!(
        senders >= 2,
        "JSON value query lacks observed distributed Task and exchange receipts: {before:?} -> {after:?}"
    );
    context.action("verified JSON value text, SQL NULL and JSON null through actual distributed Tasks and exchange");
    Ok(())
}

fn json_value_exchange_metrics(
    context: &mut ScenarioContext,
    root: &std::path::Path,
    phase: &str,
) -> Result<Vec<(f64, u64)>> {
    let handle = context.handle();
    (0..handle.be_count())
        .map(|index| {
            let text = handle.backend_prometheus_text(index)?;
            std::fs::write(root.join(format!("be-{index}-{phase}.prom")), &text)?;
            let mut samples = text
                .lines()
                .filter_map(|line| line.strip_prefix("novarocks_exchange_shuffle_bytes_total "));
            let bytes = samples
                .next()
                .context("BE exchange bytes metric missing")?
                .parse()?;
            ensure!(
                samples.next().is_none(),
                "duplicate BE exchange bytes metric"
            );
            let tasks = handle.worker_task_execution_tasks_created(index)?;
            Ok((tasks, bytes))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
struct JsonPathEdge {
    edge: u32,
    source_fragment: u32,
    destination_fragment: u32,
    source_stage: u32,
    destination_stage: u32,
    node: i32,
    source_value: u32,
    destination_value: u32,
}

fn explain_json_path_edge(plan: &str) -> Result<JsonPathEdge> {
    let fragments: BTreeMap<u32, &str> = plan
        .split("\nPLAN FRAGMENT ")
        .skip(1)
        .map(|block| -> Result<_> {
            let (id, body) = block.split_once('\n').context("missing fragment body")?;
            Ok((id.parse()?, body))
        })
        .collect::<Result<_>>()?;
    let stage = |fragment| -> Result<u32> {
        Ok(u32::try_from(
            fragments
                .keys()
                .position(|&id| id == fragment)
                .context("unknown fragment")?
                + 1,
        )?)
    };
    let mut matched = Vec::new();
    for (&destination, &body) in &fragments {
        let receiver = PathLineage::read(body);
        for inbound in body.lines().map(str::trim_start) {
            let Some(stream) = inbound.strip_prefix("inbound edge") else {
                continue;
            };
            let Some((edge, stream)) = stream.split_once(" kind=stream ") else {
                continue;
            };
            let Some((endpoint, imports)) = stream.split_once(" imports=[") else {
                continue;
            };
            let (source, node) = endpoint
                .strip_prefix("source=f")
                .and_then(|value| value.split_once(" destination=n"))
                .context("invalid JSON path import endpoint")?;
            let source = source.parse::<u32>()?;
            let Some((imports, distribution)) = imports.split_once("] source-distribution=") else {
                continue;
            };
            if !distribution.contains(" destination-distribution=hash(") {
                continue;
            }
            let sender =
                PathLineage::read(fragments.get(&source).context("invalid import source")?);
            // Separate imports on their value prefixes, leaving commas inside the Arrow type.
            for item in imports.split(",v") {
                let Some((value_and_type, to)) = item.split_once("->v") else {
                    continue;
                };
                let Some((from, ty)) = value_and_type.trim_start_matches('v').split_once(':')
                else {
                    continue;
                };
                if !ty.starts_with("List(") || !ty.contains("LargeBinary") {
                    continue;
                }
                let from: u32 = from.parse()?;
                let to: u32 = to.parse()?;
                if sender.value_originates_from_call(&format!("v{from}"), JSON_PATH_QUERY_ID)
                    && receiver.call_reads(JSON_PATH_VALUE_ID, &format!("v{to}"))
                {
                    matched.push(JsonPathEdge {
                        edge: edge.parse()?,
                        source_fragment: source,
                        destination_fragment: destination,
                        source_stage: stage(source)?,
                        destination_stage: stage(destination)?,
                        node: node.parse()?,
                        source_value: from,
                        destination_value: to,
                    });
                }
            }
        }
    }
    ensure!(
        matched.len() == 1,
        "expected one JSON path payload cut from producer to consumer: {matched:?}"
    );
    Ok(matched[0])
}

/// The CONTRACT renderer exposes input values, expression definitions, roots and value origins.
/// Follow these identities within each fragment before using any runtime route markers.
#[derive(Default)]
pub(super) struct PathLineage<'a> {
    references: BTreeMap<String, Vec<String>>,
    calls: BTreeMap<&'a str, &'a str>,
}

impl<'a> PathLineage<'a> {
    pub(super) fn declaration() -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
    }

    pub(super) fn read(body: &'a str) -> Self {
        let mut lineage = Self::default();
        for line in body.lines().map(str::trim_start) {
            if let Some((id, definition)) = line.split_once(" = ")
                && let Some((_, kind)) = id.split_once(':')
                && id.starts_with('n')
                && (kind.starts_with('e') || kind.starts_with('r'))
            {
                let operands = definition
                    .split_once(" : ")
                    .map_or(definition, |(operands, _)| operands);
                let references = operands
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == ':'))
                    .filter(|word| {
                        word.strip_prefix('v')
                            .is_some_and(|i| i.parse::<u32>().is_ok())
                            || (word.starts_with('n') && word.contains(":e"))
                    })
                    .map(str::to_owned)
                    .collect();
                lineage.references.insert(id.to_owned(), references);
                if operands.starts_with("builtin.scalar/") {
                    lineage.calls.insert(id, operands);
                }
            }
            if let Some((declared, origin)) = line.split_once(" origin=expr(node=")
                && let Some((node, root)) = origin.trim_end_matches(')').split_once(", root=")
                && let Some((value, _)) = declared.split_once(" : ")
            {
                let value = value.split('{').next().unwrap();
                lineage
                    .references
                    .insert(value.to_owned(), vec![format!("{node}:{root}")]);
            }
        }
        lineage
    }

    pub(super) fn value_originates_from_call(&self, value: &str, call: &str) -> bool {
        self.reaches(value, |id| {
            self.calls
                .get(id)
                .is_some_and(|line| line.starts_with(call))
        })
    }

    fn call_reads(&self, call: &str, value: &str) -> bool {
        self.calls
            .iter()
            .any(|(id, line)| line.starts_with(call) && self.reaches(id, |id| id == value))
    }

    pub(super) fn reaches<'b>(&'b self, first: &'b str, matches: impl Fn(&str) -> bool) -> bool {
        let mut seen = BTreeSet::new();
        let mut pending = vec![first];
        while let Some(id) = pending.pop() {
            if matches(id) {
                return true;
            }
            if seen.insert(id)
                && let Some(children) = self.references.get(id)
            {
                pending.extend(children.iter().map(String::as_str));
            }
        }
        false
    }
}

fn json_path_exchange(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    fault: &RootReplyFaultControl,
    success: SelectedStatement,
    cancelled: SelectedStatement,
) -> Result<()> {
    let root = context.scenario_root().join("json-path-exchange");
    std::fs::create_dir_all(&root)?;
    std::fs::write(root.join("source.sql"), JSON_PATH_SQL)?;
    let plan = session.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' {JSON_PATH_SQL}"
    ))?;
    let mut contract = String::new();
    for row in &plan.rows {
        let [TrinoValue::Text(line)] = row.as_slice() else {
            anyhow::bail!("unexpected JSON path EXPLAIN row: {row:?}");
        };
        contract.push_str(line);
        contract.push('\n');
    }
    std::fs::write(root.join("source-plan.txt"), &contract)?;
    let edge = explain_json_path_edge(&contract)?;
    write_json(&root, "edge.json", &edge)?;
    successful_json_path(context, &root, &success, edge)?;
    context.action(
        "verified a nonempty cross-BE JSON path route and the original typed terminal page",
    );
    cancel_json_path(context, &root, &cancelled, edge, fault)?;
    context.action(
        "verified original continuation cancellation and held Data RPC exit before release",
    );
    Ok(())
}

fn write_json(root: &Path, name: &str, value: &impl serde::Serialize) -> Result<()> {
    Ok(std::fs::write(
        root.join(name),
        serde_json::to_vec_pretty(value)?,
    )?)
}

fn start_json_path(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    selected: &SelectedStatement,
) -> Result<(
    RawResponse,
    QueryLifecycleStatementObservation,
    String,
    String,
)> {
    let initial = client.submit(JSON_PATH_SQL)?;
    let first = initial.json()?;
    ensure!(
        initial.status == 200 && first.get("error").is_none(),
        "original JSON path POST failed: {first}"
    );
    let query_id = first["id"]
        .as_str()
        .context("JSON path POST has no query ID")?
        .to_owned();
    let next = initial
        .next_uri()?
        .context("JSON path POST has no continuation")?;
    let observation = match selected.arm_client_query(context, &query_id, JSON_PATH_SQL) {
        Ok(observation) => observation,
        Err(error) => return with_cleanup(Err(error), client.delete(&next).map(|_| ())),
    };
    Ok((initial, observation, query_id, next))
}

fn read_json_path_continuations(
    client: &TrinoClient,
    query_id: &str,
    mut uri: String,
    current: &Mutex<Option<String>>,
) -> Result<Vec<RawResponse>> {
    let mut pages = Vec::new();
    loop {
        let page = client.get(&uri)?;
        let body = page.json()?;
        ensure!(
            page.status == 200 && body["id"] == query_id,
            "unexpected continuation for {query_id}: HTTP {}, {body}",
            page.status
        );
        let next = page.next_uri()?;
        *current.lock().expect("original continuation lock") = next.clone();
        pages.push(page);
        let Some(next) = next else { return Ok(pages) };
        uri = next;
    }
}

fn successful_json_path(
    context: &mut ScenarioContext,
    root: &Path,
    selected: &SelectedStatement,
    edge: JsonPathEdge,
) -> Result<()> {
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root.join("success-http"),
    )?;
    let (initial, observation, query_id, next) = start_json_path(context, &client, selected)?;
    let current = Mutex::new(Some(next.clone()));
    let deadline = context.deadline();
    let primary = (|| -> Result<()> {
        let mut pages = vec![initial];
        pages.extend(read_json_path_continuations(
            &client, &query_id, next, &current,
        )?);
        let (columns, rows) = read_typed_pages(&pages, "cross-BE JSON path")?;
        let bigint = json!({"rawType":"bigint", "arguments":[]});
        let array = json!({"rawType":"array", "arguments":[{"kind":"TYPE", "value":{"rawType":"json", "arguments":[]}}]});
        ensure!(
            columns.as_array().is_some_and(|columns| columns.len() == 3)
                && columns[0]["name"] == "n"
                && columns[0]["typeSignature"] == bigint
                && columns[1]["name"] == "payload"
                && columns[1]["type"] == "array(json)"
                && columns[1]["typeSignature"] == array
                && columns[2]["name"] == "found"
                && columns[2]["typeSignature"] == bigint,
            "JSON path wire declarations differ: {columns}"
        );
        let expected: Vec<_> = (1..=9)
            .map(|n| {
                let doc = format!(r#"{{"v":{n}}}"#);
                json!([n, [&doc, &doc, &doc], n])
            })
            .collect();
        ensure!(
            rows == expected,
            "unexpected ordered JSON path rows: {rows:?}"
        );
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            terminal.worker_node_executions_converged,
            "original successful attempt did not converge"
        );
        verify_json_path_route(
            context,
            root,
            selected,
            &query_id,
            terminal
                .execution_id
                .as_deref()
                .context("success has no original execution ID")?,
            edge,
        )
    })();
    let cleanup = {
        let cancel = if let Some(uri) = current.into_inner().expect("original continuation lock") {
            cancel_continuation(&client, &uri)
        } else {
            Ok(())
        };
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        with_cleanup(cancel, drain)
    };
    with_cleanup(primary, cleanup)
}

fn json_path_binding(
    context: &mut ScenarioContext,
    index: usize,
    selected: &SelectedStatement,
) -> Result<Option<novarocks_dev_controls::target_binding::StatementExecutionBinding>> {
    let handle = context.handle();
    let read = |action: ObservationAction| {
        handle.selected_execution_observation_binding(index, action.as_str(), &selected.token, None)
    };
    let [Some(task), Some(exchange)] = [read(ROUTE_OBSERVATIONS[0])?, read(ROUTE_OBSERVATIONS[1])?]
    else {
        return Ok(None);
    };
    ensure!(
        task == exchange && task.process()? == handle.worker_process_id(index)?,
        "JSON path observation grants differ from the original BE process"
    );
    Ok(Some(task))
}

const ROUTE_FIELDS: [&str; 9] = [
    "execution_id",
    "source",
    "source_stage",
    "source_task",
    "destination",
    "destination_stage",
    "destination_task",
    "node_id",
    "sender_ordinal",
];

fn verify_json_path_route(
    context: &mut ScenarioContext,
    root: &Path,
    selected: &SelectedStatement,
    query_id: &str,
    execution_id: &str,
    edge: JsonPathEdge,
) -> Result<()> {
    let source_stage = edge.source_stage.to_string();
    let destination_stage = edge.destination_stage.to_string();
    let node = edge.node.to_string();
    loop {
        let mut custody = BTreeSet::new();
        let mut consumed = BTreeSet::new();
        for index in 0..context.handle().be_count() {
            let Some(binding) = json_path_binding(context, index, selected)? else {
                continue;
            };
            let execution = format!(
                "{}:{}:{}",
                binding.query_id_hi, binding.query_id_lo, binding.attempt_id
            );
            ensure!(
                execution == execution_id,
                "BE grant identifies a different JSON path attempt"
            );
            let log = context.handle().be_current_log_contents(index)?;
            let scoped: Vec<_> = log
                .lines()
                .filter(|line| marker_field(line, "execution_id") == Some(execution_id))
                .collect();
            for line in &scoped {
                if marker_field(line, "source_stage") != Some(source_stage.as_str())
                    || marker_field(line, "destination_stage") != Some(destination_stage.as_str())
                    || marker_field(line, "node_id") != Some(node.as_str())
                    || marker_field(line, "source") == marker_field(line, "destination")
                {
                    continue;
                }
                let route = ROUTE_FIELDS
                    .iter()
                    .map(|name| marker_field(line, name).map(str::to_owned))
                    .collect::<Option<Vec<_>>>();
                let Some(route) = route else { continue };
                if line.contains(EXCHANGE_GRANT_ONLY_PROBE)
                    && marker_field(line, "event") == Some("data_custody_received")
                    && marker_field(line, "source") == Some(binding.worker_process_id.as_str())
                {
                    custody.insert(route);
                } else if line.contains(EXCHANGE_SNAPSHOT)
                    && marker_field(line, "event") == Some("receiver_consumed")
                    && marker_field(line, "destination") == Some(binding.worker_process_id.as_str())
                {
                    consumed.insert(route);
                }
            }
            std::fs::write(
                root.join(format!("success-be-{index}.log")),
                scoped.join("\n"),
            )?;
        }
        let routes: Vec<_> = custody
            .intersection(&consumed)
            .map(|route| {
                ROUTE_FIELDS
                    .into_iter()
                    .zip(route)
                    .collect::<BTreeMap<_, _>>()
            })
            .collect();
        if !routes.is_empty() {
            return write_json(
                root,
                "success-routes.json",
                &json!({"client_query_id":query_id, "edge":edge, "routes":routes}),
            );
        }
        let remaining =
            context.remaining("match exact nonempty JSON path sender and receiver route")?;
        thread::park_timeout(remaining.min(ROUTE_POLL));
    }
}

fn cancel_continuation(client: &TrinoClient, uri: &str) -> Result<()> {
    let reply = client.delete(uri)?;
    ensure!(
        reply.status == 204,
        "original Trino continuation DELETE returned HTTP {}",
        reply.status
    );
    Ok(())
}

fn arm_json_path_fault(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    selected: &SelectedStatement,
    edge: JsonPathEdge,
) -> Result<ExchangeFaultCandidate> {
    loop {
        let remaining = context.remaining("bind the original JSON path Data RPC")?;
        capture_healthy(fault)?;
        if let Some(candidate) = fault.exchange_candidate() {
            let stream = candidate.target.stream();
            let source = stream.source().task();
            let destination = stream.destination();
            ensure!(
                source.query_execution_id() == destination.query_execution_id()
                    && source.worker_process_id() != destination.worker_process_id()
                    && source.worker_process_id() == candidate.caller
                    && destination.worker_process_id()
                        == context
                            .handle()
                            .worker_process_id(candidate.backend_index)?
                    && source.stage_id().get() == edge.source_stage
                    && destination.stage_id().get() == edge.destination_stage
                    && stream.destination_node().get() == edge.node,
                "captured Data RPC does not match the explained cross-BE JSON path cut {edge:?}: {candidate:?}"
            );
            let mut granted = BTreeSet::new();
            for index in 0..context.handle().be_count() {
                let process = context.handle().worker_process_id(index)?;
                if process != source.worker_process_id()
                    && process != destination.worker_process_id()
                {
                    continue;
                }
                if let Some(binding) = json_path_binding(context, index, selected)? {
                    ensure!(
                        binding.execution()? == source.query_execution_id(),
                        "captured Data RPC is not the nominated cancellation attempt"
                    );
                    granted.insert(process);
                }
            }
            if granted.len() == 2 {
                fault.arm_exchange_exact(&candidate)?;
                return Ok(candidate);
            }
        }
        thread::park_timeout(remaining.min(ROUTE_POLL));
    }
}

fn verify_cancelled_json_path(pages: &[RawResponse]) -> Result<()> {
    let (terminal, prefix) = pages
        .split_last()
        .context("cancelled query omitted the terminal page")?;
    for page in prefix {
        ensure!(
            page.json()?.get("error").is_none(),
            "query failed before the cancellation terminal page"
        );
    }
    let body = terminal.json()?;
    ensure!(
        terminal.next_uri()?.is_none()
            && body["error"]["errorName"] == "USER_CANCELED"
            && body["error"]["errorCode"] == 3,
        "unexpected cancellation terminal page: {body}"
    );
    Ok(())
}

fn cancel_json_path(
    context: &mut ScenarioContext,
    root: &Path,
    selected: &SelectedStatement,
    edge: JsonPathEdge,
    fault: &RootReplyFaultControl,
) -> Result<()> {
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root.join("cancel-http"),
    )?;
    let capture_deadline = Instant::now() + Duration::from_secs(5);
    ensure!(
        capture_deadline < context.deadline(),
        "original scenario budget cannot cover Data capture"
    );
    fault.begin_exchange_capture_on(
        ExchangeFaultAction::HoldDataBeforeForward,
        ExchangeFaultSelector {
            destination_node: Some(edge.node),
            source_stage: Some(StageId::new(edge.source_stage)?),
            destination_stage: Some(StageId::new(edge.destination_stage)?),
            cross_backend_only: true,
            ..Default::default()
        },
        capture_deadline,
    )?;
    let result = (|| -> Result<()> {
        let (initial, observation, query_id, next) = start_json_path(context, &client, selected)?;
        let current = Mutex::new(Some(next.clone()));
        let primary = thread::scope(|scope| -> Result<()> {
            let reader =
                scope.spawn(|| read_json_path_continuations(&client, &query_id, next, &current));
            let mut delete_sent = false;
            let outcome = (|| -> Result<_> {
                let candidate = arm_json_path_fault(context, fault, selected, edge)?;
                loop {
                    let remaining =
                        context.remaining("observe the exact unforwarded JSON path Data RPC")?;
                    capture_healthy(fault)?;
                    let held = fault.exchange_observation();
                    if held.armed
                        && !held.released
                        && held.active_target_streams > 0
                        && held.attempts.iter().any(|rpc| {
                            rpc.candidate == candidate
                                && rpc.data_forward_held_at_millis.is_some()
                                && rpc.request_forwarded_at_millis.is_none()
                                && rpc.stream_future_exited_at_millis.is_none()
                        })
                    {
                        write_json(root, "cancel-held.json", &held)?;
                        break;
                    }
                    thread::park_timeout(remaining.min(ROUTE_POLL));
                }
                let uri = current
                    .lock()
                    .expect("original continuation lock")
                    .clone()
                    .context("held query no longer exposes its original continuation")?;
                cancel_continuation(&client, &uri)?;
                delete_sent = true;
                let exited = await_fault_exit(context, fault)?;
                write_json(root, "cancel-rpc-exit-before-release.json", &exited)?;
                ensure!(
                    exited.armed
                        && !exited.released
                        && exited.attempts.iter().any(|rpc| rpc.candidate == candidate
                            && rpc.data_forward_held_at_millis.is_some()
                            && rpc.request_forwarded_at_millis.is_none()
                            && rpc.peer_cancelled
                            && rpc.stream_future_exited_at_millis.is_some()),
                    "the originally held RPC did not observe peer cancel and actual exit before release"
                );
                Ok(candidate)
            })();
            fault.release_exchange();
            let cancel = if !delete_sent
                && let Some(uri) = current.lock().expect("original continuation lock").clone()
            {
                cancel_continuation(&client, &uri)
            } else {
                Ok(())
            };
            let joined = reader
                .join()
                .map_err(|_| anyhow::anyhow!("original Trino reader panicked"))
                .and_then(|result| result);
            let held = with_cleanup(
                outcome,
                with_cleanup(
                    joined
                        .as_ref()
                        .map(|_| ())
                        .map_err(|error| anyhow::anyhow!("join original Trino reader: {error:#}")),
                    cancel,
                ),
            )?;
            let mut pages = vec![initial];
            pages.extend(joined?);
            verify_cancelled_json_path(&pages)?;
            let deadline = context.deadline();
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
            let execution = held.target.stream().source().task().query_execution_id();
            let execution = format!(
                "{}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
            ensure!(
                terminal.worker_node_executions_converged
                    && terminal.execution_id.as_deref() == Some(execution.as_str()),
                "cancelled attempt did not converge under the original Data RPC identity"
            );
            write_json(
                root,
                "cancel-statement-exit.json",
                &json!({"client_query_id":query_id,
                "execution_id":execution,"reader_joined":true,"node_executions_converged":true,
                "rule_released":fault.exchange_observation().released}),
            )
        });
        let deadline = context.deadline();
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        with_cleanup(primary, drain)
    })();
    fault.release_exchange();
    let exit = await_fault_exit(context, fault)
        .and_then(|state| write_json(root, "cancel-final-fault.json", &state));
    let idle = await_flow_idle(context)
        .and_then(|state| write_json(root, "cancel-final-flow.json", &state));
    with_cleanup(result, with_cleanup(exit, idle))
}

impl Scenario for DeepWideTypes {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.result")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Task and Exchange observations for the fault-scenario profile",
            ))
    }

    fn name(&self) -> &'static str {
        "query-output/deep-wide-types"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            matches!(
                profile,
                LaunchProfile::FaultScenario | LaunchProfile::Performance
            ),
            "deep types require the fault-scenario or performance launch profile"
        );
        Ok(())
    }

    fn configure_launch_profile(&self, profile: LaunchProfile) {
        self.observe
            .store(profile == LaunchProfile::FaultScenario, Ordering::Relaxed);
    }

    fn test_session_plan(
        &self,
        _: &crate::scenario::ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        if !self.observe.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let observations = (0..cluster_size)
            .flat_map(|index| {
                [
                    ObservationAction::TaskProtocol,
                    ObservationAction::ExchangeSnapshot,
                ]
                .map(|action| (index, action.as_str(), None))
            })
            .collect();
        Ok(Some(self.intent.freeze(
            vec![StatementSpec {
                sql: deep_wide_query("deep_wide_output.fixture.numbers", true),
                faults: vec![],
                observations,
            }],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("deep-type resource baseline missing")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let selected = if context.launch_profile() == LaunchProfile::FaultScenario {
            Some(self.intent.take(0)?)
        } else {
            None
        };
        let result = with_number_files(
            context,
            &mut session,
            "deep_wide_output",
            "deep-wide-output",
            |context, session, table| deep_wide_pages(context, session, table, selected.as_ref()),
        );
        let result = result.and_then(|()| verify_deep_type_refusal(context));
        let deadline = context.deadline();
        let convergence = context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline);
        with_cleanup(result, convergence)
    }
}

impl Scenario for OrderedAggregateDepth {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("aggregate")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "ordered-aggregate Exchange snapshots for the fault-scenario profile",
            ))
    }

    fn name(&self) -> &'static str {
        "query-output/ordered-aggregate-depth64"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            matches!(
                profile,
                LaunchProfile::FaultScenario | LaunchProfile::Performance
            ),
            "ordered aggregates require the fault-scenario or performance launch profile"
        );
        Ok(())
    }

    fn configure_launch_profile(&self, profile: LaunchProfile) {
        self.observe
            .store(profile == LaunchProfile::FaultScenario, Ordering::Relaxed);
    }

    fn test_session_plan(
        &self,
        _: &crate::scenario::ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        if !self.observe.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let observations = (0..cluster_size)
            .map(|index| (index, ObservationAction::ExchangeSnapshot.as_str(), None))
            .collect();
        Ok(Some(self.intent.freeze(
            vec![StatementSpec {
                sql: ordered_aggregate_query("ordered_aggregate.fixture.numbers"),
                faults: vec![],
                observations,
            }],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("ordered aggregate resource baseline missing")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let selected = if context.launch_profile() == LaunchProfile::FaultScenario {
            Some(self.intent.take(0)?)
        } else {
            None
        };
        let result = with_number_files(
            context,
            &mut session,
            "ordered_aggregate",
            "ordered-aggregate-output",
            |context, session, table| {
                ordered_aggregate_pages(context, session, table, selected.as_ref())
            },
        );
        let deadline = context.deadline();
        let convergence = context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline);
        with_cleanup(result, convergence)
    }
}

fn ordered_aggregate_query(table: &str) -> String {
    let depth = TYPE_DEPTH - 2;
    let value = format!("{}n{}", "[".repeat(depth), "]".repeat(depth));
    let leaf = "[1]".repeat(depth);
    let items = (1..=8)
        .map(|i| format!("items[{i}]{leaf}"))
        .collect::<Vec<_>>();
    format!(
        "WITH input AS (
             SELECT n, IF(n IN (2,8), CAST(NULL AS BIGINT), n%4) AS k, {value} AS v
             FROM {table}
         ), grouped AS (
             SELECT IF(n<10, 17, 23) AS g,
                    array_agg(v ORDER BY k DESC NULLS FIRST, n ASC) FILTER (WHERE n<>3) AS items,
                    count(*) AS total, sum(n) AS combined,
                    listagg(CAST(n AS VARCHAR), ',') WITHIN GROUP (ORDER BY k ASC NULLS LAST, n DESC)
                        FILTER (WHERE n<>3) AS listed
             FROM input GROUP BY IF(n<10, 17, 23)
         )
         SELECT g, total, combined, cardinality(items), {}, listed FROM grouped",
        items.join(", "),
    )
}

fn ordered_aggregate_pages(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    table: &str,
    selected: Option<&SelectedStatement>,
) -> Result<()> {
    let query = ordered_aggregate_query(table);
    let root = context.scenario_root().join("ordered-aggregate-http");
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root,
    )?
    .with_session(&[("x-trino-session", "task_concurrency=4")]);
    let explain = session.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT', task_concurrency = 4 {query}"
    ))?;
    let mut plan = String::new();
    for row in &explain.rows {
        let [TrinoValue::Text(line)] = row.as_slice() else {
            anyhow::bail!("unexpected ordered aggregate EXPLAIN row: {row:?}");
        };
        plan.push_str(line);
        plan.push('\n');
    }
    std::fs::write(root.join("source.sql"), &query)?;
    std::fs::write(root.join("source-plan.txt"), &plan)?;
    let mut fragment = 0;
    let mut fragments = BTreeSet::new();
    let mut routes = Vec::new();
    for line in plan.lines() {
        if let Some(header) = line.strip_prefix("PLAN FRAGMENT ") {
            fragment = header.parse::<u32>()?;
            fragments.insert(fragment);
        }
        if line.trim_start().starts_with("inbound edge")
            && line.contains("destination-distribution=hash")
            && line.matches("List(").count() == TYPE_DEPTH - 2
        {
            let source = marker_field(line, "source")
                .and_then(|s| s.strip_prefix('f'))
                .context("raw group route has no source fragment")?
                .parse::<u32>()?;
            let node = marker_field(line, "destination")
                .and_then(|n| n.strip_prefix('n'))
                .context("raw group route has no receiving node")?;
            routes.push((source, fragment, node));
        }
    }
    let [(source, destination, node)] = routes.as_slice() else {
        anyhow::bail!("expected one hash exchange of full raw ordered rows: {routes:?}");
    };
    let stage = |f| (fragments.range(..f).count() + 1).to_string();
    let pages = if let Some(selected) = selected {
        observe_statement(context, &client, selected, &query)?
    } else {
        client.execute(&query)?
    };
    let (_, rows) = read_typed_pages(&pages, "ordered aggregate at the depth limit")?;
    ensure!(
        rows == [json!([
            17,
            9,
            45,
            8,
            2,
            8,
            7,
            6,
            1,
            5,
            9,
            4,
            "4,9,5,1,6,7,8,2"
        ])],
        "ordered raw-row aggregate changed its group, FILTER, or order: {rows:?}"
    );
    if let Some(selected) = selected {
        verify_ordered_input_routes(
            context,
            selected,
            (&stage(*source), &stage(*destination), node),
            &root,
            false,
        )?;
    }

    verify_additional_ordered_groups(context, session, table, &root, selected.is_none())?;

    let type_name = format!(
        "{}BIGINT{}",
        "ARRAY(".repeat(TYPE_DEPTH - 1),
        ")".repeat(TYPE_DEPTH - 1)
    );
    let tasks = |context: &mut ScenarioContext| {
        let owner = context.handle();
        (0..owner.be_count())
            .map(|i| owner.worker_task_execution_tasks_created(i))
            .collect::<Result<Vec<_>>>()
    };
    let before = tasks(context)?;
    let pages = client.execute(&format!(
        "SELECT cardinality(array_agg(CAST(NULL AS {type_name}) ORDER BY n)) FROM {table}"
    ))?;
    let terminal = pages.last().context("missing ordered D+1 rejection")?;
    let error = &terminal.json()?["error"];
    ensure!(
        terminal.next_uri()?.is_none()
            && error["errorName"] == "NOT_SUPPORTED"
            && error["message"]
                .as_str()
                .is_some_and(|message| message.contains(&format!("depth limit of {TYPE_DEPTH}"))),
        "unexpected ordered D+1 SQL verdict: {error}"
    );
    ensure!(
        tasks(context)? == before,
        "ordered D+1 SQL created a BE Task"
    );
    context
        .action("verified complete ordered aggregation of raw rows at D and SQL rejection at D+1");
    Ok(())
}

fn verify_additional_ordered_groups(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    table: &str,
    root: &Path,
    verify_single_edge: bool,
) -> Result<()> {
    let grouped = session.execute(format!(
        "SELECT n%2 AS g, array_agg(DISTINCT n%3 ORDER BY n%3 DESC) AS items
         FROM {table} GROUP BY n%2 ORDER BY g"
    ))?;
    for (g, expected) in [0, 1].into_iter().zip(&grouped.rows) {
        ensure!(
            matches!(expected.as_slice(), [TrinoValue::Integer(actual), TrinoValue::Array(items)]
                if *actual == g && items == &[TrinoValue::Integer(2), TrinoValue::Integer(1), TrinoValue::Integer(0)]),
            "grouped ordered DISTINCT produced {expected:?}"
        );
    }
    ensure!(
        grouped.rows.len() == 2,
        "expected two complete DISTINCT groups"
    );

    let depth = TYPE_DEPTH - 3;
    let value = format!("{}n{}", "[".repeat(depth), "]".repeat(depth));
    let key = format!(
        "{}n{}",
        "[".repeat(TYPE_DEPTH - 1),
        "]".repeat(TYPE_DEPTH - 1)
    );
    let leaf = "[1]".repeat(depth);
    let scalar = format!(
        "SELECT cardinality(items) AS items_count, items[1]{leaf} AS first, items[9]{leaf} AS last
         FROM (SELECT array_agg({value} ORDER BY {key} DESC) AS items FROM {table}) grouped"
    );
    let before = if verify_single_edge {
        let explain = session.execute(format!(
            "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' {scalar}"
        ))?;
        let text = explain
            .rows
            .iter()
            .filter_map(|row| match row.as_slice() {
                [TrinoValue::Text(line)] => Some(line.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(root.join("scalar-release-plan.txt"), &text)?;
        let edges = text
            .lines()
            .filter(|line| line.starts_with("  edge") && line.contains("kind=stream"))
            .count();
        ensure!(
            edges == 1,
            "release raw scalar aggregate requires one target stream"
        );
        Some(deep_exchange_metrics(
            context,
            root,
            "ordered-scalar-before",
        )?)
    } else {
        None
    };
    let scalar = session.execute(scalar)?;
    ensure!(
        matches!(scalar.rows.as_slice(), [row]
            if matches!(row.as_slice(), [TrinoValue::Integer(9), TrinoValue::Integer(9), TrinoValue::Integer(1)])),
        "no-key aggregate with a depth-64 order key returned {:?}",
        scalar.rows
    );
    if let Some(before) = before {
        let after = deep_exchange_metrics(context, root, "ordered-scalar-after")?;
        let root_owners = before
            .iter()
            .zip(&after)
            .enumerate()
            .filter_map(|(index, (old, new))| {
                (new.0.checked_sub(old.0) == Some(1)).then_some(index)
            })
            .collect::<Vec<_>>();
        ensure!(
            root_owners.len() == 1,
            "expected one BE to finish the scalar root"
        );
        ensure!(
            before
                .iter()
                .zip(&after)
                .enumerate()
                .any(|(index, (old, new))| index != root_owners[0] && new.1 > old.1),
            "no other BE acknowledged nonempty data on the one ordered scalar raw input edge"
        );
    }
    Ok(())
}

pub(super) fn verify_ordered_input_routes(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    route: (&str, &str, &str),
    root: &Path,
    require_distributed: bool,
) -> Result<BTreeSet<(String, String)>> {
    let (source_stage, destination_stage, node_id) = route;
    let deadline = context.deadline();
    loop {
        let mut receivers = std::collections::BTreeMap::<_, BTreeSet<_>>::new();
        for index in 0..context.handle().be_count() {
            let handle = context.handle();
            let Some(binding) = handle.selected_execution_observation_binding(
                index,
                ObservationAction::ExchangeSnapshot.as_str(),
                &selected.token,
                None,
            )?
            else {
                continue;
            };
            let execution = format!(
                "{}:{}:{}",
                binding.query_id_hi, binding.query_id_lo, binding.attempt_id
            );
            let log = handle.be_current_log_contents(index)?;
            let mut records = Vec::new();
            for line in log.lines() {
                if !line.contains(EXCHANGE_SNAPSHOT)
                    || marker_field(line, "event") != Some("receiver_consumed")
                    || marker_field(line, "execution_id") != Some(execution.as_str())
                    || marker_field(line, "source_stage") != Some(source_stage)
                    || marker_field(line, "destination_stage") != Some(destination_stage)
                    || marker_field(line, "node_id") != Some(node_id)
                    || marker_field(line, "destination") != Some(binding.worker_process_id.as_str())
                    || !marker_field(line, "sequence")
                        .and_then(|sequence| sequence.parse::<u64>().ok())
                        .is_some_and(|sequence| sequence > 1)
                {
                    continue;
                }
                let source = marker_field(line, "source").context("raw input has no source BE")?;
                let task = marker_field(line, "destination_task")
                    .context("raw input has no owning Task")?;
                receivers
                    .entry((binding.worker_process_id.clone(), task.to_owned()))
                    .or_default()
                    .insert(source.to_owned());
                records.push(line);
            }
            std::fs::write(
                root.join(format!("be-{index}-ordered-input.log")),
                records.join("\n"),
            )?;
        }
        let shared = receivers.values().any(|sources| sources.len() >= 2);
        let distributed = receivers
            .keys()
            .map(|(worker, _)| worker)
            .collect::<BTreeSet<_>>()
            .len()
            >= 2;
        if shared && (!require_distributed || distributed) {
            return Ok(receivers.into_keys().collect());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "expected raw rows from multiple source BEs for one group: {receivers:?}"
        );
        std::thread::sleep(remaining.min(std::time::Duration::from_millis(25)));
    }
}

const TYPE_DEPTH: usize = 64;
const ROW_WIDTH: usize = 64;

fn deep_wide_query(table: &str, observe: bool) -> String {
    let deep = |leaf: &str| {
        format!(
            "{}{leaf}{}",
            "[".repeat(TYPE_DEPTH - 1),
            "]".repeat(TYPE_DEPTH - 1)
        )
    };
    let wide = |leaf: i64| {
        let mut inner = vec!["0".to_owned(); ROW_WIDTH];
        inner[ROW_WIDTH - 1] = leaf.to_string();
        let inner = format!("ROW({})", inner.join(","));
        let mut outer = vec![format!("ROW({})", vec!["0"; ROW_WIDTH].join(",")); ROW_WIDTH];
        outer[ROW_WIDTH - 1] = inner;
        format!("ROW({})", outer.join(","))
    };
    let even = deep("BIGINT '7'");
    let odd = deep("BIGINT '19'");
    let null = deep("CAST(NULL AS BIGINT)");
    let leaf = "[1]".repeat(TYPE_DEPTH - 1);
    let even_wide = wide(41);
    let odd_wide = wide(73);
    if observe {
        // Every scan key matches a VALUES row. Preserve the distributed scan
        // on the left so only the constant side can be broadcast. Include
        // the right key in the sort so the TopN needs the joined rows.
        return format!(
            "SELECT n, deep{leaf} AS leaf, wide[{ROW_WIDTH}][{ROW_WIDTH}] AS corner \
             FROM (SELECT n, deep, wide FROM {table} LEFT JOIN \
                   (VALUES (BIGINT '0',{even},{even_wide}), (BIGINT '1',{odd},{odd_wide}), \
                           (BIGINT '9',{null},{odd_wide})) original(k,deep,wide) \
                   ON (CASE WHEN n=9 THEN 9 ELSE n%2 END)=k ORDER BY n, k LIMIT 9) t ORDER BY n"
        );
    }
    format!(
        "SELECT n, deep{leaf} AS leaf, wide[{ROW_WIDTH}][{ROW_WIDTH}] AS corner \
         FROM (SELECT n, CASE WHEN n=9 THEN {null} WHEN n%2=0 THEN {even} ELSE {odd} END AS deep, \
               IF(n%2=0,{even_wide},{odd_wide}) AS wide FROM {table} ORDER BY n LIMIT 9) t \
         ORDER BY n"
    )
}

fn deep_wide_pages(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    table: &str,
    selected: Option<&SelectedStatement>,
) -> Result<()> {
    let query = deep_wide_query(table, selected.is_some());
    let root = context.scenario_root().join("deep-wide-http");
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root,
    )?;
    // Keep the joined values distributed until the TopN exchange. The
    // contract plan and observed statement must use the same distribution.
    let (client, distribution) = if selected.is_some() {
        (
            client.with_session(&[("x-trino-session", "join_distribution_type=BROADCAST")]),
            ", join_distribution_type = 'BROADCAST'",
        )
    } else {
        (client, "")
    };
    let explain = session.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'{distribution} {query}"
    ))?;
    let mut plan_text = String::new();
    for row in &explain.rows {
        let [TrinoValue::Text(line)] = row.as_slice() else {
            anyhow::bail!("unexpected deep-type EXPLAIN row: {row:?}");
        };
        plan_text.push_str(line);
        plan_text.push('\n');
    }
    std::fs::write(root.join("source.sql"), &query)?;
    std::fs::write(root.join("source-plan.txt"), &plan_text)?;
    let edges: Vec<_> = plan_text
        .lines()
        .filter(|line| line.starts_with("  edge") && line.contains("kind=stream"))
        .collect();
    if selected.is_none() {
        ensure!(edges.len() == 1, "expected one target stream: {edges:?}");
    }
    let root_fragment = plan_text
        .lines()
        .find_map(|line| line.strip_prefix("RESULT PORT fragment="))
        .and_then(|tail| tail.split_once(','))
        .map(|(fragment, _)| fragment)
        .context("the compiled plan has no root fragment")?;
    let fragments: BTreeSet<u32> = plan_text
        .lines()
        .filter_map(|line| line.strip_prefix("PLAN FRAGMENT "))
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    let stage = |fragment: &str| -> Result<String> {
        let fragment = fragment.parse::<u32>()?;
        // Scheduling assigns stage IDs in increasing fragment ID order.
        ensure!(fragments.contains(&fragment), "unknown fragment {fragment}");
        Ok((fragments.range(..fragment).count() + 1).to_string())
    };
    let root_header = format!("PLAN FRAGMENT {root_fragment}\n");
    let root_plan = plan_text
        .split_once(&root_header)
        .map(|(_, plan)| plan.split("\nPLAN FRAGMENT ").next().unwrap())
        .context("the compiled plan has no root fragment body")?;
    let imports: Vec<_> = root_plan
        .lines()
        .filter(|line| {
            line.trim_start().starts_with("inbound edge")
                && line.contains("destination-distribution=singleton")
                && line.matches("List(").count() == TYPE_DEPTH - 1
                && line.matches("Struct(").count() == ROW_WIDTH + 1
        })
        .collect();
    ensure!(
        imports.len() == 1,
        "the root must import the full deep and wide values"
    );
    let import_field = |prefix| {
        imports[0]
            .split_ascii_whitespace()
            .find_map(|word| word.strip_prefix(prefix))
    };
    let destination_node = import_field("destination=n").context("target cut has no node")?;
    let sender_stage = stage(import_field("source=f").context("target cut has no source")?)?;
    let root_stage = stage(root_fragment)?;
    let mut pool_references = BTreeSet::new();
    if selected.is_some() {
        let mut deep_references = BTreeSet::new();
        let mut wide_references = BTreeSet::new();
        for line in plan_text.lines() {
            let Some((_, reference)) = line.split_once("constant-reference(pool=") else {
                continue;
            };
            let Some((reference, _)) = reference.split_once(')') else {
                continue;
            };
            let (pool, ordinal) = reference
                .split_once(", ordinal=")
                .context("constant reference has no original ordinal")?;
            let reference = (pool.parse::<u32>()?, ordinal.parse::<usize>()?);
            if line.matches("List(").count() == TYPE_DEPTH - 1 {
                deep_references.insert(reference);
            }
            if line.matches("Struct(").count() == ROW_WIDTH + 1 {
                wide_references.insert(reference);
            }
        }
        ensure!(
            deep_references.len() >= 3 && wide_references.len() >= 2,
            "expected complete constant references for all target values: lists={deep_references:?}, rows={wide_references:?}"
        );
        pool_references.extend(deep_references);
        pool_references.extend(wide_references);
    }

    let before_roles = context.handle().launched_worker_topology()?;
    let before = deep_exchange_metrics(context, &root, "before")?;
    let pages = if let Some(selected) = selected {
        observe_statement(context, &client, selected, &query)?
    } else {
        client.execute(&query)?
    };
    let after = deep_exchange_metrics(context, &root, "after")?;
    let after_roles = context.handle().launched_worker_topology()?;
    ensure!(
        before_roles
            .iter()
            .map(|role| &role.process_id)
            .eq(after_roles.iter().map(|role| &role.process_id)),
        "the BE identity changed while observing the target exchange"
    );
    let (columns, rows) = read_typed_pages(&pages, "deep and wide values")?;
    ensure!(
        columns[1]["type"] == "bigint" && columns[2]["type"] == "integer",
        "deep and wide values were not consumed before the Trino projection: {columns}"
    );
    let expected: Vec<_> = (1..=9)
        .map(|n| {
            let leaf = if n == 9 {
                None
            } else if n % 2 == 0 {
                Some(7)
            } else {
                Some(19)
            };
            let corner = if n % 2 == 0 { 41 } else { 73 };
            json!([n, leaf, corner])
        })
        .collect();
    ensure!(rows == expected, "incorrect deep and wide leaves: {rows:?}");

    if let Some(selected) = selected {
        let source_fragment = plan_text
            .lines()
            .find(|line| line.trim_start().starts_with("VALUES [fragment="))
            .and_then(|line| line.split_once("[fragment="))
            .and_then(|(_, tail)| tail.split_once(','))
            .map(|(fragment, _)| fragment)
            .context("no VALUES fragment in the compiled plan")?;
        verify_deep_type_observations(
            context,
            selected,
            (sender_stage.as_str(), root_stage.as_str(), destination_node),
            source_fragment,
            &pool_references,
            &root,
        )?;
        return Ok(());
    }

    let receivers: Vec<_> = before
        .iter()
        .zip(&after)
        .enumerate()
        .filter(|(_, (old, new))| new.0.checked_sub(old.0) == Some(1))
        .map(|(index, _)| index)
        .collect();
    ensure!(
        receivers.len() == 1
            && before
                .iter()
                .zip(&after)
                .enumerate()
                .all(|(index, (old, new))| index == receivers[0] || new.0 == old.0),
        "the single receiving Root EOF must have an exact BE owner: {before:?} -> {after:?}"
    );
    ensure!(
        before
            .iter()
            .zip(&after)
            .enumerate()
            .any(|(index, (old, new))| index != receivers[0] && new.1 > old.1),
        "no different BE acknowledged bytes on the single target stream"
    );
    Ok(())
}

pub(super) fn observe_statement(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    selected: &SelectedStatement,
    query: &str,
) -> Result<Vec<RawResponse>> {
    Ok(observe_bound_statement(context, client, selected, query)?.0)
}

/// Also return the FE observation, for callers that drain it afterwards.
pub(super) fn observe_bound_statement(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    selected: &SelectedStatement,
    query: &str,
) -> Result<(Vec<RawResponse>, QueryLifecycleStatementObservation)> {
    let initial = client.submit(query)?;
    let next = initial
        .next_uri()?
        .context("missing original continuation")?;
    let first = initial.json()?;
    let query_id = first["id"]
        .as_str()
        .context("missing original statement ID")?;
    let observation = match selected.arm_client_query(context, query_id, query) {
        Ok(observation) => observation,
        Err(error) => return with_cleanup(Err(error), client.delete(&next).map(|_| ())),
    };
    let mut pages = vec![initial, client.get(&next)?];
    while let Some(uri) = pages.last().unwrap().next_uri()? {
        pages.push(client.get(&uri)?);
    }
    Ok((pages, observation))
}

fn marker_field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|word| word.split_once('='))
        .find_map(|(name, value)| (name == key).then_some(value))
}

fn verify_deep_type_observations(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    target_route: (&str, &str, &str),
    source_fragment: &str,
    pool_references: &BTreeSet<(u32, usize)>,
    artifact_root: &Path,
) -> Result<()> {
    let (sender_stage, root_stage, destination_node) = target_route;
    let deadline = context.deadline();
    loop {
        let mut accepted_values = BTreeSet::new();
        let mut data_routes = BTreeSet::new();
        let mut consumed_routes = BTreeSet::new();
        for index in 0..context.handle().be_count() {
            let handle = context.handle();
            let binding = handle.selected_execution_observation_binding(
                index,
                ObservationAction::TaskProtocol.as_str(),
                &selected.token,
                None,
            )?;
            let Some(binding) = binding else { continue };
            let execution = format!(
                "{}:{}:{}",
                binding.query_id_hi, binding.query_id_lo, binding.attempt_id,
            );
            let log = handle.be_current_log_contents(index)?;
            let scoped: Vec<_> = log
                .lines()
                .filter(|line| marker_field(line, "execution_id") == Some(execution.as_str()))
                .collect();

            for source in scoped.iter().copied().filter(|line| {
                (line.contains(TASK_VALUES_SOURCE) || line.contains(TASK_VALUES_CAST_SOURCE))
                    && marker_field(line, "fragment") == Some(source_fragment)
            }) {
                let same_task = |other: &str| {
                    ["backend", "stage", "task"]
                        .into_iter()
                        .all(|key| marker_field(source, key) == marker_field(other, key))
                };
                let pool =
                    marker_field(source, "pool_id").and_then(|value| value.parse::<u32>().ok());
                let ordinals = marker_field(source, "first_ordinal")
                    .and_then(|value| value.parse::<usize>().ok())
                    .zip(
                        marker_field(source, "length")
                            .and_then(|value| value.parse::<usize>().ok()),
                    )
                    .and_then(|(first, length)| Some(first..first.checked_add(length)?));
                if let Some((pool, ordinals)) = pool.zip(ordinals) {
                    let record_present = scoped.iter().copied().any(|record| {
                        record.contains(TASK_CONSTANT_IPC_RECORD)
                            && same_task(record)
                            && marker_field(record, "fragment") == Some(source_fragment)
                            && marker_field(record, "pool_id") == marker_field(source, "pool_id")
                            && marker_field(record, "rows")
                                .and_then(|value| value.parse::<usize>().ok())
                                .is_some_and(|rows| ordinals.end <= rows)
                    });
                    let task_ended = scoped.iter().copied().any(|record| {
                        record.contains(TASK_TERMINAL_RETAINED)
                            && same_task(record)
                            && marker_field(record, "state").is_some_and(ended_normally)
                    });
                    if record_present && task_ended {
                        accepted_values.extend(pool_references.iter().copied().filter(
                            |(expected_pool, ordinal)| {
                                pool == *expected_pool && ordinals.contains(ordinal)
                            },
                        ));
                    }
                }
            }

            for line in &scoped {
                if marker_field(line, "source_stage") != Some(sender_stage)
                    || marker_field(line, "destination_stage") != Some(root_stage)
                    || marker_field(line, "node_id") != Some(destination_node)
                    || marker_field(line, "source") == marker_field(line, "destination")
                {
                    continue;
                }
                let route = [
                    "execution_id",
                    "source",
                    "source_task",
                    "destination",
                    "destination_task",
                    "sender_ordinal",
                ]
                .map(|name| marker_field(line, name).map(str::to_owned));
                if route.iter().any(Option::is_none) {
                    continue;
                }
                if line.contains(EXCHANGE_GRANT_ONLY_PROBE)
                    && marker_field(line, "event") == Some("data_custody_received")
                    && marker_field(line, "source") == Some(binding.worker_process_id.as_str())
                {
                    data_routes.insert(route);
                } else if line.contains(EXCHANGE_SNAPSHOT)
                    && marker_field(line, "event") == Some("receiver_consumed")
                    && marker_field(line, "destination") == Some(binding.worker_process_id.as_str())
                {
                    consumed_routes.insert(route);
                }
            }
            std::fs::write(
                artifact_root.join(format!("be-{index}-execution-observation.log")),
                scoped.join("\n"),
            )?;
        }
        let accepted_route = !data_routes.is_disjoint(&consumed_routes);
        if &accepted_values == pool_references && accepted_route {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "missing deep-type observations: values={accepted_values:?}/{pool_references:?}, exchange={accepted_route}"
        );
        std::thread::sleep(remaining.min(std::time::Duration::from_millis(25)));
    }
}

fn verify_deep_type_refusal(context: &mut ScenarioContext) -> Result<()> {
    let raw = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("depth-limit-http"),
    )?;
    let measure = |context: &mut ScenarioContext| {
        let owner = context.handle();
        (0..owner.be_count())
            .map(|i| owner.worker_task_execution_tasks_created(i))
            .collect::<Result<Vec<_>>>()
    };
    let before = measure(context)?;
    let type_name = format!(
        "{}BIGINT{}",
        "ARRAY(".repeat(TYPE_DEPTH),
        ")".repeat(TYPE_DEPTH)
    );
    let pages = raw.execute(&format!("SELECT CAST(NULL AS {type_name})"))?;
    let terminal = pages.last().context("missing D+1 rejection page")?;
    let verdict = terminal.json()?;
    let message = verdict["error"]["message"].as_str().unwrap_or_default();
    ensure!(
        terminal.next_uri()?.is_none()
            && verdict["error"]["errorName"] == "NOT_SUPPORTED"
            && message.contains(&format!("depth limit of {TYPE_DEPTH}")),
        "unexpected D+1 SQL verdict: {verdict}"
    );
    ensure!(measure(context)? == before, "D+1 SQL created a BE Task");
    Ok(())
}

fn deep_exchange_metrics(
    context: &mut ScenarioContext,
    root: &std::path::Path,
    phase: &str,
) -> Result<Vec<(u64, u64)>> {
    let handle = context.handle();
    (0..handle.be_count())
        .map(|index| {
            let text = handle.backend_prometheus_text(index)?;
            std::fs::write(root.join(format!("be-{index}-{phase}.prom")), &text)?;
            let sample = |prefix: &str| -> Result<u64> {
                let mut values = text.lines().filter_map(|line| line.strip_prefix(prefix));
                let value = values.next().map_or(Ok(0), |value| value.parse())?;
                ensure!(values.next().is_none(), "duplicate metric {prefix}");
                Ok(value)
            };
            Ok((
                sample("novarocks_task_result_terminals_total{terminal=\"finished\"} ")?,
                sample("novarocks_exchange_shuffle_bytes_total ")?,
            ))
        })
        .collect()
}

impl Scenario for SingleStatementEffects {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.protocol",
            secondary: &["sql.session"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }
    fn name(&self) -> &'static str {
        "query-output/single-statement-and-effects"
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("query-output resource baseline missing")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let completion = session.execute("SET SESSION query_max_run_time = '61s'")?;
        ensure!(
            completion.is_completion()
                && completion.columns.is_empty()
                && completion.rows.is_empty()
                && completion.update_count.is_none(),
            "session effect changed its empty command shape: {completion:?}"
        );
        ensure!(
            session
                .session()
                .properties
                .get("query_max_run_time")
                .map(String::as_str)
                == Some("61s"),
            "successful session effect was not applied explicitly"
        );
        let before = session.session().clone();
        let raw = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("batch-http"),
        )?
        .with_session(&[("x-trino-session", "query_max_run_time=61s")]);
        let pages = raw.execute("SET SESSION query_max_run_time = '60s'; SELECT 1")?;
        let first = pages
            .first()
            .context("batch admission omitted its original response")?
            .json()?;
        let id = first["id"]
            .as_str()
            .context("batch admission omitted query id")?;
        for page in &pages {
            let value = page.json()?;
            ensure!(
                page.status == 200 && value["id"] == id,
                "batch admission changed its original query identity/status"
            );
            for field in ["columns", "data", "updateType", "updateCount"] {
                ensure!(
                    value.get(field).is_none(),
                    "rejected batch published a prefix success field {field}"
                );
            }
            ensure!(
                !page.headers.contains_key("x-trino-set-session")
                    && !page.headers.contains_key("x-trino-clear-session"),
                "rejected batch emitted prefix SessionEffects"
            );
        }
        let terminal = pages.last().unwrap();
        let value = terminal.json()?;
        ensure!(
            terminal.next_uri()?.is_none()
                && value["stats"]["state"] == "FAILED"
                && value["error"]["errorCode"] == 1
                && value["error"]["errorName"] == "SYNTAX_ERROR"
                && value["error"]["errorType"] == "USER_ERROR",
            "single POST did not reach its typed multi-statement refusal"
        );
        ensure!(
            session.session().properties == before.properties
                && session.session().catalog == before.catalog
                && session.session().schema == before.schema
                && session.session().time_zone == before.time_zone,
            "rejected batch applied a prefix SessionEffect"
        );
        ensure!(
            sql::single_integer(&session.execute("SELECT 1")?)? == 1,
            "query after rejected batch did not retain ordinary progress"
        );
        ensure!(
            session
                .session()
                .properties
                .get("query_max_run_time")
                .map(String::as_str)
                == Some("61s"),
            "original explicit SessionEffect changed after ordinary follow-up query"
        );
        context.action("verified single-POST batch refusal without prefix effects and successful explicit SessionEffects");
        let deadline = context.deadline();
        context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline)?;
        Ok(())
    }
}

pub(super) fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let actual = context.handle().be_count();
    ensure!(
        actual == REQUIRED_BACKENDS,
        "{} requires 1FE+3BE, got 1FE+{actual}BE",
        context.name()
    );
    Ok(())
}

#[cfg(test)]
mod json_path_tests {
    use super::*;

    #[test]
    fn typed_layout_preflight_leaves_profile_configuration_to_dispatch() {
        let scenario = TypedLayout::default();
        let root = Path::new("profile-only");
        let has_reply_faults = || {
            scenario
                .launch_config(root)
                .unwrap()
                .rpc_root_reply_fault
                .is_some()
        };

        scenario
            .validate_runner_inputs(LaunchProfile::FaultScenario)
            .unwrap();
        scenario
            .declaration()
            .check_fixed_inputs(REQUIRED_BACKENDS)
            .unwrap();
        assert!(!has_reply_faults());

        scenario.configure_launch_profile(LaunchProfile::FaultScenario);
        assert!(has_reply_faults());
        scenario
            .validate_runner_inputs(LaunchProfile::Performance)
            .unwrap();
        assert!(has_reply_faults());

        scenario.configure_launch_profile(LaunchProfile::Performance);
        assert!(!has_reply_faults());
    }

    const CONTRACT: &str = "EXPLAIN CONTRACT
PLAN FRAGMENT 4
  VALUE DEFINITIONS
    v7{doc} : LargeBinary/required origin=expr(node=n11, root=r0)
    v8{payload} : List(Field { data_type: LargeBinary, nullable: true })/required origin=expr(node=n12, root=r0)
  EXPRESSION UNIT node=n11
    n11:e1 = builtin.scalar/__json_path_query/v1@selected(n11:e0) : LargeBinary/required
    n11:r0 = n11:e1 demand=Value scope=Node
  EXPRESSION UNIT node=n12
    n12:e0 = v7{doc} : LargeBinary/required
    n12:e1 = builtin.scalar/__array_literal/v1@selected(n12:e0, n12:e0) : List(Field { data_type: LargeBinary, nullable: true })/required
    n12:r0 = n12:e1 demand=Value scope=Node
PLAN FRAGMENT 7
  inbound edge5 kind=stream source=f4 destination=n21 imports=[v2:Int64/required->v10,v8:List(Field { data_type: LargeBinary, nullable: true })/required->v11] source-distribution=unconstrained destination-distribution=hash(keys=[v10])
  EXPRESSION UNIT node=n25
    n25:e0 = v11{payload} : List(Field { data_type: LargeBinary, nullable: true })/required
    n25:e1 = v12{pick} : Int64/required
    n25:e2 = builtin.scalar/__array_subscript/v1@selected(n25:e0, n25:e1) : LargeBinary/nullable
    n25:e3 = builtin.scalar/__json_path_value/v1@selected(n25:e2) : Int64/nullable
    n25:r0 = n25:e3 demand=Value scope=Node";

    #[test]
    fn json_path_cut_connects_actual_producer_and_consumer_values() {
        let edge = explain_json_path_edge(CONTRACT).expect("connected JSON path cut");
        assert_eq!((edge.edge, edge.node), (5, 21));
        assert_eq!((edge.source_stage, edge.destination_stage), (1, 2));
        assert_eq!((edge.source_value, edge.destination_value), (8, 11));
        let unrelated = CONTRACT.replace("n25:e0 = v11", "n25:e0 = v13");
        assert!(explain_json_path_edge(&unrelated).is_err());
        let unrelated = CONTRACT.replace("n12:e0 = v7", "n12:e0 = v6");
        assert!(explain_json_path_edge(&unrelated).is_err());
    }

    #[test]
    fn json_path_cancellation_requires_the_final_user_cancelled_page() {
        let page = |body: Value| RawResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&body).unwrap(),
        };
        let prefix = page(json!({"id":"q", "nextUri":"http://localhost/continuation"}));
        let cancelled =
            page(json!({"id":"q", "error":{"errorCode":3, "errorName":"USER_CANCELED"}}));
        assert!(verify_cancelled_json_path(&[prefix.clone(), cancelled.clone()]).is_ok());
        assert!(verify_cancelled_json_path(&[cancelled, prefix]).is_err());
        let nonterminal = page(json!({"id":"q", "nextUri":"http://localhost/continuation",
            "error":{"errorCode":3, "errorName":"USER_CANCELED"}}));
        assert!(verify_cancelled_json_path(&[nonterminal]).is_err());
    }
}
