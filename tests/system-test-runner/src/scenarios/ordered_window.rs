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

//! Compare original Parquet values, ranks and actual receiving Tasks.
use super::connector::{create_catalog, create_warehouse, with_cleanup};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::distributed_writer::{local_file_path, writer_file_row_counts};
use super::query_output::{
    observe_statement, read_typed_pages, require_three_backends, verify_ordered_input_routes,
};
use super::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession, TrinoValue};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, Float32Array, Float64Array, LargeStringArray, StringArray, StringViewArray,
};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::ObservationAction;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::Path,
    time::Instant,
};

const SAMPLES: &str = "ordered_window.fixture.samples";
const LEDGER: &str = "ordered_window.fixture.ledger";
const REPEATS: i64 = 4;
const TENANTS: i64 = 64;
const CHAR_INPUT: &str = r#"(
    SELECT tag, CAST(substr(tag,1,1) AS CHAR(3)) AS k FROM ordered_window.fixture.samples WHERE tag='a'
    UNION ALL
    SELECT tag, JSON_VALUE(concat('"',substr(tag,1,1),'  "'),'lax $' RETURNING CHAR(3)) AS k
    FROM ordered_window.fixture.samples WHERE tag='a'
) s"#;

#[derive(Default)]
pub(super) struct OrderedWindow {
    intent: SqlIntentOwner,
}

impl Scenario for OrderedWindow {
    fn name(&self) -> &'static str {
        "window/ordered-inputs"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("window")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "actual senders and receivers of the selected window exchanges",
            ))
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let specs = queries()
            .into_iter()
            .map(|case| StatementSpec {
                sql: case.sql,
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|be| (be, ObservationAction::ExchangeSnapshot.as_str(), None))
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
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("missing resource baseline")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "ordered-window")?;
        let result = (|| -> Result<()> {
            create_catalog(&mut session, "ordered_window", &warehouse)?;
            session.execute("CREATE SCHEMA ordered_window.fixture")?;
            samples(&mut session, warehouse.warehouse_path())?;
            verify_ranks(&mut session)?;
            ledger(&mut session)?;
            for (i, case) in queries().into_iter().enumerate() {
                self.observe(context, &mut session, i, case)?;
            }
            Ok(())
        })();
        let cleanup = session
            .execute("DROP CATALOG IF EXISTS ordered_window")
            .map(|_| ())
            .context("drop ordered window catalog");
        let deadline = context.deadline();
        with_cleanup(
            with_cleanup(result, cleanup),
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )
    }
}

// Hex literals are independent of the engine's SQL serialization of NaN.
const INPUT: [(&str, u32, u64); 8] = [
    ("mz", 0x80000000, 0x8000000000000000),
    ("pz", 0, 0),
    ("a", 0x7fc00001, 0x7ff8000000000001),
    ("b", 0xffc00042, 0xfff8000000000042),
    ("p", 0x3f800000, 0x3ff0000000000000),
    ("m", 0xbf800000, 0xbff0000000000000),
    ("pi", 0x7f800000, 0x7ff0000000000000),
    ("mi", 0xff800000, 0xfff0000000000000),
];

fn samples(session: &mut SqlSession, warehouse: &Path) -> Result<()> {
    session.execute(format!(
        "CREATE TABLE {SAMPLES} (rep INTEGER, tag VARCHAR, r REAL, d DOUBLE)"
    ))?;
    for rep in 0..REPEATS {
        for parity in 0..2 {
            let mut rows = Vec::new();
            for (i, (tag, r, d)) in INPUT.iter().enumerate() {
                if (i < 4 && i % 2 == parity) || (i >= 4 && rep == 0 && parity == 0) {
                    rows.push(format!(
                        "({rep},'{tag}',from_ieee754_32(X'{r:08x}'),from_ieee754_64(X'{d:016x}'))"
                    ));
                }
            }
            if rep == 0 && parity == 0 {
                rows.push("(0,'n',NULL,NULL)".into());
            }
            sql::expect_update_count(
                &session.execute(format!("INSERT INTO {SAMPLES} VALUES {}", rows.join(",")))?,
                rows.len() as u64,
            )?;
        }
    }
    let files = writer_file_row_counts(&session.execute(
        "SELECT file_path, record_count FROM ordered_window.fixture.\"samples$files\"",
    )?)?;
    let mut counts = BTreeMap::<String, i64>::new();
    let root = warehouse.canonicalize()?;
    for (location, records) in files {
        let path = local_file_path(&location)?.canonicalize()?;
        ensure!(path.starts_with(&root), "unexpected file {path:?}");
        let mut seen = BTreeSet::new();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
        let mut rows = 0;
        for batch in reader {
            let batch = batch?;
            let tag = batch.column(1);
            let r = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float32Array>()
                .context("expected REAL")?;
            let d = batch
                .column(3)
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("expected DOUBLE")?;
            for row in 0..batch.num_rows() {
                let name = if let Some(a) = tag.as_any().downcast_ref::<StringArray>() {
                    a.value(row)
                } else if let Some(a) = tag.as_any().downcast_ref::<LargeStringArray>() {
                    a.value(row)
                } else if let Some(a) = tag.as_any().downcast_ref::<StringViewArray>() {
                    a.value(row)
                } else {
                    bail!("unexpected tag type: {:?}", tag.data_type())
                };
                rows += 1;
                *counts.entry(name.to_owned()).or_default() += 1;
                seen.insert(name.to_owned());
                if name == "n" {
                    ensure!(r.is_null(row) && d.is_null(row));
                    continue;
                }
                let (_, rb, db) = INPUT
                    .iter()
                    .find(|(t, _, _)| *t == name)
                    .context("unexpected sample tag")?;
                ensure!(
                    r.is_valid(row)
                        && d.is_valid(row)
                        && r.value(row).to_bits() == *rb
                        && d.value(row).to_bits() == *db,
                    "Parquet changed the original bits for {name}"
                );
            }
        }
        ensure!(rows == records);
        ensure!(
            !(seen.contains("a") && seen.contains("b")
                || seen.contains("mz") && seen.contains("pz")),
            "expected separate files"
        );
    }
    ensure!(counts.get("n") == Some(&1));
    for (i, (tag, _, _)) in INPUT.iter().enumerate() {
        ensure!(
            counts.get(*tag).copied() == Some(if i < 4 { REPEATS } else { 1 }),
            "incorrect file count for {tag}"
        );
    }
    Ok(())
}

fn verify_ranks(session: &mut SqlSession) -> Result<()> {
    for key in ["r", "d"] {
        for (order, groups) in [
            ("ASC NULLS FIRST", "n a,b mi m mz,pz p pi"),
            ("ASC NULLS LAST", "mi m mz,pz p pi a,b n"),
            ("DESC NULLS FIRST", "n pi p mz,pz m mi a,b"),
            ("DESC NULLS LAST", "a,b pi p mz,pz m mi n"),
        ] {
            let mut expected = Vec::new();
            for (i, group) in groups.split_whitespace().enumerate() {
                for tag in group.split(',') {
                    expected.push((tag, i as i64 + 1, group.split(',').count() as i64));
                }
            }
            expected.sort();
            let actual = session.execute(format!(
                "SELECT tag, dense_rank() OVER (ORDER BY {key} {order}),
                        count(*) OVER (PARTITION BY {key})
                 FROM {SAMPLES} WHERE rep=0 ORDER BY tag"
            ))?;
            ensure!(actual.rows.len() == expected.len());
            for (row, (tag, rank, count)) in actual.rows.iter().zip(expected) {
                ensure!(
                    *row == [
                        TrinoValue::Text(tag.into()),
                        TrinoValue::Integer(rank),
                        TrinoValue::Integer(count)
                    ],
                    "{key} {order} {tag}: {row:?}"
                );
            }
        }
        let suffix = session.execute(format!(
            "SELECT count(*) OVER (ORDER BY {key} ASC NULLS LAST
                    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
             FROM {SAMPLES} WHERE rep=0 AND tag IN ('p','a','n') ORDER BY {key}"
        ))?;
        ensure!(sql::integer_column(&suffix)? == [3, 2, 1]);
        let tail = session.execute(format!(
            "SELECT is_nan(last_value({key}) OVER (ORDER BY {key}
                    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING))
             FROM {SAMPLES} WHERE rep=0 AND tag IN ('p','a')"
        ))?;
        ensure!(
            tail.rows
                == [
                    vec![TrinoValue::Boolean(true)],
                    vec![TrinoValue::Boolean(true)]
                ]
        );
    }
    let winner = session.execute(format!(
        "SELECT tag, to_hex(to_ieee754_32(r)), to_hex(to_ieee754_64(d)) FROM {SAMPLES}
        WHERE rep=0 AND tag IN ('mz','pz') ORDER BY d, tag LIMIT 1"
    ))?;
    ensure!(
        winner.rows
            == [vec![
                TrinoValue::Text("mz".into()),
                TrinoValue::Text("80000000".into()),
                TrinoValue::Text("8000000000000000".into())
            ]]
    );
    let grouped = session.execute(format!("SELECT count(*) FROM {CHAR_INPUT} GROUP BY k"))?;
    ensure!(sql::integer_column(&grouped)? == [2 * REPEATS]);
    let joined = session.execute(format!(
        "WITH c AS (SELECT k FROM {CHAR_INPUT}) SELECT count(*) FROM c x JOIN c y ON x.k=y.k"
    ))?;
    ensure!(sql::integer_column(&joined)? == [(2 * REPEATS).pow(2)]);
    Ok(())
}

fn ledger(session: &mut SqlSession) -> Result<()> {
    session.execute(format!(
        "CREATE TABLE {LEDGER} (id BIGINT, tenant BIGINT, account_id BIGINT,
         merchant_id BIGINT, v BIGINT)"
    ))?;
    // Each position in the 2x2 input comes from a distinct insert.
    for (i, v) in [1, 2, 4, 8].into_iter().enumerate() {
        let insert = format!(
            "INSERT INTO {LEDGER} SELECT t*4+{i}, t, t*2+{}, t*2+{}, {v}
            FROM TABLE(sequence(0, {})) tenants(t)",
            i / 2,
            i % 2,
            TENANTS - 1
        );
        sql::expect_update_count(&session.execute(insert)?, TENANTS as u64)?;
    }
    let counts = sql::integer_column(
        &session.execute("SELECT record_count FROM ordered_window.fixture.\"ledger$files\"")?,
    )?;
    ensure!(counts.len() >= 4 && counts.iter().sum::<i64>() == 4 * TENANTS);
    Ok(())
}

struct Case {
    sql: String,
    expected: Vec<Value>,
    exchanges: usize,
    distribution: Distribution,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Distribution {
    Hash,
    DistributedHash,
    Singleton,
}

fn queries() -> Vec<Case> {
    let mut cases = Vec::new();
    for key in ["r", "d"] {
        for (left, right) in [("mz", "pz"), ("a", "b")] {
            let mut tags = [left, right];
            tags.sort();
            cases.push(Case {
                sql: format!(
                    "SELECT tag, count(*) OVER w, rank() OVER w FROM {SAMPLES}
                     WHERE tag IN ('{left}','{right}') WINDOW w AS (PARTITION BY {key})
                     ORDER BY tag"
                ),
                expected: tags
                    .into_iter()
                    .flat_map(|tag| vec![json!([tag, 2 * REPEATS, 1]); REPEATS as usize])
                    .collect(),
                exchanges: 1,
                distribution: Distribution::Hash,
            });
        }
    }
    cases.push(Case {
        sql: format!(
            "SELECT tag, count(*) OVER w, rank() OVER w FROM {CHAR_INPUT}
             WINDOW w AS (PARTITION BY k) ORDER BY tag"
        ),
        expected: vec![json!(["a", 2 * REPEATS, 1]); (2 * REPEATS) as usize],
        exchanges: 1,
        distribution: Distribution::Hash,
    });
    for (third, compatible) in [(false, false), (true, false), (false, true)] {
        let prefix = if compatible { "tenant, " } else { "" };
        let from = if compatible {
            format!("(SELECT *, count(*) OVER (PARTITION BY tenant) AS n FROM {LEDGER}) s")
        } else {
            LEDGER.into()
        };
        let other = if third {
            ", sum(v) OVER (PARTITION BY account_id ORDER BY v)"
        } else if compatible {
            ", n"
        } else {
            ""
        };
        let sql = format!(
            "SELECT id, sum(v) OVER (PARTITION BY {prefix}account_id),
            sum(v) OVER (PARTITION BY {prefix}merchant_id){other} FROM {from} ORDER BY id"
        );
        let expected = (0..4 * TENANTS)
            .map(|i| {
                let j = (i % 4) as usize;
                let mut row = vec![i, [3, 3, 12, 12][j], [5, 10, 5, 10][j]];
                if third {
                    row.push([1, 3, 4, 12][j]);
                }
                if compatible {
                    row.push(4);
                }
                json!(row)
            })
            .collect();
        cases.push(Case {
            sql,
            expected,
            exchanges: if compatible { 1 } else { 2 },
            distribution: Distribution::DistributedHash,
        });
    }
    // Within each tenant the four files supply A, A, B, NULL. The two A
    // events are independent inputs. Only the second event is a payment.
    for grouped in [true, false] {
        let partition = if grouped { "PARTITION BY tenant " } else { "" };
        let sql = format!(
            "SELECT id,
                count(DISTINCT visitor) OVER ({partition}ORDER BY id ROWS UNBOUNDED PRECEDING),
                count(DISTINCT visitor) OVER w, count_if(DISTINCT paid) OVER w
             FROM (SELECT id, tenant, IF(v = 8, NULL, account_id % 2) visitor, v = 2 paid FROM {LEDGER}) s
             WINDOW w AS ({partition}ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
             ORDER BY id"
        );
        let expected = (0..4 * TENANTS)
            .map(|id| {
                let pos = if grouped { id % 4 } else { id };
                let cumulative = if pos < 2 { 1 } else { 2 };
                let rolling = if pos == 0 || pos % 4 == 1 { 1 } else { 2 };
                json!([id, cumulative, rolling, i64::from(pos % 4 != 0)])
            })
            .collect();
        cases.push(Case {
            sql,
            expected,
            exchanges: 1,
            distribution: if grouped {
                Distribution::DistributedHash
            } else {
                Distribution::Singleton
            },
        });
    }
    cases
}

struct Route {
    source: String,
    destination: String,
    node: String,
}

fn window_routes(plan: &str, distribution: Distribution) -> Result<Vec<Route>> {
    let expected = match distribution {
        Distribution::Singleton => "destination-distribution=singleton",
        Distribution::Hash | Distribution::DistributedHash => "destination-distribution=hash",
    };
    let mut fragments = BTreeMap::new();
    let mut edges = Vec::new();
    let mut id = 0_u32;
    for line in plan.lines() {
        if let Some(header) = line.strip_prefix("PLAN FRAGMENT ") {
            id = header.parse()?;
            fragments.insert(id, Vec::new());
        }
        if let Some(lines) = fragments.get_mut(&id) {
            lines.push(line);
        }
        if line.trim_start().starts_with("inbound edge") && line.contains(expected) {
            let field = |name: &str| {
                line.split_whitespace()
                    .find_map(|entry| entry.strip_prefix(name))
            };
            let source = field("source=f")
                .context("missing source fragment")?
                .parse::<u32>()?;
            let node = field("destination=n")
                .context("missing receiver")?
                .to_owned();
            edges.push((source, id, node));
        }
    }
    let stage = |f| (fragments.range(..f).count() + 1).to_string();
    edges
        .into_iter()
        .map(|(source, destination, node)| {
            let lines = &fragments[&destination];
            let window = lines
                .iter()
                .position(|line| line.trim_start().starts_with("WINDOW [fragment="))
                .context("expected a window after exchange")?;
            ensure!(
                lines[window + 1..]
                    .iter()
                    .any(|line| line.trim_start().starts_with("SORT [fragment=")),
                "missing sort above window exchange"
            );
            ensure!(fragments.contains_key(&source));
            Ok(Route {
                source: stage(source),
                destination: stage(destination),
                node,
            })
        })
        .collect()
}

impl OrderedWindow {
    fn observe(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
        index: usize,
        case: Case,
    ) -> Result<()> {
        let root = context
            .scenario_root()
            .join(format!("ordered-window-{index}"));
        fs::create_dir_all(&root)?;
        let explain = session.execute(format!(
            "EXPLAIN WITH SESSION novarocks_explain_detail='CONTRACT' {}",
            case.sql
        ))?;
        let mut plan = String::new();
        for row in explain.rows {
            let [TrinoValue::Text(line)] = row.as_slice() else {
                bail!("unexpected EXPLAIN row: {row:?}")
            };
            plan.push_str(line);
            plan.push('\n');
        }
        fs::write(root.join("plan.txt"), &plan)?;
        let routes = window_routes(&plan, case.distribution)?;
        ensure!(
            routes.len() == case.exchanges,
            "wrong number of window exchanges: {plan}"
        );
        let client = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &root,
        )?;
        let selected = self.intent.take(index)?;
        let pages = observe_statement(context, &client, &selected, &case.sql)?;
        let (_, rows) = read_typed_pages(&pages, "ordered window")?;
        ensure!(
            rows == case.expected,
            "window {index} changed its output: {rows:?}"
        );
        let detail = client.bind_query_details(&pages[0])?;
        let mut receivers = BTreeSet::new();
        for route in routes {
            let edge = root.join(format!(
                "{}-{}-{}",
                route.source, route.destination, route.node
            ));
            fs::create_dir_all(&edge)?;
            let tasks = verify_ordered_input_routes(
                context,
                &selected,
                (&route.source, &route.destination, &route.node),
                &edge,
                case.distribution == Distribution::DistributedHash,
            )?;
            for (process, task) in tasks {
                receivers.insert((
                    route.destination.parse::<u64>()?,
                    process,
                    task.parse::<u64>()?,
                ));
            }
        }
        // The detail belongs to this exact POST. Sum only the original
        // receiving Tasks on the edges that feed window evaluation.
        loop {
            let response = detail.read(Some(false))?;
            ensure!(
                response.status == 200,
                "missing statement detail for {}",
                detail.id()
            );
            let snapshot = response.json()?;
            let mut pending = receivers.clone();
            let mut bytes = 0u64;
            let [execution] = snapshot["nova"]["executions"]
                .as_array()
                .context("missing execution")?
                .as_slice()
            else {
                bail!("expected one execution")
            };
            let [attempt] = execution["attempts"]
                .as_array()
                .context("missing attempt")?
                .as_slice()
            else {
                bail!("expected one attempt")
            };
            let graph = if attempt["stagesRef"] == "/stages" {
                &snapshot["stages"]
            } else {
                &attempt["stages"]
            };
            for stage in graph["stages"].as_array().context("missing stage graph")? {
                let id = stage["nova"]["stageId"]
                    .as_u64()
                    .context("missing stage identity")?;
                for task in stage["tasks"].as_array().into_iter().flatten() {
                    let t = &task["nova"];
                    let Some(size) = t["exitCounters"]["internalNetworkInputDataSize"].as_str()
                    else {
                        continue;
                    };
                    if pending.remove(&(
                        id,
                        t["workerProcessId"]
                            .as_str()
                            .context("missing process")?
                            .to_owned(),
                        t["taskId"].as_u64().context("missing Task ID")?,
                    )) {
                        bytes += size
                            .strip_suffix('B')
                            .context("expected byte count")?
                            .parse::<u64>()?;
                    }
                }
            }
            if pending.is_empty() {
                ensure!(bytes > 0, "no exchange data recorded");
                fs::write(root.join("execution.json"), serde_json::to_vec(&snapshot)?)?;
                context.action(format!(
                    "Window {index} returned {} rows after {} exchanges. {} receivers read {bytes} bytes",
                    rows.len(), case.exchanges, receivers.len()
                ));
                return Ok(());
            }
            let remaining = context.deadline().saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "missing final counters for {pending:?}"
            );
            std::thread::sleep(remaining.min(std::time::Duration::from_millis(25)));
        }
    }
}
