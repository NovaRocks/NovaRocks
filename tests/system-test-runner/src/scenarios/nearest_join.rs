// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Observe both broadcast directions and the later exchange by trade identity on the
//! original query. Logical candidate counts never substitute for operator statistics.

use super::{
    connector::{apply_reader_cache, cache_affinity::range_key, with_cleanup},
    declarations::EXPLICIT_DISTRIBUTED,
    exchange_flow::{ExplainedPlan, ExplainedReceiver, explain_with_settings, retain},
    join_observation::{self, Observed, Task, WITNESS_BACKENDS, backend_logs},
    mv_uea7::{ManagedMvRestFixture, require_preconfigured_catalog},
    native_stages::NativeStages,
    observation_records::{num, records},
    query_lifecycle::{await_resource_convergence, resource_snapshot},
    query_output::{
        PathLineage, observe_bound_statement, read_typed_pages, require_three_backends,
    },
    sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
    trino_protocol::{await_settled_detail, require_detail_error, require_session_property},
};
use crate::{
    actors::{
        sql::{self, SqlSession, TrinoValue},
        trino_protocol::{RawResponse, TrinoClient},
    },
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, ScenarioObservation,
    },
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, RoleFile, RoleTarget, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, ObservationAction, TASK_SPLIT_PLACEMENT,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Mutex,
    time::Instant,
};

const CATALOG: &str = "nearest_join";
const SCHEMA: &str = "nearest_join.fixture";
const PAYLOAD: usize = 524_288;
const N: usize = 128;
const CANCEL_N: usize = 8192;

pub(super) struct NearestJoin {
    fixture: Mutex<Option<(ManagedMvRestFixture, tempfile::TempDir)>>,
    intent: SqlIntentOwner,
}

impl Default for NearestJoin {
    fn default() -> Self {
        Self {
            fixture: Mutex::new(None),
            intent: SqlIntentOwner::for_large_reads(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Input {
    Left,
    Repacked,
    Range,
    Inner,
    Amplified,
    Cancel,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    input: Input,
    distribution: &'static str,
    cap: &'static str,
    dop: u8,
}

fn cases() -> impl Iterator<Item = Case> {
    use Input::*;
    [
        ("automatic", Left, "AUTOMATIC", "100MB", 1),
        ("low-cap", Left, "AUTOMATIC", "1B", 1),
        ("broadcast", Left, "BROADCAST", "1B", 1),
        ("partitioned", Left, "PARTITIONED", "100MB", 1),
        ("repacked", Repacked, "BROADCAST", "1B", 4),
        ("range", Range, "AUTOMATIC", "100MB", 4),
        ("inner", Inner, "BROADCAST", "100MB", 4),
        ("amplified", Amplified, "PARTITIONED", "100MB", 4),
        ("cancel", Cancel, "PARTITIONED", "100MB", 4),
    ]
    .into_iter()
    .map(|(name, input, distribution, cap, dop)| Case {
        name,
        input,
        distribution,
        cap,
        dop,
    })
}

impl Case {
    fn sql(self) -> String {
        match self.input {
            Input::Inner => format!(
                "SELECT t.ts,q.qt,q.price FROM (VALUES ('A',1007),('A',1007)) t(symbol,ts) \
                 INNER JOIN NEAREST (FROM {SCHEMA}.inner_quotes q WHERE t.symbol=q.symbol \
                 MATCH q.qt<=t.ts) ON TRUE"
            ),
            Input::Amplified | Input::Cancel => {
                let (suffix, order) = if self.input == Input::Cancel {
                    ("cancel", "")
                } else {
                    ("amplified", " ORDER BY 1")
                };
                format!(
                    "SELECT t.ts,q.qt,q.price FROM {SCHEMA}.trades_{suffix} t \
                         LEFT JOIN NEAREST (FROM {SCHEMA}.quotes_{suffix} q WHERE t.symbol=q.symbol \
                         MATCH q.qt<=t.ts) ON TRUE{order}"
                )
            }
            _ => {
                let suffix = if self.input == Input::Repacked {
                    "_alt"
                } else {
                    ""
                };
                let equality = if self.input == Input::Range {
                    ""
                } else {
                    "t.symbol=q.symbol AND "
                };
                format!(
                    "SELECT t.symbol,t.ts,q.qt,q.price,rpad('',{PAYLOAD},t.symbol) AS payload \
                         FROM {SCHEMA}.trades{suffix} t LEFT JOIN NEAREST (FROM {SCHEMA}.quotes{suffix} q \
                         WHERE {equality}q.price>0 MATCH q.qt<=t.ts) ON TRUE ORDER BY 1"
                )
            }
        }
    }

    // The control session and the measured request start independently. Each set of
    // overrides is scoped to one case and discarded before the next request.
    fn settings(self) -> Vec<(&'static str, String)> {
        vec![
            ("join_distribution_type", self.distribution.into()),
            ("join_max_broadcast_table_size", self.cap.into()),
            ("task_concurrency", self.dop.to_string()),
            ("enable_dynamic_filtering", "false".into()),
        ]
    }
}

impl Scenario for NearestJoin {
    fn name(&self) -> &'static str {
        "join/nearest-distributed"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "join",
            secondary: &["query.cancel"],
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = join_observation::declaration(file!());
        declaration
            .owned_inputs
            .extend(PathLineage::declaration().owned_inputs);
        declaration
            .with_fixture(ScenarioFixture::PrivateStockRest)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "Original split placement, Task creation, exchange receivers, cancellation and retirement",
            ))
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let cache = tempfile::tempdir_in(root)?;
        let (rest, _) = ManagedMvRestFixture::start_stock(root, CATALOG, deadline)?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("NEAREST fixture lock poisoned"))?;
        let (rest, cache) = fixture.insert((rest, cache));
        // Iceberg emits the range digest only for disk-enabled scans. Keep the
        // scheduler independent of randomly generated object names.
        let mut config = rest.launch_catalog(
            &root.join("measured-catalog"),
            &[CATALOG],
            rest.rest_uri(),
            None,
            BTreeMap::from([("fs.cache.enabled".into(), "true".into())]),
        )?;
        apply_reader_cache(cache.path(), &mut config.config_overlay)?;
        config.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "node-scheduler.optimized-local-scheduling",
            "false",
        );
        join_observation::configure_work_logs(&mut config, root)?;
        Ok(config)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == WITNESS_BACKENDS,
            "NEAREST observations require 1FE+3BE"
        );
        let specs = cases()
            .map(|case| StatementSpec {
                sql: case.sql(),
                faults: vec![],
                observations: (0..cluster_size)
                    .flat_map(|i| {
                        [
                            ObservationAction::ExchangeSnapshot,
                            ObservationAction::TaskProtocol,
                        ]
                        .map(|a| (i, a.as_str(), None))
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
        context.retain_artifacts();
        let deadline = context.deadline();
        let baseline = resource_snapshot(context)?;
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        require_preconfigured_catalog(&mut session, CATALOG, deadline)?;
        session.execute(format!("CREATE SCHEMA {SCHEMA}"))?;
        let result = (|| -> Result<()> {
            setup(&mut session)?;
            for (index, case) in cases().enumerate() {
                let files = inventory(&mut session, case.input)?;
                run_case(context, case, self.intent.take(index)?, &files)
                    .with_context(|| format!("NEAREST {}", case.name))?;
                await_resource_convergence(context, &baseline)?;
                context.action(format!(
                    "Verified NEAREST {} and original Task retirement",
                    case.name
                ));
            }
            Ok(())
        })();
        let cleanup = session
            .execute(format!("DROP SCHEMA {SCHEMA} CASCADE"))
            .map(|_| ())
            .context("drop NEAREST schema");
        with_cleanup(
            with_cleanup(result, cleanup),
            await_resource_convergence(context, &baseline),
        )
    }
    fn teardown(&self) -> Result<()> {
        if let Some((mut fixture, cache)) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("NEAREST fixture lock poisoned"))?
            .take()
        {
            with_cleanup(
                fixture.shutdown(),
                cache.close().context("remove isolated reader caches"),
            )?;
        }
        Ok(())
    }
}

fn setup(session: &mut SqlSession) -> Result<()> {
    // HHMM integers are sufficient to check ordering. A separate commit separates
    // the two winning candidates even when the writer uses only a single Task.
    for (name, values) in [
        (
            "trades",
            &["('A',1007)", "('B',1007)", "('A',1007)", "('C',1007)"][..],
        ),
        (
            "quotes",
            &["('A',1000,100)", "('A',1005,105)", "('C',1004,-1)"][..],
        ),
        (
            "trades_alt",
            &["('C',1007),('A',1007)", "('A',1007),('B',1007)"][..],
        ),
        (
            "quotes_alt",
            &["('A',1005,105),('C',1004,-1)", "('A',1000,100)"][..],
        ),
        ("inner_quotes", &["('A',1000,100)", "('A',1005,105)"][..]),
    ] {
        let columns = if name.starts_with("trades") {
            "symbol varchar,ts integer"
        } else {
            "symbol varchar,qt integer,price integer"
        };
        session.execute(format!("CREATE TABLE {SCHEMA}.{name} ({columns})"))?;
        for value in values {
            let inserted =
                session.execute(format!("INSERT INTO {SCHEMA}.{name} VALUES {value}"))?;
            sql::expect_update_count(&inserted, value.matches('(').count() as u64)?;
        }
    }
    for table in ["trades", "quotes", "trades_alt", "quotes_alt"] {
        session.execute(format!("ANALYZE {SCHEMA}.{table}"))?;
    }
    for (suffix, n) in [("amplified", N), ("cancel", CANCEL_N)] {
        let trades = format!("{SCHEMA}.trades_{suffix}");
        let quotes = format!("{SCHEMA}.quotes_{suffix}");
        session.execute(format!("CREATE TABLE {trades} (symbol varchar,ts bigint)"))?;
        session.execute(format!(
            "CREATE TABLE {quotes} (symbol varchar,qt bigint,price bigint)"
        ))?;
        let source = format!("FROM TABLE(sequence(1,{n}))");
        for _ in 0..2 {
            let inserted = session.execute(format!(
                "INSERT INTO {trades} SELECT 'A',sequential_number {source}"
            ))?;
            sql::expect_update_count(&inserted, n as u64)?;
        }
        sql::expect_update_count(
            &session.execute(format!("INSERT INTO {trades} VALUES ('A',0)"))?,
            1,
        )?;
        let inserted = session.execute(format!(
            "INSERT INTO {quotes} SELECT 'A',sequential_number,sequential_number {source}"
        ))?;
        sql::expect_update_count(&inserted, n as u64)?;
    }
    Ok(())
}

// The fixture has exactly one row group per small file. The digest relates the
// physical rows to a scheduled split without putting an OSS URI in the artifact.
#[derive(serde::Serialize)]
struct File {
    table: String,
    rows: Vec<(String, i64, i64)>,
}
type Inventory = BTreeMap<String, File>;

fn inventory(session: &mut SqlSession, input: Input) -> Result<Inventory> {
    use TrinoValue::{Integer, Text};
    let tables: &[&str] = match input {
        Input::Inner => &["inner_quotes"],
        Input::Left | Input::Range => &["trades", "quotes"],
        Input::Repacked => &["trades_alt", "quotes_alt"],
        Input::Amplified | Input::Cancel => &[],
    };
    let mut files = Inventory::new();
    for &table in tables {
        let meta = session.execute(format!(
            "SELECT file_path, coalesce(element_at(split_offsets,1),0),file_size_in_bytes,record_count \
             FROM {SCHEMA}.\"{table}$files\""
        ))?;
        let mut paths = BTreeMap::new();
        for row in &meta.rows {
            let [Text(path), Integer(start), Integer(size), Integer(count)] = row.as_slice() else {
                bail!("incomplete {table} file metadata")
            };
            ensure!(
                *start >= 0 && size > start && *count > 0,
                "invalid {table} file range"
            );
            let key = range_key(path, *start as u64, (size - start) as u64);
            ensure!(
                paths.insert(path, (key, *count as usize)).is_none(),
                "duplicate file"
            );
        }
        ensure!(paths.len() > 1, "{table} needs multiple committed files");
        let trade = table.starts_with("trades");
        let fields = if trade { "ts,0" } else { "qt,price" };
        let data = session.execute(format!(
            "SELECT \"$path\",symbol,{fields} FROM {SCHEMA}.{table}"
        ))?;
        let mut contents = Vec::new();
        for row in &data.rows {
            let [Text(path), Text(symbol), Integer(time), Integer(price)] = row.as_slice() else {
                bail!("unexpected {table} row shape")
            };
            let (key, _) = paths.get(path).context("unlisted data file")?;
            let tuple = (symbol.clone(), *time, *price);
            contents.push(tuple.clone());
            files
                .entry(key.clone())
                .or_insert_with(|| File {
                    table: table.into(),
                    rows: Vec::new(),
                })
                .rows
                .push(tuple);
        }
        contents.sort();
        let mut expected: Vec<(String, i64, i64)> = if trade {
            vec![
                ("A".into(), 1007, 0),
                ("A".into(), 1007, 0),
                ("B".into(), 1007, 0),
                ("C".into(), 1007, 0),
            ]
        } else {
            vec![("A".into(), 1000, 100), ("A".into(), 1005, 105)]
        };
        if !trade && input != Input::Inner {
            expected.push(("C".into(), 1004, -1));
        }
        ensure!(contents == expected, "wrong {table} contents: {contents:?}");
        for (key, count) in paths.values() {
            let file = files.get(key).context("missing committed file")?;
            ensure!(
                file.rows.len() == *count && file.rows.iter().filter(|r| r.0 == "A").count() <= 1,
                "A rows must be in distinct {table} files"
            );
        }
    }
    Ok(files)
}

fn placements(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    observed: &Observed,
) -> Result<Vec<Value>> {
    let mut placements = Vec::new();
    for mut record in records(
        &context.handle().fe_log_contents()?,
        &[TASK_SPLIT_PLACEMENT],
    ) {
        if record["token"] != selected.token || record["execution_id"] != observed.execution_id {
            continue;
        }
        record
            .as_object_mut()
            .context("invalid placement")?
            .remove("token");
        let task = split_task(&record)?;
        ensure!(
            record["catalog"] == CATALOG && observed.tasks.contains(&task),
            "unbound original split: {record}"
        );
        placements.push(record);
    }
    ensure!(!placements.is_empty(), "missing original split assignments");
    Ok(placements)
}

fn split_task(record: &Value) -> Result<Task> {
    Ok(Task {
        backend: record["backend"].as_str().context("missing Worker")?.into(),
        stage: num(record, "stage")?,
        id: num(record, "task")?,
    })
}

fn verify_pages(case: Case, pages: &[RawResponse]) -> Result<Value> {
    let (columns, rows) = read_typed_pages(pages, "NEAREST")?;
    let mut data_pages = 0usize;
    for page in pages {
        if page.json()?["data"]
            .as_array()
            .is_some_and(|r| !r.is_empty())
        {
            data_pages += 1;
        }
    }
    let mut result =
        json!({"columns":columns,"rows":rows.len(),"dataPages":data_pages,"pages":pages.len()});
    match case.input {
        Input::Inner => {
            ensure!(
                rows == vec![json!([1007, 1005, 105]); 2],
                "wrong cross-worker winners: {rows:?}"
            );
        }
        Input::Amplified => {
            let matches = (1..=N).map(|t| 2 * t).sum::<usize>();
            ensure!(
                matches == 16_512 && matches + 1 == 16_513 && rows.len() == 2 * N + 1,
                "incorrect amplified cardinality"
            );
            result["logical"] =
                json!({"N":N,"eligible":matches,"rankingInput":matches+1,"final":2*N+1});
            for (i, row) in rows.iter().enumerate() {
                let k = i.div_ceil(2);
                let expected = if i == 0 {
                    json!([0, null, null])
                } else {
                    json!([k, k, k])
                };
                ensure!(*row == expected, "wrong winner at row {i}: {row}");
            }
        }
        Input::Cancel => bail!("cancelled attempt cannot supply complete row counts"),
        _ => {
            ensure!(
                data_pages > 1 && rows.len() == 4,
                "expected four rows across data pages"
            );
            for (row, symbol) in rows.iter().zip(["A", "A", "B", "C"]) {
                let hit = symbol == "A" || case.input == Input::Range;
                let expected = json!([
                    symbol,
                    1007,
                    hit.then_some(1005),
                    hit.then_some(105),
                    symbol.repeat(PAYLOAD)
                ]);
                ensure!(
                    *row == expected,
                    "wrong NEAREST winner, null extension or payload for {symbol}"
                );
            }
        }
    }
    Ok(result)
}

#[derive(serde::Serialize)]
struct Route {
    edge: ExplainedReceiver,
    distribution: String,
    imports: Vec<(String, String)>,
}

#[derive(serde::Serialize)]
struct Routing {
    uuid_fragment: u32,
    join_fragment: u32,
    routes: Vec<Route>,
    ranking: Option<u32>,
}

impl Routing {
    fn rank(&self) -> Option<&ExplainedReceiver> {
        self.routes
            .iter()
            .find(|r| Some(r.edge.edge) == self.ranking)
            .map(|r| &r.edge)
    }

    fn read(plan: &ExplainedPlan) -> Result<Self> {
        let fragments = plan
            .contract
            .split("\nPLAN FRAGMENT ")
            .skip(1)
            .map(|block| -> Result<_> {
                let (id, body) = block.split_once('\n').context("missing fragment body")?;
                Ok((id.parse::<u32>()?, body))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let find_fragment = |labels: &[&str]| -> Result<u32> {
            let matches = fragments
                .iter()
                .filter(|(_, body)| labels.iter().any(|s| body.contains(*s)))
                .map(|(id, _)| *id)
                .collect::<Vec<_>>();
            ensure!(
                matches.len() == 1,
                "ambiguous original fragments for {labels:?}: {matches:?}"
            );
            Ok(matches[0])
        };
        let uuid_fragment = find_fragment(&["builtin.scalar/uuid/"])?;
        let join_fragment = find_fragment(&["HASH JOIN (", "NEST LOOP JOIN ("])?;
        let mut routes = vec![];
        for (&destination_fragment, body) in &fragments {
            for line in body.lines().map(str::trim_start) {
                let Some((edge, stream)) = line
                    .strip_prefix("inbound edge")
                    .and_then(|s| s.split_once(" kind=stream source=f"))
                else {
                    continue;
                };
                let (source, stream) = stream
                    .split_once(" destination=n")
                    .context("missing original sender")?;
                let (node, stream) = stream
                    .split_once(" imports=[")
                    .context("missing original receiver")?;
                let (values, stream) = stream
                    .split_once("] source-distribution=")
                    .context("missing import distribution")?;
                let (_, stream) = stream
                    .split_once(" destination-distribution=")
                    .context("missing receiver distribution")?;
                let distribution = stream
                    .split(" destination-multiplicity=")
                    .next()
                    .unwrap()
                    .to_owned();
                let imports = values
                    .split(",v")
                    .filter_map(|item| {
                        let (value_type, to) = item.split_once("->")?;
                        let (from, _) = value_type.trim_start_matches('v').split_once(':')?;
                        Some((format!("v{from}"), to.to_owned()))
                    })
                    .collect();
                let edge = ExplainedReceiver {
                    edge: edge.parse()?,
                    source_fragment: source.parse()?,
                    destination_fragment,
                    node: node.parse()?,
                };
                routes.push(Route {
                    edge,
                    distribution,
                    imports,
                });
            }
        }
        // Follow the original UUID through the optional join input cut. A stock
        // symbol hash edge can carry the UUID too, but cannot partition the rank.
        let producer = PathLineage::read(fragments[&uuid_fragment]);
        let join = PathLineage::read(fragments[&join_fragment]);
        let produced =
            |value: &str| producer.value_originates_from_call(value, "builtin.scalar/uuid/");
        let imported = routes
            .iter()
            .filter(|r| {
                r.edge.source_fragment == uuid_fragment
                    && r.edge.destination_fragment == join_fragment
            })
            .flat_map(|r| &r.imports)
            .filter(|(from, _)| produced(from))
            .map(|(_, to)| to.as_str())
            .collect::<BTreeSet<_>>();
        let is_uuid = |value: &str| {
            if uuid_fragment == join_fragment {
                produced(value)
            } else {
                join.reaches(value, |id| imported.contains(id))
            }
        };
        let mut ranking = None;
        for route in routes
            .iter()
            .filter(|r| r.edge.source_fragment == join_fragment)
        {
            let Some(key) = route
                .distribution
                .strip_prefix("hash(keys=[")
                .and_then(|s| s.split_once(']'))
                .map(|(k, _)| k.split('{').next().unwrap())
            else {
                continue;
            };
            if !route
                .imports
                .iter()
                .any(|(from, to)| to == key && is_uuid(from))
            {
                continue;
            }
            let dest = fragments[&route.edge.destination_fragment];
            let receiver = PathLineage::read(dest);
            ensure!(
                dest.lines()
                    .filter_map(|line| line
                        .split_once("partition-by=[")?
                        .1
                        .split_whitespace()
                        .next())
                    .any(|root| receiver.reaches(root, |id| id == key)),
                "UUID hash key does not feed the final partition"
            );
            ensure!(
                ranking.replace(route.edge.edge).is_none(),
                "multiple final UUID exchanges"
            );
        }
        Ok(Self {
            uuid_fragment,
            join_fragment,
            routes,
            ranking,
        })
    }
}

fn verify_distribution(
    case: Case,
    plan: &ExplainedPlan,
    routing: &Routing,
    observed: &Observed,
    stages: &NativeStages,
    files: &Inventory,
    splits: &[Value],
) -> Result<()> {
    let mut trade_workers = BTreeSet::new();
    let mut quote_tasks = BTreeSet::new();
    if !files.is_empty() {
        let mut remaining = files.keys().map(String::as_str).collect::<BTreeSet<_>>();
        for split in splits {
            let key = split["range_key"].as_str().context("missing split range")?;
            ensure!(remaining.remove(key), "unmatched or duplicate split {key}");
            let file = &files[key];
            let task = split_task(split)?;
            if file.table.starts_with("trades") {
                if case.input != Input::Range {
                    ensure!(
                        stages.public(task.stage)? == routing.uuid_fragment,
                        "trade scan was gathered for UUID assignment"
                    );
                }
                trade_workers.insert(task.backend);
            } else if file.table == "inner_quotes" {
                ensure!(
                    stages.public(task.stage)? == routing.join_fragment,
                    "quote probe changed fragments"
                );
                quote_tasks.insert(task);
            }
        }
        ensure!(
            remaining
                .iter()
                .all(|key| files[*key].rows.iter().all(|r| r.2 < 0)),
            "eligible file omitted from the measured execution: {remaining:?}"
        );
    }
    if case.input == Input::Range {
        plan.require_contract_text("NEST LOOP JOIN")?;
        let inputs = routing
            .routes
            .iter()
            .filter(|r| r.edge.destination_fragment == routing.join_fragment)
            .collect::<Vec<_>>();
        ensure!(
            !inputs.is_empty()
                && inputs
                    .iter()
                    .all(|r| observed.edge(&r.edge).next().is_some()),
            "missing actual nested loop input"
        );
        return Ok(());
    }
    let kind = plan.join_distribution()?;
    let partitioned = kind == "PARTITIONED";
    if case.distribution == "AUTOMATIC" {
        ensure!(
            case.cap != "1B" || partitioned,
            "automatic distribution ignored a nonzero build size"
        );
    } else {
        ensure!(
            case.distribution == kind,
            "forced {} produced {kind}",
            case.distribution
        );
    }
    let build = plan.exact_join_receiver(partitioned, true)?;
    let build_tasks = observed
        .edge(&build)
        .map(|h| &h.destination)
        .collect::<BTreeSet<_>>();
    ensure!(!build_tasks.is_empty(), "no actual build receiver");
    let rank = routing
        .rank()
        .context("missing UUID repartition after the distributed join")?;
    let candidate_tasks = observed
        .edge(rank)
        .map(|h| &h.source)
        .collect::<BTreeSet<_>>();
    ensure!(!candidate_tasks.is_empty(), "missing UUID receiver");
    if partitioned {
        let probe = plan.exact_join_receiver(true, false)?;
        ensure!(
            probe.source_fragment == routing.uuid_fragment
                && observed.edge(&probe).next().is_some(),
            "missing keyed trade input to partitioned join"
        );
    } else {
        ensure!(
            build_tasks
                .iter()
                .map(|t| &t.backend)
                .collect::<BTreeSet<_>>()
                .len()
                > 1,
            "broadcast did not reach multiple Workers"
        );
    }
    if case.input == Input::Inner {
        plan.require_probe_scan(&build, "inner_quotes")?;
        ensure!(
            routing.uuid_fragment == build.source_fragment,
            "trade UUID was assigned after replication"
        );
        ensure!(
            quote_tasks
                .iter()
                .map(|t| &t.backend)
                .collect::<BTreeSet<_>>()
                .len()
                == 2
                && quote_tasks
                    .iter()
                    .all(|t| build_tasks.contains(t) && candidate_tasks.contains(t)),
            "coverage gap: both quote probes must receive trades and send candidates from distinct Workers"
        );
        let destinations = |task: &Task| {
            observed
                .edge(rank)
                .filter(|h| h.source == *task)
                .map(|h| &h.destination)
                .collect::<BTreeSet<_>>()
        };
        let mut sources = quote_tasks.iter();
        ensure!(
            destinations(sources.next().unwrap()) == destinations(sources.next().unwrap()),
            "same trades were not routed to common ranking Tasks"
        );
    } else if !files.is_empty() {
        ensure!(
            trade_workers.len() > 1,
            "trade split handling did not span Workers"
        );
        if !partitioned {
            plan.require_probe_scan(&build, "trades")?;
            ensure!(
                routing.uuid_fragment == routing.join_fragment,
                "trade input was gathered before local probing"
            );
        }
    }
    Ok(())
}

// The counters below are observations, not acceptance thresholds. Never sum
// duplicate, partial, or truncated summaries, including for an idle Task.
fn counters(detail: &Value, observed: &Observed, routing: &Routing) -> Option<Value> {
    let [execution] = detail["nova"]["executions"].as_array()?.as_slice() else {
        return None;
    };
    let [attempt] = execution["attempts"].as_array()?.as_slice() else {
        return None;
    };
    let mut parts = observed.execution_id.split(':');
    let query = novarocks_execution_types::QueryId::new(
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    );
    if execution["executionId"] != query.to_string()
        || attempt["attemptId"].as_u64()? != parts.next()?.parse::<u64>().ok()?
    {
        return None;
    }
    let graph = if attempt["stagesRef"] == "/stages" {
        &detail["stages"]
    } else {
        &attempt["stages"]
    };
    let rank = routing.rank()?;
    let first = observed.edge(rank).next()?;
    let from = first.source.stage;
    let to = first.destination.stage;
    let sink = format!("ExchangeSink to {}", rank.node);
    let mut output = Vec::new();
    for stage in graph["stages"].as_array()? {
        let stage_id = stage["nova"]["stageId"].as_u64()?;
        if stage_id != from && stage_id != to {
            continue;
        }
        let mut operators = BTreeMap::<(i64, &str), BTreeMap<Task, &Value>>::new();
        let mut complete = true;
        for task in stage["tasks"].as_array()? {
            let t = &task["nova"];
            let identity = Task {
                stage: stage_id,
                id: t["taskId"].as_u64()?,
                backend: t["workerProcessId"].as_str()?.into(),
            };
            if !observed.tasks.contains(&identity)
                || t["observation"]["state"] != "settled"
                || !t["observation"]["missing"].as_array()?.is_empty()
            {
                complete = false;
                continue;
            }
            for op in t["operatorSummaries"].as_array()? {
                let key = (op["planNodeId"].as_i64()?, op["operatorKind"].as_str()?);
                if operators
                    .entry(key)
                    .or_default()
                    .insert(identity.clone(), op)
                    .is_some()
                {
                    complete = false;
                }
            }
        }
        let distinct_sinks = operators.keys().filter(|(_, op)| *op == sink).count();
        for ((node, kind), tasks) in operators {
            let location = if stage_id == from && kind == sink && distinct_sinks == 1 {
                "uuidSend"
            } else if stage_id == to && node == i64::from(rank.node) && kind == "remoteSource" {
                "uuidReceive"
            } else if stage_id == from && kind.starts_with("COMPILED_JOIN_PROBE") {
                "candidateJoin"
            } else if stage_id == from && kind.contains("FILTER") {
                "candidateFilter"
            } else if stage_id == to
                && (kind.starts_with("COMPILED_SORT") || kind.starts_with("COMPILED_TOP_N"))
            {
                "rankingSort"
            } else if stage_id == to
                && (kind.starts_with("COMPILED_ANALYTIC") || kind == "ROW_NUMBER")
            {
                "rankingWindow"
            } else {
                continue;
            };
            let total = |field: &str| -> Option<u64> {
                if !complete || tasks.len() != observed.actual_count(stage_id) {
                    return None;
                }
                tasks.values().try_fold(0_u64, |sum, op| {
                    sum.checked_add(op.pointer(field)?.as_u64()?)
                })
            };
            output.push(json!({"stage":stage_id,"planNodeId":node,"operatorKind":kind,"location":location,
                "inputPositions":total("/inputPositions"),"outputPositions":total("/outputPositions"),
                "receivedRows":total("/metrics/receivedRows")}));
        }
    }
    Some(
        json!({"executionId":execution["executionId"],"attempt":attempt["attemptId"],
        "uuidEdge":rank,"nullOrAbsent":"not evaluated","operators":output}),
    )
}

fn run_case(
    context: &mut ScenarioContext,
    case: Case,
    selected: SelectedStatement,
    files: &Inventory,
) -> Result<()> {
    let deadline = context.deadline();
    let settings = case.settings();
    let commands = settings
        .iter()
        .map(|(key, value)| match *key {
            "task_concurrency" | "enable_dynamic_filtering" => {
                format!("SET SESSION {key} = {value}")
            }
            _ => format!("SET SESSION {key} = '{value}'"),
        })
        .collect::<Vec<_>>();
    let header = settings
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(",");
    let deployment = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        deadline,
        &context.scenario_root().join(case.name),
    )?;
    let client = deployment.with_session(&[("x-trino-session", &header)]);
    require_session_property(
        &client,
        "join_distribution_type",
        case.distribution,
        "AUTOMATIC",
    )?;
    require_session_property(&client, "join_max_broadcast_table_size", case.cap, "100MB")?;
    let plan = explain_with_settings(context, &selected.sql, &commands)?;
    retain(
        context,
        &format!("{}-input.json", case.name),
        &json!({"sql":selected.sql,"settings":settings,
        "files":files,"contract":plan.contract}),
    )?;
    let routing = Routing::read(&plan)?;
    let result = if case.input == Input::Cancel {
        cancel(
            context,
            &client,
            &selected,
            routing.rank().context("missing active rank edge")?,
        )
    } else {
        complete(context, case, &client, &selected, files, &plan, &routing)
    };
    with_cleanup(
        result,
        (|| {
            require_session_property(
                &deployment,
                "join_distribution_type",
                "AUTOMATIC",
                "AUTOMATIC",
            )?;
            require_session_property(
                &deployment,
                "join_max_broadcast_table_size",
                "100MB",
                "100MB",
            )
        })(),
    )
}

fn complete(
    context: &mut ScenarioContext,
    case: Case,
    client: &TrinoClient,
    selected: &SelectedStatement,
    files: &Inventory,
    plan: &ExplainedPlan,
    routing: &Routing,
) -> Result<()> {
    let deadline = context.deadline();
    let (pages, observation) = observe_bound_statement(context, client, selected, &selected.sql)?;
    let result = (|| -> Result<()> {
        let output = verify_pages(case, &pages)?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            terminal.worker_node_executions_converged && terminal.failure_fact.is_none(),
            "unsettled or failed original NEAREST attempt: {terminal:?}"
        );
        let observed = Observed::from_logs(&backend_logs(context)?, &terminal)?;
        let splits = placements(context, selected, &observed)?;
        let query = client.bind_query_details(&pages[0])?;
        let stages = NativeStages::read(context, &query)?;
        let detail = await_settled_detail(context, &query)?;
        let measurements = counters(&detail, &observed, routing);
        retain(
            context,
            &format!("{}-execution.json", case.name),
            &json!({
            "output":output,"splits":splits,"routing":routing,"observed":observed,
            "measurements":measurements,"detail":detail}),
        )?;
        verify_distribution(case, plan, routing, &observed, &stages, files, &splits)
    })();
    with_cleanup(
        result,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

fn rank_activity(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    rank: &ExplainedReceiver,
) -> Result<Option<Value>> {
    let cluster = context.handle();
    for i in 0..cluster.be_count() {
        let Some(binding) = cluster.selected_execution_observation_binding(
            i,
            ObservationAction::ExchangeSnapshot.as_str(),
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let id = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        for record in records(&cluster.be_current_log_contents(i)?, &[EXCHANGE_SNAPSHOT]) {
            if record["event"] == EXCHANGE_SOURCE_HANDOFF
                && record["execution_id"] == id
                && record["destination"] == binding.worker_process_id
                && num(&record, "edge")? == u64::from(rank.edge)
                && num(&record, "node_id")? == u64::try_from(rank.node)?
                && num(&record, "rows")? > 0
            {
                return Ok(Some(record));
            }
        }
    }
    Ok(None)
}

fn cancel(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    selected: &SelectedStatement,
    rank: &ExplainedReceiver,
) -> Result<()> {
    let deadline = context.deadline();
    let initial = client.submit(&selected.sql)?;
    let mut next = initial
        .next_uri()?
        .context("missing cancellation continuation")?;
    let mut binding = None;
    let mut deleted = false;
    let result = (|| -> Result<()> {
        let first = initial.json()?;
        let id = first["id"]
            .as_str()
            .context("missing cancellation statement")?;
        let observation = binding.insert(selected.arm_client_query(context, id, &selected.sql)?);
        let details = client.bind_query_details(&initial)?;
        let mut activity = None;
        loop {
            let response = client.get(&next)?;
            let page = response.json()?;
            ensure!(page["id"] == id, "NEAREST continuation changed statement");
            let Some(uri) = response.next_uri()? else {
                ensure!(
                    deleted
                        && page["error"]["errorName"] == "USER_CANCELED"
                        && page["error"]["errorType"] == "USER_ERROR"
                        && page["error"]["errorCode"] == 3,
                    "expected cancellation of an active query, terminal error: {:?}",
                    page["error"]
                );
                require_detail_error(&details, &page)?;
                break;
            };
            next = uri;
            if !deleted && let Some(event) = rank_activity(context, selected, rank)? {
                let running = details.read(Some(false))?.assert_success()?;
                ensure!(
                    running["state"] == "RUNNING",
                    "query already finished before cancellation"
                );
                ensure!(
                    client.delete(&next)?.status == 204,
                    "DELETE failed on original NEAREST continuation"
                );
                deleted = true;
                activity = Some(event);
            }
        }
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(observation, false, deadline)?;
        ensure!(
            terminal.worker_node_executions_converged,
            "cancelled NEAREST retained worker Tasks"
        );
        let observed = Observed::from_logs(&backend_logs(context)?, &terminal)?;
        ensure!(
            observed.edge(rank).next().is_some(),
            "cancelled attempt missing candidate handoff"
        );
        retain(
            context,
            "cancel-execution.json",
            &json!({"N":CANCEL_N,"activity":activity,"observed":observed,
            "statement":id,"cause":"USER_CANCELED","workerNodeExecutionsConverged":true}),
        )
    })();
    let result = if result.is_err() && !deleted {
        with_cleanup(result, client.delete(&next).map(|_| ()))
    } else {
        result
    };
    if let Some(observation) = binding {
        with_cleanup(
            result,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, deadline),
        )
    } else {
        result
    }
}
