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

//! A frozen plan identifies an edge. Only a nonempty handoff by its actual
//! receiver, with both original Task identities, supplies distribution evidence.

use super::{
    CATALOG, DATABASE, Scenario, ScenarioContext, SqlIntentOwner, SqlSession, StatementResult,
    StatementSpec, TrinoValue, require_result_types,
};
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use crate::scenarios::join_observation::{
    Observed, WITNESS_BACKENDS, backend_logs, observe_root_delivery_backing, observed_query,
};
use crate::scenarios::{
    connector::{create_catalog, create_warehouse},
    exchange_flow::{self, explain_with_settings, file_geometry, retain},
    query_lifecycle::{await_resource_convergence, resource_snapshot},
    sql_execution_controls::SelectedStatement,
    writer_statement_actor::combine,
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{QueryExecutionResourceSnapshot, TestClusterOwner};
use novarocks_functions::{
    KernelFailure,
    json_value::{JsonWork, parse},
};
use novarocks_observation_markers::ObservationAction;
use serde_json::json;
use std::{collections::BTreeSet, path::Path, time::Instant};

const MATCH_PROBES: i64 = 48;
const MATCH_BUILDS: i64 = 12;
const GROUP_ROWS_PER_FILE: i64 = 4096;
const HASH_V1: &str = "algorithm=novarocks.exchange.v1";

#[derive(Default)]
pub(super) struct JsonRelationalKeys {
    intent: SqlIntentOwner,
}

#[derive(Clone, Copy)]
enum Phase {
    PartitionedJoin,
    BroadcastJoin,
    Group,
    Mark,
}

impl Phase {
    const ALL: [Self; 4] = [
        Self::PartitionedJoin,
        Self::BroadcastJoin,
        Self::Group,
        Self::Mark,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::PartitionedJoin => "partitioned-join",
            Self::BroadcastJoin => "broadcast-join",
            Self::Group => "group",
            Self::Mark => "complete-broadcast-mark",
        }
    }

    fn sql(self) -> String {
        match self {
            Self::PartitionedJoin | Self::BroadcastJoin => format!(
                "SELECT p.id, b.id, json_format(p.j), json_format(b.j) \
                 FROM (SELECT id, json_parse(txt) j FROM {CATALOG}.{DATABASE}.probe{}) p \
                 LEFT JOIN (SELECT id, json_parse(txt) j FROM {CATALOG}.{DATABASE}.build) b \
                 ON p.j = b.j{}",
                if matches!(self, Self::PartitionedJoin) {
                    " WHERE id > 0"
                } else {
                    ""
                },
                if matches!(self, Self::BroadcastJoin) {
                    " ORDER BY p.id, b.id"
                } else {
                    ""
                }
            ),
            Self::Group => format!(
                "SELECT json_format(j), count(*) \
                 FROM (SELECT json_parse(txt) j FROM {CATALOG}.{DATABASE}.group_rows) g GROUP BY j"
            ),
            Self::Mark => format!(
                "SELECT p.id, json_parse(p.txt) IN \
                 (SELECT json_parse(txt) FROM {CATALOG}.{DATABASE}.mark_build) \
                 FROM {CATALOG}.{DATABASE}.probe p ORDER BY p.id"
            ),
        }
    }

    fn settings(self) -> Vec<String> {
        let mut settings = exchange_flow::settings(matches!(self, Self::PartitionedJoin), 120);
        settings.push("SET SESSION task_concurrency = 4".to_owned());
        settings
    }
}

impl Scenario for JsonRelationalKeys {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("json")
    }

    fn name(&self) -> &'static str {
        "json/relational-keys"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenarios::join_observation::declaration(file!()).with_observation(
            ScenarioObservation::Prelaunch(
                "selected JSON relational SQL and exact distributed join observations",
            ),
        )
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<crate::scenario::ScenarioLaunchConfig> {
        crate::scenarios::join_observation::launch_config(scenario_root)
    }

    fn test_session_plan(
        &self,
        _: &crate::scenario::ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == WITNESS_BACKENDS,
            "JSON relation witnesses require 1FE+3BE"
        );
        let specs = Phase::ALL.into_iter().map(|phase| StatementSpec {
            sql: phase.sql(),
            faults: vec![],
            observations: (0..cluster_size)
                .flat_map(|index| {
                    [
                        ObservationAction::TaskProtocol,
                        ObservationAction::ExchangeSnapshot,
                    ]
                    .map(|action| (index, action.as_str(), None))
                })
                .collect(),
        });
        Ok(Some(self.intent.freeze(
            specs.collect(),
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let backend_count = context.handle().be_count();
        ensure!(
            backend_count == WITNESS_BACKENDS,
            "JSON relation witnesses require 1FE+3BE"
        );
        context.recheck_live_process_launch_identities()?;
        let pair = RawPair::choose(backend_count)?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "json-relational-keys")?;
        create_catalog(&mut control, CATALOG, &warehouse)?;
        context.retain_artifacts();

        let primary = (|| -> Result<()> {
            seed(context, &mut control, &pair)?;
            let baseline = resource_snapshot(context)?;
            for (index, phase) in Phase::ALL.into_iter().enumerate() {
                let selected = self.intent.take(index)?;
                run_phase(context, selected, phase, &pair, &baseline)?;
            }
            Ok(())
        })();
        let mut cleanup = Ok(());
        for table in ["probe", "build", "group_rows", "mark_build"] {
            cleanup = combine(
                cleanup,
                control
                    .execute(format!("DROP TABLE IF EXISTS {CATALOG}.{DATABASE}.{table}"))
                    .map(|_| ())
                    .map_err(Into::into),
            );
        }
        cleanup = combine(
            cleanup,
            control
                .execute(format!("DROP SCHEMA IF EXISTS {CATALOG}.{DATABASE}"))
                .map(|_| ())
                .map_err(Into::into),
        );
        cleanup = combine(
            cleanup,
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .map_err(Into::into),
        );
        combine(primary, cleanup)
    }
}

fn seed(context: &ScenarioContext, control: &mut SqlSession, pair: &RawPair) -> Result<()> {
    control.execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))?;
    for table in ["probe", "build", "group_rows", "mark_build"] {
        control.execute(format!(
            "CREATE TABLE {CATALOG}.{DATABASE}.{table} (id BIGINT, txt VARCHAR)"
        ))?;
    }
    // Each committed write is a separate Iceberg file. The partitioned join
    // selects only equivalent probes; the other probes retain the control row.
    let probes_per_file = MATCH_PROBES / 6;
    for file in 0..6 {
        let first = file * probes_per_file + 1;
        let rows = (first..first + probes_per_file)
            .map(|id| format!("({id}, '{}')", pair.left))
            .chain((file == 0).then_some("(0, '2')".to_owned()))
            .collect::<Vec<_>>()
            .join(",");
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.probe VALUES {rows}"
        ))?;
    }
    let builds_per_file = MATCH_BUILDS / 3;
    for file in 0..3 {
        let first = file * builds_per_file + 1;
        let rows = (first..first + builds_per_file)
            .map(|id| format!("({id}, '{}')", pair.right))
            .collect::<Vec<_>>()
            .join(",");
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.build VALUES {rows}"
        ))?;
    }
    // Separate the two spellings into two verified minimum-weight split
    // sources. Repetition favors local partial aggregation.
    for text in [pair.left, pair.right] {
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.group_rows \
             SELECT sequential_number, '{text}' FROM TABLE(sequence(1,{GROUP_ROWS_PER_FILE}))"
        ))?;
    }
    let files = file_geometry(&control.execute(format!(
        "SELECT content,file_path,file_format,record_count,file_size_in_bytes \
         FROM {CATALOG}.{DATABASE}.\"group_rows$files\" ORDER BY file_path"
    ))?)?;
    retain(context, "json-relational-group-input-files.json", &files)?;
    ensure!(
        files.len() == 2
            && files.iter().all(|(content, _, format, rows, bytes)| {
                *content == 0
                    && format == "PARQUET"
                    && *rows == GROUP_ROWS_PER_FILE
                    && (1..=128 * 1024 * 1024 / 20).contains(bytes)
            }),
        "the two JSON spellings require exactly two equal-weight original Iceberg files: {files:?}"
    );
    // The only build file carries both the match and the NULL whose remote
    // arrival makes the control row's marker UNKNOWN.
    control.execute(format!(
        "INSERT INTO {CATALOG}.{DATABASE}.mark_build VALUES (1, '{}'), (2, NULL)",
        pair.right
    ))?;
    Ok(())
}

struct FixtureWork;
impl JsonWork for FixtureWork {
    type Reservation = ();

    fn step(&mut self) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
}

struct RawPair {
    left: &'static str,
    right: &'static str,
    left_json: Vec<u8>,
    right_json: Vec<u8>,
}

impl RawPair {
    fn choose(backends: usize) -> Result<Self> {
        let left = "1";
        let left_json = parse(left, &mut FixtureWork).context("encode original JSON probe")?;
        for right in ["1.0", "1.00", "1.000", "1.0000", "1.00000", "1.000000"] {
            let right_json =
                parse(right, &mut FixtureWork).context("encode original JSON build")?;
            if (2..=backends)
                .all(|count| raw_route(&left_json, count) != raw_route(&right_json, count))
            {
                return Ok(Self {
                    left,
                    right,
                    left_json,
                    right_json,
                });
            }
        }
        bail!("no declared equivalent pair distinguishes the possible distributed counts")
    }

    fn verify(&self, actual_count: usize) -> Result<serde_json::Value> {
        ensure!(
            actual_count > 1,
            "counterexample needs an actual distributed destination count"
        );
        let left = raw_route(&self.left_json, actual_count);
        let right = raw_route(&self.right_json, actual_count);
        ensure!(
            self.left_json != self.right_json && left != right,
            "the original representations would not distinguish actual {actual_count}-way routing"
        );
        Ok(json!({
            "destination_count":actual_count, "algorithm":HASH_V1,
            "left":{"text":self.left,"native":self.left_json,"raw_partition":left},
            "right":{"text":self.right,"native":self.right_json,"raw_partition":right},
        }))
    }
}

// Independent ExchangeV1 calculation for one ordinary byte-array key:
// its leaf byte hash, its byte carrier field hash, then the row combine.
fn raw_route(value: &[u8], destinations: usize) -> usize {
    const SEED: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let leaf = value.iter().fold(SEED, |state, byte| {
        (state ^ u64::from(*byte)).wrapping_mul(PRIME)
    });
    let field = (SEED ^ leaf).wrapping_mul(PRIME);
    ((SEED ^ field).wrapping_mul(PRIME) as usize) % destinations
}

fn run_phase(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    phase: Phase,
    pair: &RawPair,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    let name = phase.name();
    let settings = phase.settings();
    let plan = explain_with_settings(context, &selected.sql, &settings)?;
    let edges = match phase {
        Phase::PartitionedJoin => {
            plan.require_contract_text("HASH JOIN (PARTITIONED, LEFT OUTER)")?;
            let probe = plan.exact_join_receiver(true, false)?;
            let build = plan.exact_join_receiver(true, true)?;
            ensure!(
                probe.edge != build.edge
                    && probe.destination_fragment == build.destination_fragment,
                "partitioned join must own separate left and right edges on one destination stage"
            );
            for edge in [&probe, &build] {
                plan.require_edge_text(edge, HASH_V1)?;
                plan.require_edge_text(edge, "__json_join_key_")?;
            }
            vec![probe, build]
        }
        Phase::Group => {
            let edge = plan.partial_group_receiver()?;
            plan.require_edge_text(&edge, HASH_V1)?;
            plan.require_canonical_json_group_key(&edge)?;
            vec![edge]
        }
        Phase::BroadcastJoin | Phase::Mark => {
            let label = match phase {
                Phase::BroadcastJoin => "HASH JOIN (BROADCAST, LEFT OUTER)",
                Phase::Mark => "HASH JOIN (BROADCAST, NULL AWARE LEFT MARK)",
                _ => unreachable!(),
            };
            plan.require_contract_text(label)?;
            let edge = plan.exact_join_receiver(false, true)?;
            plan.require_edge_text(&edge, "distribution=broadcast, multiplicity=replicated")?;
            plan.require_probe_scan(&edge, "probe")?;
            let result = plan.joined_result_receiver(&edge)?;
            vec![edge, result]
        }
    };

    let (result, terminal) = observed_query(context, &selected, &settings)?;
    await_resource_convergence(context, baseline)?;
    context.recheck_live_process_launch_identities()?;
    let observed = Observed::from_logs(&backend_logs(context)?, &terminal)?;
    let row_count = result.rows.len();
    retain(
        context,
        &format!("json-relational-{name}-observed.json"),
        &json!({
            "statement":selected.sql, "settings":settings,
            "query_id":result.query_id, "pages":result.pages, "columns":result.columns,
            "rows":format!("{:?}",result.rows),
            "edges":edges, "observed":observed,
            "node_executions_converged":terminal.worker_node_executions_converged,
        }),
    )?;

    require_rows(phase, &result, pair)?;
    let (first, second) = match phase {
        Phase::PartitionedJoin => observed.join(&edges[0], &edges[1])?,
        Phase::Group => observed.group(&edges[0])?,
        Phase::BroadcastJoin => observed.broadcast(&edges[0], &edges[1], false)?,
        Phase::Mark => observed.broadcast(&edges[0], &edges[1], true)?,
    };
    let raw_counterexample = match phase {
        Phase::PartitionedJoin | Phase::Group => {
            Some(pair.verify(observed.actual_count(first.destination.stage))?)
        }
        Phase::BroadcastJoin | Phase::Mark => None,
    };
    let source_work = observed.require_work(&first.source.backend)?;
    let destination_work = observed.require_work(&first.destination.backend)?;
    let second_source_work = second
        .map(|handoff| observed.require_work(&handoff.source.backend))
        .transpose()?;
    let second_destination_work = second
        .map(|handoff| observed.require_work(&handoff.destination.backend))
        .transpose()?;
    let retained_mark_key = if matches!(phase, Phase::Mark) {
        Some(observed.mark_keys.iter().find(|key| {
            key.task == first.destination && key.query_generation == destination_work.query_generation && key.rows > 0
        }).context("remote complete mark lost its destination's original retained-key Work witness")?)
    } else {
        None
    };
    let delivery = observe_root_delivery_backing(context, &observed)?;
    retain(
        context,
        &format!("json-relational-{name}-witness.json"),
        &json!({
            "execution_id":observed.execution_id, "row_count":row_count,
            "edges":edges, "positive_data":[Some(first),second], "raw_counterexample":raw_counterexample,
            "client_root_delivery":delivery,
            "work":{"source":source_work,"destination":destination_work,"second_source":second_source_work,
                "second_destination":second_destination_work, "retained_mark_keys":retained_mark_key},
        }),
    )?;
    context.action(format!(
        "verified {name} on original execution {} and {} result rows",
        observed.execution_id, row_count
    ));
    Ok(())
}

fn require_rows(phase: Phase, result: &StatementResult, pair: &RawPair) -> Result<()> {
    use TrinoValue::{Boolean, Integer, Null, Text};
    match phase {
        Phase::PartitionedJoin | Phase::BroadcastJoin => {
            require_result_types(result, &["bigint", "bigint", "varchar", "varchar"])?;
            let mut seen = BTreeSet::new();
            for row in &result.rows {
                match row.as_slice() {
                    [
                        Integer(left),
                        Integer(right),
                        Text(left_text),
                        Text(right_text),
                    ] if (1..=MATCH_PROBES).contains(left)
                        && (1..=MATCH_BUILDS).contains(right)
                        && left_text == pair.left
                        && right_text == pair.right =>
                    {
                        ensure!(
                            seen.insert((*left, *right)),
                            "duplicate matching left/right source row: {row:?}"
                        );
                    }
                    [Integer(0), Null, Text(left_text), Null]
                        if matches!(phase, Phase::BroadcastJoin) && left_text == "2" =>
                    {
                        ensure!(seen.insert((0, 0)), "duplicate NULL-extended result");
                    }
                    _ => {
                        bail!("unexpected stable join source IDs or original JSON payload: {row:?}")
                    }
                }
            }
            ensure!(
                seen.len()
                    == (MATCH_PROBES * MATCH_BUILDS) as usize
                        + usize::from(matches!(phase, Phase::BroadcastJoin)),
                "join result dropped one or more original pairs: {}",
                seen.len()
            );
        }
        Phase::Group => {
            require_result_types(result, &["varchar", "bigint"])?;
            ensure!(
                matches!(result.rows.as_slice(), [row] if
                matches!(row.as_slice(), [Text(text), Integer(count)]
                    if *count == 2 * GROUP_ROWS_PER_FILE && (text == pair.left || text == pair.right))),
                "local partials did not merge into one group with an original representative: {:?}",
                result.rows
            );
        }
        Phase::Mark => {
            require_result_types(result, &["bigint", "boolean"])?;
            let mut ids = BTreeSet::new();
            for row in &result.rows {
                match row.as_slice() {
                    [Integer(id), Boolean(true)] if (1..=MATCH_PROBES).contains(id) => {
                        ensure!(ids.insert(*id), "duplicate matching mark probe")
                    }
                    [Integer(0), Null] => ensure!(ids.insert(0), "duplicate UNKNOWN mark probe"),
                    _ => bail!(
                        "remote build did not supply the original match/NULL truth values: {row:?}"
                    ),
                }
            }
            ensure!(
                ids.len() == (MATCH_PROBES + 1) as usize,
                "complete mark lost one or more probes"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_relational_keys_independent_raw_routing_example() {
        let pair = RawPair::choose(3).expect("the fixture distinguishes both candidate fanouts");
        pair.verify(2).unwrap();
        pair.verify(3).unwrap();
        assert!(pair.verify(1).is_err());
    }
}
