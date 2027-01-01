// SPDX-License-Identifier: Apache-2.0

//! Pause one real scan queue after admission. Other workers must dequeue and
//! read objects while the held worker still owns its accepted assignments.
use super::{
    connector::{
        connector_control_plan::{READER, settle_statement_observation},
        require_three_backends, with_cleanup,
    },
    hive_scan_fixture::{Fixture, READERS, declaration, table},
    sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
};
use crate::{
    actors::sql::{SqlSession, StatementResult, TrinoValue},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
        ScenarioObservation,
    },
};
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, loopback_s3::LoopbackS3Object,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{
    TASK_SPLIT_ASSIGNMENT_ACCEPTED as ACCEPTED, TASK_SPLIT_CONSUMPTION_HOLD as HOLD_EVENT,
    TASK_SPLIT_PLACEMENT as PLACEMENT, TASK_SPLIT_QUEUE_DEQUEUE as DEQUEUE,
    TASK_SPLIT_WINDOW_SEND as SEND,
};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

const HOLD: &str = novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
const SCAN: &str = "SELECT row_id FROM pressure.sales.items";
const COUNT: &str = "SELECT count(*) FROM pressure.sales.items";
const TARGET: usize = 0;

pub(super) struct HiveSplitPressure {
    fixture: Mutex<Option<Fixture>>,
    controls: SqlIntentOwner,
}
impl Default for HiveSplitPressure {
    fn default() -> Self {
        Self {
            fixture: Mutex::new(None),
            controls: SqlIntentOwner::for_large_reads(),
        }
    }
}

impl Scenario for HiveSplitPressure {
    fn name(&self) -> &'static str {
        "connector/hive-split-pressure"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "scan.parallelism",
            secondary: &["object-storage", "query.result", "task.lifecycle"],
        }
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
            .with_observation(ScenarioObservation::Prelaunch(
                "Freeze the Hive statements and a single worker split consumption hold",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Match split placement, acceptance and actual dequeue to the selected statement",
            ))
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            let mut c = base.clone();
            c.name = "pressure".into();
            c.properties.extend([
                ("hive.recursive-directories".into(), "true".into()),
                ("hive.max-outstanding-splits".into(), "6".into()),
                ("hive.max-outstanding-splits-size".into(), "1MB".into()),
                ("hive.max-splits-per-second".into(), "24".into()),
                ("hive.max-split-size".into(), "4kB".into()),
                ("hive.parquet.max-split-size".into(), "512B".into()),
            ]);
            vec![c]
        })?;
        fixture.install(vec![table(
            &[("amount", "bigint"), ("row_id", "bigint")],
            &[],
            false,
        )]);
        *self.fixture.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let statements = [true, false]
            .into_iter()
            .map(|held| StatementSpec {
                sql: SCAN.into(),
                observations: (0..size).map(|i| (i, READER, None)).collect(),
                faults: if held { vec![(TARGET, HOLD)] } else { vec![] },
            })
            .collect();
        Ok(Some(self.controls.freeze(
            statements,
            &[],
            size,
            deadline,
        )?))
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self.fixture.lock().unwrap();
        let fixture = guard.as_ref().context("missing split pressure fixture")?;
        let mut expected = Vec::new();
        let mut files = Vec::new();
        for (index, groups) in [9, 7, 1, 4, 1, 2, 3, 1].into_iter().enumerate() {
            let key = match index {
                0 => "sales/a/part".into(),
                1 => "sales/a//part".into(),
                _ => format!("sales/part-{index}"),
            };
            let rows = (0..groups)
                .map(|row| 1000 * index as i64 + row)
                .collect::<Vec<_>>();
            let bytes = parquet(&rows)?;
            files.push(json!({"key":key,"bytes":bytes.len(),"ids":rows}));
            expected.extend(rows);
            fixture.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "warehouse".into(),
                key,
                bytes,
            })?;
        }
        let mut checks = Vec::new();
        let run = (|| -> Result<()> {
            for (index, weighted) in [true, false].into_iter().enumerate() {
                cx.action(if weighted {
                    "hold the first worker and consume weighted ranges on the others"
                } else {
                    "change the Parquet boundary and run with standard weights"
                });
                let mut session = SqlSession::new(cx.sql_user(), cx.trino_port(), cx.deadline())?;
                let bound = if weighted {
                    512
                } else {
                    session.execute("SET SESSION pressure.parquet_max_split_size = '347B'")?;
                    session
                        .execute("SET SESSION pressure.size_based_split_weights_enabled = false")?;
                    347
                };
                let count = integers(session.execute(COUNT)?)?;
                ensure!(
                    count == [expected.len() as i64],
                    "wrong Hive count {count:?}"
                );
                let selected = self.controls.take(index)?;
                let before = fixture.storage.request_log().len();
                let (rows, paused) = scan(cx, fixture, &selected, session, before)?;
                let trace = delivery(cx, &selected)?;
                let reads = fixture.storage.request_log();
                let objects = reads[before..]
                    .iter()
                    .filter(|r| {
                        r.method == "GET"
                            && r.complete
                            && r.bytes_written > 0
                            && r.path.contains("/sales/")
                    })
                    .map(|r| json!({"key":r.path,"worker":r.credential_key_id}))
                    .collect::<Vec<_>>();
                checks.push(json!({"weighted":weighted,"bound":bound,"count":count,"rows":rows,"held":paused,"trace":trace,"reads":objects}));
                ensure!(
                    rows == expected,
                    "wrong second-column row identities {rows:?}"
                );
                verify(&trace, weighted, &files, bound)?;
                for file in &files {
                    ensure!(
                        objects.iter().any(|r| r["key"]
                            .as_str()
                            .is_some_and(|s| s.ends_with(file["key"].as_str().unwrap()))),
                        "missing object read {file}"
                    );
                }
            }
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("pressure.json"),
            serde_json::to_vec_pretty(&json!({"files":files,"checks":checks}))?,
        )?;
        run
    }
    fn teardown(&self) -> Result<()> {
        self.fixture.lock().unwrap().take();
        Ok(())
    }
}

// One row per group. The second physical column encodes both the object's
// identity and the original row ordinal, independent of any split boundary.
fn parquet(ids: &[i64]) -> Result<Vec<u8>> {
    let rows = RecordBatch::try_from_iter([
        (
            "amount",
            Arc::new(Int64Array::from(vec![7; ids.len()])) as ArrayRef,
        ),
        (
            "row_id",
            Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
        ),
    ])?;
    let mut writer = ArrowWriter::try_new(Vec::new(), rows.schema(), None)?;
    for i in 0..ids.len() {
        writer.write(&rows.slice(i, 1))?;
        writer.flush()?;
    }
    Ok(writer.into_inner()?)
}
fn integers(result: StatementResult) -> Result<Vec<i64>> {
    let mut rows = result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(n)] => Ok(*n),
            _ => anyhow::bail!("expected one bigint in each row, got {row:?}"),
        })
        .collect::<Result<Vec<_>>>()?;
    rows.sort_unstable();
    Ok(rows)
}

fn scan(
    cx: &mut ScenarioContext,
    fixture: &Fixture,
    selected: &SelectedStatement,
    mut session: SqlSession,
    before: usize,
) -> Result<(Vec<i64>, Value)> {
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(cx, pending, &selected.sql)?;
    let worker = thread::Builder::new()
        .name("hive-pressure".into())
        .spawn(move || session.run_pending(pending));
    let (result, control) = match worker {
        Ok(worker) => {
            let control = if selected.faults.is_empty() {
                Ok(Value::Null)
            } else {
                let held = wait_for_progress(cx, fixture, selected, before, &worker);
                let release =
                    cx.handle()
                        .end_selected_query_lifecycle_fault(TARGET, HOLD, &selected.token);
                with_cleanup(held, release)
            };
            let control = if control.is_err() {
                with_cleanup(
                    control,
                    cancel.delete(selected.deadline).map_err(Into::into),
                )
            } else {
                control
            };
            let result = worker
                .join()
                .map_err(|_| anyhow::anyhow!("Hive reader panicked"))
                .and_then(|result| result.map_err(Into::into));
            (result, control)
        }
        Err(error) => {
            let cleanup = cancel.delete(selected.deadline).map_err(Into::into);
            let release = if selected.faults.is_empty() {
                Ok(())
            } else {
                cx.handle()
                    .end_selected_query_lifecycle_fault(TARGET, HOLD, &selected.token)
            };
            (
                Err(error.into()),
                with_cleanup(Ok(Value::Null), with_cleanup(cleanup, release)),
            )
        }
    };
    let settled = settle_statement_observation(cx, &observation, result.is_ok(), selected.deadline);
    let rows = with_cleanup(result, settled)?;
    Ok((integers(rows)?, control?))
}

fn wait_for_progress<T>(
    cx: &mut ScenarioContext,
    fixture: &Fixture,
    selected: &SelectedStatement,
    before: usize,
    worker: &thread::JoinHandle<T>,
) -> Result<Value> {
    loop {
        ensure!(
            !worker.is_finished() && Instant::now() < selected.deadline,
            "no peer progress before release"
        );
        if let Some(binding) = cx.handle().selected_split_hold(TARGET, &selected.token)? {
            let reads = fixture.storage.request_log();
            let peer_gets = reads[before..]
                .iter()
                .filter(|r| {
                    r.complete
                        && r.method == "GET"
                        && r.bytes_written > 0
                        && r.path.contains("/sales/")
                })
                .filter_map(|r| r.credential_key_id.as_deref())
                .collect::<std::collections::BTreeSet<_>>();
            if READERS[2..].iter().all(|key| peer_gets.contains(key)) {
                ensure!(
                    !peer_gets.contains(READERS[1]),
                    "held worker read an object"
                );
                let trace = delivery(cx, selected)?;
                ensure!(
                    !trace.workers[TARGET].iter().any(|l| l.contains(DEQUEUE)),
                    "held queue dequeued before release"
                );
                if trace.workers[TARGET]
                    .iter()
                    .any(|l| l.contains(ACCEPTED) && number(l, "enqueued").is_ok_and(|n| n > 0))
                    && trace.workers[1..]
                        .iter()
                        .all(|log| log.iter().any(|l| l.contains(DEQUEUE)))
                {
                    return Ok(json!({"target":binding,"readers":peer_gets,"trace":trace}));
                }
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[derive(serde::Serialize)]
struct Trace {
    frontend: Vec<String>,
    workers: Vec<Vec<String>>,
}

fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|word| word.split_once('='))
        .find_map(|(k, v)| (k == key).then_some(v))
}
fn number(line: &str, key: &str) -> Result<u64> {
    Ok(field(line, key)
        .with_context(|| format!("missing {key} in {line}"))?
        .parse()?)
}

fn delivery(cx: &mut ScenarioContext, selected: &SelectedStatement) -> Result<Trace> {
    let cluster = cx.handle();
    let frontend = cluster
        .fe_log_contents()?
        .lines()
        .filter(|line| {
            (line.contains(PLACEMENT) || line.contains(SEND))
                && field(line, "token") == Some(selected.token.as_str())
        })
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let execution = frontend
        .first()
        .and_then(|l| field(l, "execution_id"))
        .context("missing split window execution")?;
    let mut workers = Vec::new();
    for i in 0..cluster.be_count() {
        let log = cluster.be_log_contents(i)?;
        workers.push(
            log.lines()
                .filter(|l| {
                    [ACCEPTED, DEQUEUE, HOLD_EVENT]
                        .iter()
                        .any(|m| l.contains(*m))
                        && field(l, "execution_id") == Some(execution)
                })
                .map(str::to_owned)
                .collect(),
        );
    }
    Ok(Trace { frontend, workers })
}

fn verify(trace: &Trace, weighted: bool, files: &[Value], bound: u64) -> Result<()> {
    // Every group belongs to just one range. Object length independently
    // predicts the number of ranges, including those containing no group.
    let ranges: u64 = files
        .iter()
        .map(|f| f["bytes"].as_u64().unwrap().div_ceil(bound))
        .sum();
    let mut placements = 0;
    let mut saw_fraction = false;
    for line in trace.frontend.iter().filter(|l| l.contains(PLACEMENT)) {
        placements += 1;
        ensure!(
            field(line, "range_key") == Some("none"),
            "unexpected content affinity"
        );
        let mut least = u64::MAX;
        let mut chosen = None;
        for (index, target) in field(line, "targets")
            .context("missing targets")?
            .split(',')
            .enumerate()
        {
            let parts = target.split(':').collect::<Vec<_>>();
            ensure!(
                // With no affinity key every worker has the same priority.
                parts.len() == 9 && parts[3] == "true",
                "unexpected target {target}"
            );
            let weight = parts[6].parse::<u64>()?;
            saw_fraction |= !weight.is_multiple_of(100);
            if parts[4] == "true" {
                least = least.min(weight);
                if index as u64 == number(line, "chosen")? {
                    chosen = Some(weight);
                }
            }
        }
        ensure!(
            chosen == Some(least),
            "did not select a ready worker with minimum outstanding weight: {line}"
        );
    }
    let sent = trace
        .frontend
        .iter()
        .filter(|l| l.contains(SEND))
        .map(|l| number(l, "selected"))
        .sum::<Result<u64>>()?;
    let all = trace.workers.iter().flatten();
    let accepted = all
        .clone()
        .filter(|l| l.contains(ACCEPTED))
        .map(|l| number(l, "enqueued"))
        .sum::<Result<u64>>()?;
    let consumed = all.filter(|l| l.contains(DEQUEUE)).count() as u64;
    ensure!(
        [placements, sent, accepted, consumed] == [ranges; 4],
        "expected {ranges} placements, sends, accepts and dequeues, got {placements}, {sent}, {accepted}, {consumed}"
    );
    ensure!(saw_fraction == weighted, "unexpected outstanding weights");
    if weighted {
        let phases = trace.workers[TARGET]
            .iter()
            .filter(|l| l.contains(HOLD_EVENT))
            .filter_map(|l| field(l, "phase"))
            .collect::<Vec<_>>();
        ensure!(
            phases == ["reserved", "released"],
            "unexpected hold {phases:?}"
        );
    }
    Ok(())
}
