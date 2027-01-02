// SPDX-License-Identifier: Apache-2.0

//! Separate pruning during enumeration from pruning on the original Worker.
//! Only the probe has a split queue. The missing day lies *inside* the build
//! bounds, so a min/max test alone cannot explain an absent object request.
use super::{
    connector::{
        connector_control_plan::{READER, settle_statement_observation},
        require_three_backends, with_cleanup,
    },
    hive_scan_fixture::{
        Fixture, READERS, declaration, details, filtered_names, names, part, table,
    },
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
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_observation_markers::{
    RF_FEEDBACK_ADMITTED as FEEDBACK, RF_MEMBERSHIP_HELD as HELD, RF_MEMBERSHIP_READY as READY,
    RF_SPLIT_INITIAL_WAIT_RESOLVED as WAIT, TASK_SPLIT_ASSIGNMENT_ACCEPTED as ACCEPTED,
    TASK_SPLIT_CONSUMPTION_HOLD as HOLD, TASK_SPLIT_QUEUE_DEQUEUE as DEQUEUE,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

const BUILD: &str = QueryLifecycleFaultKind::MembershipHold.as_str();
const SPLIT: &str = QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
// Populate the build on all three workers. An empty inner build may
// retire its Task before the remote handoffs reach the designated FE
// publisher (ADR-0415). Only day 1 matches the two probe partitions.
const QUERY: &str = "SELECT p.amount FROM shop.sales.items p JOIN (VALUES
    (DATE '2026-01-01'), (DATE '2026-01-03'), (DATE '2026-01-04'),
    (DATE '2026-01-05'), (DATE '2026-01-06'), (DATE '2026-01-07'),
    (DATE '2026-01-08'), (DATE '2026-01-09'), (DATE '2026-01-10'),
    (DATE '2026-01-11'), (DATE '2026-01-12'), (DATE '2026-01-13'),
    (DATE '2026-01-14'), (DATE '2026-01-15'), (DATE '2026-01-16')
    ) b(ds) ON p.ds = b.ds";
const DAYS: [&str; 2] = ["ds=2026-01-01", "ds=2026-01-02"];
const PER_DAY: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Timing {
    Disabled,
    BeforeOpen,
    AfterOpen,
    BeforeList,
}

fn trials() -> impl Iterator<Item = (&'static str, Timing)> {
    ["BROADCAST", "PARTITIONED"].into_iter().flat_map(|join| {
        [
            Timing::Disabled,
            Timing::BeforeOpen,
            Timing::AfterOpen,
            Timing::BeforeList,
        ]
        .into_iter()
        .map(move |when| (join, when))
    })
}

pub(super) struct DynamicOpen {
    fixture: Mutex<Option<Fixture>>,
    controls: SqlIntentOwner,
}

impl Default for DynamicOpen {
    fn default() -> Self {
        Self {
            fixture: Mutex::new(None),
            controls: SqlIntentOwner::for_large_reads(),
        }
    }
}

impl Scenario for DynamicOpen {
    fn name(&self) -> &'static str {
        "connector/hive-dynamic-open"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "runtime-filter",
            secondary: &["join", "object-storage", "query.result", "scan.parallelism"],
        }
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
          .with_observation(ScenarioObservation::Prelaunch(
             "Authorize the membership handoffs and the probe split holds for each statement",
          ))
          .with_observation(ScenarioObservation::DuringExecution(
             "Observe accepted splits, completed subscriptions and object requests before release",
          ))
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start(root)?;
        for day in 1..=DAYS.len() {
            for i in 0..PER_DAY {
                fixture.put_amounts(&key(day, i), &[(day * 10 + i) as i64])?;
            }
        }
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
        let statements = trials()
            .map(|(_, when)| {
                let mut faults = Vec::new();
                if when != Timing::Disabled {
                    faults.extend((0..size).map(|i| (i, BUILD)));
                }
                if when == Timing::BeforeOpen {
                    faults.extend((0..size).map(|i| (i, SPLIT)));
                }
                StatementSpec {
                    sql: QUERY.into(),
                    observations: (0..size).map(|i| (i, READER, None)).collect(),
                    faults,
                }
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
        let fixture = guard.as_ref().context("missing Hive timing fixture")?;
        let mut checks = Vec::new();
        for (index, (join, when)) in trials().enumerate() {
            cx.action(format!("{join} Hive probe {when:?}"));
            let selected = self.controls.take(index)?;
            let mut check = json!({"join":join,"timing":format!("{when:?}")});
            let first = fixture.storage.request_log().len();
            let result = trial(cx, fixture, &selected, join, when, first, &mut check);
            check["hms"] = json!(fixture.observed());
            check["storage"] = json!(
                fixture.storage.request_log()[first..]
                    .iter()
                    .map(|r| json!([
                        r.ordinal,
                        r.method,
                        r.path,
                        r.credential_key_id,
                        r.requested,
                        r.status,
                        r.complete,
                        r.bytes_written
                    ]))
                    .collect::<Vec<_>>()
            );
            checks.push(check);
            fs::write(
                cx.scenario_root().join("timing.json"),
                serde_json::to_vec_pretty(&checks)?,
            )?;
            result.with_context(|| format!("Hive {join} {when:?}"))?;
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        self.fixture.lock().unwrap().take();
        Ok(())
    }
}

fn key(day: usize, i: usize) -> String {
    format!("day/2026-01-{day:02}/part-{i}")
}

fn trial(
    cx: &mut ScenarioContext,
    fixture: &Fixture,
    selected: &SelectedStatement,
    join: &'static str,
    when: Timing,
    first: usize,
    check: &mut Value,
) -> Result<()> {
    let parts = [
        part("2026-01-01", "s3://current/day/2026-01-01", true),
        part("2026-01-02", "s3://current/day/2026-01-02", true),
    ];
    fixture.install(vec![
        table(&[("amount", "bigint")], &[("ds", "date")], false),
        names(&DAYS),
        filtered_names(&[""], &DAYS),
        details(&DAYS, &parts),
        details(&DAYS[..1], &parts[..1]),
    ]);
    let mut session = SqlSession::new(cx.sql_user(), cx.trino_port(), cx.deadline())?;
    for setting in [
        "novarocks_global_runtime_filter_build_max_size = 10737418240".into(),
        "novarocks_global_runtime_filter_probe_min_selectivity = 0.0".into(),
        "join_reordering_strategy = 'NONE'".into(),
        // Let a broadcast probe open both local files while the first
        // input on each driver is waiting for its build.
        "task_concurrency = 4".into(),
        format!("join_distribution_type = '{join}'"),
        format!("enable_dynamic_filtering = {}", when != Timing::Disabled),
        format!(
            "shop.dynamic_filtering_wait_timeout = '{}'",
            match when {
                Timing::BeforeList => "60s",
                Timing::BeforeOpen => "100ms",
                _ => "0s",
            }
        ),
    ] {
        session
            .execute(format!("SET SESSION {setting}"))
            .with_context(|| setting)?;
    }
    let plan = session
        .execute(format!(
            "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {QUERY}"
        ))?
        .rows
        .into_iter()
        .map(|mut row| match row.pop() {
            Some(TrinoValue::Text(line)) if row.is_empty() => Ok(line),
            other => anyhow::bail!("unexpected EXPLAIN output {other:?}"),
        })
        .collect::<Result<Vec<_>>>()?
        .join("\n");
    check["plan"] = json!(plan);
    ensure!(
        plan.contains(&format!("HASH JOIN ({join}"))
            && plan.contains("consumer binding") == (when != Timing::Disabled),
        "wrong probe plan: {plan}"
    );
    ensure!(
        fixture.storage.request_log().len() == first,
        "EXPLAIN read storage"
    );
    let mut gate = Gate {
        fixture,
        first,
        selected,
        join,
        when,
        remaining: selected.faults.clone(),
        phases: Vec::new(),
        execution: None,
    };
    let result = gate.scan(cx, session);
    check["phases"] = json!(gate.phases);
    let rows = result?;
    check["rows"] = json!(rows);
    if let Some(id) = &gate.execution {
        let fe = cx.handle().fe_log_contents()?;
        let events = fe
            .lines()
            .filter(|l| {
                field(l, "execution_id") == Some(id) && (l.contains(WAIT) || l.contains(FEEDBACK))
            })
            .collect::<Vec<_>>();
        check["feedback"] = json!(events);
        if matches!(when, Timing::BeforeOpen | Timing::BeforeList) {
            let expected = if when == Timing::BeforeList {
                "ready"
            } else {
                "deadline_elapsed"
            };
            ensure!(
                events
                    .iter()
                    .any(|l| l.contains(WAIT) && field(l, "outcome") == Some(expected)),
                "expected {expected} at the first fetch: {events:?}"
            );
        }
        if when == Timing::BeforeOpen {
            let mut final_events = Vec::new();
            for i in 0..cx.handle().be_count() {
                let log = cx.handle().be_log_contents(i)?;
                let events = log
                    .lines()
                    .filter(|l| {
                        field(l, "execution_id") == Some(id)
                            && (l.contains(DEQUEUE) || l.contains(HOLD))
                    })
                    .collect::<Vec<_>>();
                ensure!(
                    events
                        .iter()
                        .any(|l| l.contains(HOLD) && field(l, "phase") == Some("released"))
                        && events.iter().any(|l| l.contains(DEQUEUE)),
                    "held queue did not resume: {events:?}"
                );
                final_events.push(json!(events));
            }
            check["resumed"] = json!(final_events);
        }
    }
    ensure!(rows == [10, 11, 12], "incorrect joined rows: {rows:?}");
    let all = matches!(when, Timing::AfterOpen | Timing::Disabled);
    let expect = expected_files(all);
    let gets = gate.gets()?;
    ensure!(
        gets == expect,
        "unexpected GET set {gets:?}, expected {expect:?}"
    );
    let requests = fixture.storage.request_log();
    // Only a ready initial wait can cut the original metadata batch here.
    let days = if when == Timing::BeforeList {
        1
    } else {
        DAYS.len()
    };
    let details = format!("details {}", DAYS[..days].join(","));
    ensure!(
        fixture
            .observed()
            .iter()
            .filter(|op| op.starts_with("details "))
            .eq([&details]),
        "unexpected partition metadata requests: {:?}",
        fixture.observed()
    );
    let lists = requests[first..]
        .iter()
        .filter(|r| {
            r.method == "GET"
                && r.path == "/current"
                && r.credential_key_id.as_deref() == Some(READERS[0])
        })
        .count();
    ensure!(
        lists == days,
        "expected {days} partition listings, saw {lists}"
    );
    for file in &expect {
        ensure!(
            requests[first..].iter().any(|r| r.path.ends_with(file)
                && r.delivered().is_some()
                && r.bytes_written > 0
                && r.credential_key_id
                    .as_deref()
                    .is_some_and(|k| READERS[1..].contains(&k))),
            "missing Worker data for {file}"
        );
    }
    Ok(())
}

fn expected_files(all: bool) -> BTreeSet<String> {
    (1..=if all { 2 } else { 1 })
        .flat_map(|day| (0..PER_DAY).map(move |i| key(day, i)))
        .collect()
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
fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|word| word.split_once('='))
        .find_map(|(k, v)| (k == key).then(|| v.trim_matches('"')))
}

struct Gate<'a> {
    fixture: &'a Fixture,
    first: usize,
    selected: &'a SelectedStatement,
    join: &'static str,
    when: Timing,
    remaining: Vec<(usize, &'static str)>,
    phases: Vec<Value>,
    execution: Option<String>,
}

impl Gate<'_> {
    fn gets(&self) -> Result<BTreeSet<String>> {
        let mut files = BTreeSet::new();
        for r in &self.fixture.storage.request_log()[self.first..] {
            if r.method == "GET"
                && let Some((_, file)) = r.path.split_once("/current/")
                && !file.is_empty()
            {
                ensure!(
                    file.starts_with("day/"),
                    "unexpected object request {}",
                    r.path
                );
                files.insert(file.to_owned());
            }
        }
        Ok(files)
    }

    fn scan(&mut self, cx: &mut ScenarioContext, mut session: SqlSession) -> Result<Vec<i64>> {
        let selected = self.selected;
        let pending = session.submit(&selected.sql)?;
        let cancel = pending.cancel_handle();
        let (pending, observation) = selected.arm_pending(cx, pending, &selected.sql)?;
        let actor = thread::Builder::new()
            .name("hive-dynamic-open".into())
            .spawn(move || session.run_pending(pending));
        let progress = match &actor {
            Ok(worker) if self.when != Timing::Disabled => self.control(cx, worker),
            Ok(_) => Ok(()),
            Err(error) => Err(anyhow::anyhow!("spawn Hive query: {error}")),
        };
        // End every remaining grant even if evidence collection or an
        // earlier release failed. Do not abandon an armed SQL actor.
        let control = with_cleanup(progress, self.release(cx, None));
        let control = if control.is_err() {
            with_cleanup(
                control,
                cancel.delete(selected.deadline).map_err(Into::into),
            )
        } else {
            control
        };
        let result = actor
            .map_err(anyhow::Error::from)
            .and_then(|worker| {
                worker
                    .join()
                    .map_err(|_| anyhow::anyhow!("Hive query panicked"))
            })
            .and_then(|rows| rows.map_err(Into::into));
        let settled =
            settle_statement_observation(cx, &observation, result.is_ok(), selected.deadline);
        let rows = with_cleanup(with_cleanup(result, settled), control)?;
        integers(rows)
    }

    fn release(&mut self, cx: &mut ScenarioContext, kind: Option<&str>) -> Result<()> {
        let mut result = Ok(());
        for (i, action) in std::mem::take(&mut self.remaining) {
            if kind.is_some_and(|k| k != action) {
                self.remaining.push((i, action));
                continue;
            }
            let ended =
                cx.handle()
                    .end_selected_query_lifecycle_fault(i, action, &self.selected.token);
            if ended.is_err() {
                self.remaining.push((i, action));
            }
            result = with_cleanup(result, ended);
        }
        result
    }

    fn control<T>(
        &mut self,
        cx: &mut ScenarioContext,
        worker: &thread::JoinHandle<T>,
    ) -> Result<()> {
        let deadline = self.selected.deadline;
        let active = || {
            ensure!(
                !worker.is_finished() && Instant::now() < deadline,
                "query exited or expired before the expected phase"
            );
            Ok::<(), anyhow::Error>(())
        };
        let backends = cx.handle().be_count();
        // Only remote senders are parked in a partitioned join.
        let needed = if self.join == "BROADCAST" {
            backends
        } else {
            backends - 1
        };
        let (id, channel) = loop {
            active()?;
            let mut held = Vec::new();
            for index in 0..backends {
                let evidence =
                    cx.handle()
                        .native_fault_evidence(index, BUILD, &self.selected.token)?;
                if !evidence.hit {
                    continue;
                }
                let binding = evidence.binding.context("missing membership binding")?;
                let execution = format!(
                    "{}:{}:{}",
                    binding.query_id_hi, binding.query_id_lo, binding.attempt_id
                );
                let log = cx.handle().be_log_contents(index)?;
                if let Some(line) = log
                    .lines()
                    .find(|l| l.contains(HELD) && field(l, "execution_id") == Some(&execution))
                {
                    ensure!(field(line, "action") == Some(BUILD), "wrong hold: {line}");
                    held.push((
                        execution,
                        field(line, "channel")
                            .context("no filter channel")?
                            .to_owned(),
                        index,
                        line.to_owned(),
                    ));
                }
            }
            if held.len() == needed {
                let (id, channel, _, _) = &held[0];
                ensure!(
                    held.iter().all(|(x, y, _, _)| x == id && y == channel),
                    "mixed handoffs: {held:?}"
                );
                self.phases.push(json!({"held":held}));
                break (id.clone(), channel.clone());
            }
            thread::sleep(Duration::from_millis(10));
        };
        cx.action(format!(
            "{} {:?} parked {needed} producers for {id} channel {channel}",
            self.join, self.when
        ));
        self.execution = Some(id.clone());
        match self.when {
            Timing::BeforeOpen => {
                for ready in [false, true] {
                    loop {
                        active()?;
                        if let Some(trace) = self.held_splits(cx, &id, &channel, ready)? {
                            let gets = self.gets()?;
                            self.phases
                                .push(json!({"ready":ready,"trace":trace,"gets":gets}));
                            ensure!(gets.is_empty(), "file opened during split hold: {gets:?}");
                            break;
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                    if !ready {
                        cx.action("all Hive splits accepted, releasing the build");
                        self.release(cx, Some(BUILD))?;
                    }
                }
                cx.action("every held scan has the completed membership, releasing splits");
                self.release(cx, Some(SPLIT))
            }
            Timing::AfterOpen => {
                let files = expected_files(true);
                loop {
                    active()?;
                    let gets = self.gets()?;
                    if gets == files {
                        self.phases.push(json!({"before_build_release":gets}));
                        return self.release(cx, Some(BUILD));
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
            Timing::BeforeList => {
                let observed = self.fixture.observed();
                self.phases.push(json!({"before_build_release":observed}));
                ensure!(
                    self.fixture.storage.request_log().len() == self.first,
                    "listed before build release"
                );
                self.release(cx, Some(BUILD))
            }
            Timing::Disabled => unreachable!(),
        }
    }

    fn held_splits(
        &self,
        cx: &mut ScenarioContext,
        id: &str,
        channel: &str,
        ready: bool,
    ) -> Result<Option<Vec<Value>>> {
        let mut accepted = 0;
        let mut trace = Vec::new();
        for index in 0..cx.handle().be_count() {
            let Some(binding) = cx
                .handle()
                .selected_split_hold(index, &self.selected.token)?
            else {
                return Ok(None);
            };
            let log = cx.handle().be_log_contents(index)?;
            let lines = log
                .lines()
                .filter(|l| {
                    field(l, "execution_id") == Some(id)
                        && [HOLD, ACCEPTED, READY, DEQUEUE]
                            .iter()
                            .any(|m| l.contains(*m))
                })
                .collect::<Vec<_>>();
            ensure!(
                !lines.iter().any(|l| l.contains(DEQUEUE)),
                "early dequeue: {lines:?}"
            );
            if !lines
                .iter()
                .any(|l| l.contains(HOLD) && field(l, "phase") == Some("reserved"))
            {
                return Ok(None);
            }
            let mut tasks = BTreeSet::new();
            for line in lines.iter().filter(|l| l.contains(ACCEPTED)) {
                let count = field(line, "enqueued")
                    .context("missing count")?
                    .parse::<usize>()?;
                if count > 0 {
                    tasks.insert(field(line, "task_key").context("missing scan task")?);
                    accepted += count;
                }
            }
            if tasks.is_empty() {
                return Ok(None);
            }
            for task in tasks {
                let published = lines.iter().any(|l| {
                    l.contains(READY)
                        && field(l, "channel") == Some(channel)
                        && field(l, "task") == Some(task)
                });
                if ready && !published {
                    return Ok(None);
                }
                ensure!(
                    ready || !published,
                    "consumer published while build was held"
                );
            }
            trace.push(json!({"index":index,"binding":binding,"events":lines}));
        }
        let total = PER_DAY * DAYS.len();
        ensure!(accepted <= total, "unexpected split count {accepted}");
        Ok((accepted == total).then_some(trace))
    }
}
