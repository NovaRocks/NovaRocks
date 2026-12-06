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
//! Explicit lifecycle coverage for JSON mark joins. The fixed integer
//! keys give an independent three-valued oracle; object key order differs on
//! the two inputs. The existing joined SQL actor owns cancellation and reentry.
use super::{
    connector::{create_catalog, create_warehouse},
    query_lifecycle::{await_resource_convergence, resource_snapshot},
    sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
    writer_statement_actor::{ReadSessionSettings, WriterActor, retain_write_result},
};
use crate::scenario::ScenarioFeatures;
use crate::{
    actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue},
    scenario::{Scenario, ScenarioContext, ScenarioLaunchConfig},
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_test_trino_client::TypeArgument;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[path = "json_membership/relational.rs"]
mod relational;

const CATALOG: &str = "json_mark";
const DATABASE: &str = "membership";
const HOLD: &str = "join-build-before-publish-hold";
const PROBES: i64 = 3072;
const CAPACITY_BYTES: u64 = 128 * 1024 * 1024;
// The complete RHS has twice the target's declared budget, before metadata.
// The small mark control must succeed under exactly that same target budget.
const BIG_ROWS: i64 = 4 * 1024 * 1024;
const BIG_TEXT: i64 = 64;
const CAPACITY_SETTINGS: ReadSessionSettings = ReadSessionSettings { pipeline_dop: 1 };
#[derive(Clone, Copy)]
enum Case {
    FullEos,
    Cancel,
    Capacity,
}
struct JsonMembership {
    case: Case,
    intent: SqlIntentOwner,
}
pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    let mut scenarios: Vec<_> = [Case::FullEos, Case::Cancel, Case::Capacity]
        .into_iter()
        .map(|case| {
            Box::new(JsonMembership {
                case,
                intent: SqlIntentOwner::default(),
            }) as Box<dyn Scenario>
        })
        .collect();
    scenarios.push(Box::new(relational::JsonRelationalKeys::default()));
    scenarios
}
fn selected_sql(case: Case) -> String {
    let (session, rhs) = match case {
        Case::Capacity => (
            format!("WITH SESSION query_max_memory_per_node = '{CAPACITY_BYTES}B' "),
            "big_rhs",
        ),
        _ => (String::new(), "rhs"),
    };
    format!(
        "{session}SELECT p.id, json_parse(p.txt) IN (SELECT json_parse(txt) FROM {CATALOG}.{DATABASE}.{rhs}) AS present FROM {CATALOG}.{DATABASE}.probe p ORDER BY p.id"
    )
}
impl Scenario for JsonMembership {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("json")
    }

    fn name(&self) -> &'static str {
        match self.case {
            Case::FullEos => "query-lifecycle/json-membership-full-eos",
            Case::Cancel => "query-lifecycle/json-membership-cancel",
            Case::Capacity => "query-lifecycle/json-membership-capacity",
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration = super::declarations::for_module("query_lifecycle", self.name(), true);
        declaration.impact.paths.extend(
            [
                "novarocks/execution/kernel/**",
                "novarocks/sql/planner/**",
                "novarocks/sql/testkit/**",
                "novarocks/types/**",
                "novarocks/execution/local-compiler/**",
                "novarocks/execution/local-program/**",
                "novarocks/execution/physical-plan/**",
                "novarocks/execution/plan-codec/**",
                "novarocks/failpoint/**",
                "novarocks/scalar/functions/src/inlist*.rs",
                "novarocks/scalar/functions/src/json_canonical*.rs",
                "novarocks/scalar/functions/src/builtin/json_canonical*.rs",
                "novarocks/scalar/functions/src/json_value.rs",
                "novarocks/scalar/functions/src/json_value/**",
                "novarocks/scalar/functions/src/builtin/parse_json_owner.rs",
                "novarocks/scalar/json-value-format/**",
                "tests/system-test-runner/src/scenarios/json_membership.rs",
                "tests/system-test-runner/src/scenarios/writer_statement_actor.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        declaration.basis = Some(
            "Fresh FE+3BE and private managed-runtime Hadoop Iceberg files. Fixed integer-key/object-order oracle; exact statement/Task build hold and scheduler WaitFact observations; original joined SQL actor, same-session error reentry and resource convergence. Explicit relevant-change coverage; no external shared fixture.",
        );
        declaration
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let held = !matches!(self.case, Case::Capacity);
        let spec = StatementSpec {
            sql: selected_sql(self.case),
            faults: if held {
                (0..cluster_size).map(|index| (index, HOLD)).collect()
            } else {
                vec![]
            },
            observations: (0..cluster_size)
                .flat_map(|index| {
                    [
                        (index, novarocks_failpoint::observation_marker::ObservationAction::TaskProtocol.as_str(), None),
                        (index, novarocks_failpoint::observation_marker::ObservationAction::ExchangeSnapshot.as_str(), None),
                    ]
                })
                .collect(),
        };
        let plan = if held {
            self.intent
                .freeze_mark_join_build(vec![spec], 0, cluster_size, deadline)?
        } else {
            self.intent
                .freeze(vec![spec], &[], cluster_size, deadline)?
        };
        Ok(Some(plan))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == 3,
            "JSON membership requires 1FE+3BE"
        );
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "json-mark")?;
        create_catalog(&mut control, CATALOG, &warehouse)?;
        control.execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))?;
        control.execute(format!(
            "CREATE TABLE {CATALOG}.{DATABASE}.probe (id BIGINT, txt VARCHAR)"
        ))?;
        control.execute(format!(
            "CREATE TABLE {CATALOG}.{DATABASE}.rhs (txt VARCHAR)"
        ))?;
        for low in [1, 1025, 2049] {
            let high = low + 1023;
            control.execute(format!("INSERT INTO {CATALOG}.{DATABASE}.probe SELECT sequential_number, CASE WHEN sequential_number % 17=0 THEN NULL ELSE CONCAT('{{\"a\":',CAST(sequential_number % 13 AS VARCHAR),',\"b\":1}}') END FROM TABLE(sequence({low},{high}))"))?;
        }
        for (low, high) in [(0, 4), (5, 8)] {
            control.execute(format!("INSERT INTO {CATALOG}.{DATABASE}.rhs SELECT CONCAT('{{\"b\":1,\"a\":',CAST(sequential_number AS VARCHAR),'}}') FROM TABLE(sequence({low},{high}))"))?;
        }
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.rhs VALUES ROW(NULL), ROW('{{\"b\":1,\"a\":0}}')"
        ))?;
        if matches!(self.case, Case::Capacity) {
            seed_capacity(context, &mut control)?;
        }
        let baseline = resource_snapshot(context)?;
        let selected = self.intent.take(0)?;
        let rows = Arc::new(Mutex::new(None));
        let actor = WriterActor::start_read(
            context,
            &selected.sql,
            selected.clone(),
            rows.clone(),
            matches!(self.case, Case::Capacity).then_some(CAPACITY_SETTINGS),
        )?;
        let mut ended = std::collections::BTreeSet::new();
        let mut capacity_execution = None;
        let primary = (|| -> Result<std::result::Result<StatementResult, StatementFailure>> {
            let mut parked = None;
            if !matches!(self.case, Case::Capacity) {
                parked = Some(await_held_probe(context, &selected, &actor)?);
                if matches!(self.case, Case::Cancel) {
                    actor.cancel(context.deadline())?;
                } else {
                    end_hold(context, &selected, &mut ended)?;
                }
            }
            let result = actor
                .done
                .recv_timeout(context.remaining("await JSON membership result")?)
                .context("JSON membership actor did not terminate")?;
            let deadline = context.deadline();
            let snapshot = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    actor.observation(),
                    matches!(self.case, Case::FullEos),
                    deadline,
                )?;
            match self.case {
                Case::FullEos => {
                    ensure!(result.is_ok(), "JSON mark query failed: {result:?}");
                    let parked = parked
                        .as_ref()
                        .context("mark probe park was not retained")?;
                    ensure!(
                        parked.has_wake(&context.handle().be_log_contents(parked.backend)?),
                        "published build did not wake its original probe driver/block epoch"
                    );
                    let actual = rows
                        .lock()
                        .map_err(|_| anyhow::anyhow!("JSON rows owner poisoned"))?
                        .take()
                        .context("successful JSON query has no rows")?;
                    ensure!(
                        actual.query_id == actor.client_query_id
                            && result.as_ref().is_ok_and(|original| original == &actual),
                        "JSON result handoff differs from its original completed response"
                    );
                    require_membership_result(&actual, "full EOS")?;
                }
                Case::Cancel => {
                    let failure = result.as_ref().err().context(
                        "DELETE must interrupt the original JSON query with a public SQL error",
                    )?;
                    let error = sql::expect_error(failure, 3, "USER_CANCELED")?;
                    ensure!(
                        error.error_type == "USER_ERROR",
                        "original JSON cancellation changed typed identity: {error:?}"
                    );
                }
                Case::Capacity => {
                    let failure = result
                        .as_ref()
                        .err()
                        .context("capacity query must fail publicly")?;
                    let error = sql::expect_error(failure, 131079, "EXCEEDED_LOCAL_MEMORY_LIMIT")?;
                    super::execution_failure::assert_node_query_memory_error(error)?;
                    let fact = snapshot
                        .failure_fact
                        .context("capacity query has no original failure fact")?;
                    context.action(format!(
                        "original capacity failure fact={fact:?} site={:?}",
                        snapshot.failure_site
                    ));
                    super::execution_failure::assert_node_query_memory_fact(fact, CAPACITY_BYTES)?;
                    let Some(novarocks_cluster_harness::QueryLifecycleFailureSite::Task {
                        identity,
                        ..
                    }) = &snapshot.failure_site
                    else {
                        bail!("capacity refusal lacks its original Task");
                    };
                    ensure!(
                        matches!(
                            snapshot.failure_site,
                            Some(novarocks_cluster_harness::QueryLifecycleFailureSite::Task {
                                phase: novarocks_execution_contract::TaskFailurePhase::Execution,
                                ..
                            })
                        ),
                        "refusal must originate in actual Task execution: {:?}",
                        snapshot.failure_site
                    );
                    capacity_execution = Some(identity.query_execution_id());
                }
            }
            Ok(result)
        })();
        let cleanup = if matches!(self.case, Case::Capacity) {
            Ok(())
        } else {
            end_hold(context, &selected, &mut ended)
        };
        let outcome = actor.settle(context, retain_write_result(primary, cleanup))?;
        if matches!(self.case, Case::FullEos) {
            outcome?;
        }
        await_resource_convergence(context, &baseline)?;
        if let Some(execution) = capacity_execution {
            assert_retained_query_work(context, execution)?;
        }
        // Empty RHS still preserves every outer occurrence, including SQL NULL.
        let empty_result = control.execute(format!("SELECT COUNT(*) FROM (SELECT id,json_parse(txt) IN (SELECT json_parse(txt) FROM {CATALOG}.{DATABASE}.rhs WHERE FALSE) AS m FROM {CATALOG}.{DATABASE}.probe) q WHERE m=FALSE"))?;
        require_result_types(&empty_result, &["bigint"])?;
        let empty = sql::integer_column(&empty_result)?;
        ensure!(
            empty == vec![PROBES],
            "empty RHS must yield FALSE for every probe"
        );
        for table in ["probe", "rhs"] {
            control.execute(format!("DROP TABLE {CATALOG}.{DATABASE}.{table}"))?;
        }
        if matches!(self.case, Case::Capacity) {
            control.execute(format!("DROP TABLE {CATALOG}.{DATABASE}.big_rhs"))?;
        }
        control.execute(format!("DROP SCHEMA {CATALOG}.{DATABASE}"))?;
        control.execute(format!("DROP CATALOG {CATALOG}"))?;
        Ok(())
    }
}
fn end_hold(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    ended: &mut std::collections::BTreeSet<usize>,
) -> Result<()> {
    let mut outcome = Ok(());
    for &(index, kind) in &selected.faults {
        if ended.contains(&index) {
            continue;
        }
        let result =
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, kind, &selected.token);
        if result.is_ok() {
            ended.insert(index);
        }
        outcome = super::writer_statement_actor::combine(outcome, result);
    }
    outcome
}
struct ProbePark {
    backend: usize,
    task: String,
    driver: u64,
    epoch: u64,
}
impl ProbePark {
    fn has_wake(&self, log: &str) -> bool {
        log.lines().any(|line| {
            line.contains(
                format!(
                    "{} event=driver_wake",
                    novarocks_failpoint::observation_marker::WRITER_DIAGNOSTIC
                )
                .as_str(),
            ) && line.contains(&self.task)
                && scalar(line, "driver_id").ok() == Some(self.driver)
                && scalar(line, "block_epoch").ok() == Some(self.epoch)
        })
    }
}
fn scalar(line: &str, name: &str) -> Result<u64> {
    field(line, name)?
        .parse()
        .with_context(|| format!("invalid original scheduler observation {name}"))
}
fn field<'a>(line: &'a str, name: &str) -> Result<&'a str> {
    line.split_once(&format!("{name}="))
        .and_then(|(_, value)| value.split_whitespace().next())
        .with_context(|| format!("original observation lacks {name}"))
}
fn assert_retained_query_work(
    context: &mut ScenarioContext,
    execution: novarocks_types::identity::QueryExecutionId,
) -> Result<()> {
    // Each BE has its own Work account. A producer can reach its limit while
    // a participant on another BE retains the mark build.
    let task_prefix = format!("{}/", execution.query_id());
    let mut retained_work_observed = false;
    for index in 0..context.handle().be_count() {
        let mut work_identity = None;
        let log = context.handle().be_log_contents(index)?;
        for line in log.lines().filter(|line| {
            line.contains(
                format!(
                    "{} event=join_build_keys_retained",
                    novarocks_failpoint::observation_marker::WRITER_DIAGNOSTIC
                )
                .as_str(),
            )
        }) {
            let task = field(line, "task")?;
            if !task.starts_with(&task_prefix)
                || scalar(line, "attempt")? != execution.attempt_id().get()
            {
                continue;
            }
            let account = scalar(line, "work_account")?;
            let work_limit = scalar(line, "work_limit")?;
            let node_query_limit = scalar(line, "node_query_limit")?;
            let input_slots = scalar(line, "input_slots")?;
            ensure!(
                account > 0
                    && work_limit > 0
                    && work_identity.is_none_or(|original| original == (account, work_limit))
                    && node_query_limit == CAPACITY_BYTES
                    && input_slots == u64::from(CAPACITY_SETTINGS.pipeline_dop),
                "retained build did not identify the original Work and node query limit on BE[{index}]: {line}"
            );
            ensure!(
                scalar(line, "retained_rows")? > 0,
                "retained build witness lacks actual key rows"
            );
            work_identity = Some((account, work_limit));
            context.action(format!(
                "original retained-key witness on BE[{index}]: {line}"
            ));
        }
        retained_work_observed |= work_identity.is_some();
    }
    ensure!(
        retained_work_observed,
        "original query attempt lacks actual retained mark build keys"
    );
    Ok(())
}
fn await_held_probe(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    actor: &WriterActor,
) -> Result<ProbePark> {
    loop {
        context.remaining("observe exact mark build and probe park")?;
        for &(index, kind) in &selected.faults {
            let Some(task) = context.handle().selected_query_lifecycle_fault_task(
                index,
                kind,
                &selected.token,
            )?
            else {
                continue;
            };
            let identity = novarocks_execution_contract::TaskIdentity::new(
                task.statement.execution()?,
                novarocks_types::StageId::new(task.stage_id)?,
                novarocks_types::TaskId::new(task.task_id)?,
                task.statement.process()?,
            );
            let task_field = format!("task={identity}");
            let log = context.handle().be_log_contents(index)?;
            for line in log.lines().filter(|line| {
                line.contains(
                    format!(
                        "{} event=driver_park",
                        novarocks_failpoint::observation_marker::WRITER_DIAGNOSTIC
                    )
                    .as_str(),
                ) && line.contains(&task_field)
                    && line.contains("mark_probe_dependency=true")
            }) {
                let parked = ProbePark {
                    backend: index,
                    task: task_field.clone(),
                    driver: scalar(line, "driver_id")?,
                    epoch: scalar(line, "block_epoch")?,
                };
                if parked.has_wake(&log) {
                    continue;
                }
                context.action(format!("observed original Task {identity}: build reached sole publication after complete build EOS and mark probe parked on actual Dependency WaitFact"));
                return Ok(parked);
            }
        }
        // An original SQL terminal wakes this wait immediately. A sampling
        // timeout only rechecks original facts; it never proves a phase.
        match actor.done.recv_timeout(
            context
                .remaining("observe mark probe dependency")?
                .min(Duration::from_millis(20)),
        ) {
            Ok(result) => {
                // Compilation can fail before an attempt exists. Its terminal
                // cannot authorize waiting for an attempt-only observation.
                bail!("held mark query became terminal before probe parked: {result:?}");
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                bail!("held SQL actor exited before publishing its terminal")
            }
        }
    }
}
fn seed_capacity(context: &mut ScenarioContext, control: &mut SqlSession) -> Result<()> {
    control.execute(format!(
        "CREATE TABLE {CATALOG}.{DATABASE}.big_rhs (txt VARCHAR)"
    ))?;
    // Use many small JSON objects to exercise the budget for retained RHS keys.
    // Each independent INSERT has at most 2MiB of padded payload before object fields.
    let seed_rows = 2 * 1024 * 1024 / BIG_TEXT;
    let key_prefix = r#"{"key":"#;
    let text_prefix = r#","large":""#;
    let object_suffix = r#""}"#;
    for low in (1..=BIG_ROWS).step_by(seed_rows as usize) {
        let high = (low + seed_rows - 1).min(BIG_ROWS);
        control.execute(format!("INSERT INTO {CATALOG}.{DATABASE}.big_rhs SELECT CONCAT('{key_prefix}',CAST(sequential_number AS VARCHAR),'{text_prefix}',rpad('', {BIG_TEXT}, 'x'),'{object_suffix}') FROM TABLE(sequence({low},{high}))"))?;
    }
    context.action("bounded large RHS fixture written");
    CAPACITY_SETTINGS.apply(control)?;
    context.action(
        "applied original novarocks_pipeline_dop=1 session property; batch size remains default",
    );
    // Count the parsed JSON values and sum the original compact payload lengths
    // separately. The snapshot, pipeline settings and budget match the target.
    let produced = control.execute(format!(
        "WITH SESSION query_max_memory_per_node = '{CAPACITY_BYTES}B' SELECT COUNT(*), COUNT(json_parse(txt)), SUM(LENGTH(txt)) FROM {CATALOG}.{DATABASE}.big_rhs"))?;
    require_result_types(&produced, &["bigint", "bigint", "bigint"])?;
    // Each source key is distinct, so the canonical set cannot collapse it.
    let object_overhead = (key_prefix.len() + text_prefix.len() + object_suffix.len()) as i64;
    let expected_length = BIG_ROWS * (BIG_TEXT + object_overhead) + decimal_digit_total(BIG_ROWS);
    ensure!(
        produced.rows
            == vec![vec![
                TrinoValue::Integer(BIG_ROWS),
                TrinoValue::Integer(BIG_ROWS),
                TrinoValue::Integer(expected_length),
            ]],
        "same-budget complete original JSON producer control failed: {produced:?}"
    );
    context.action(
        "same-budget complete JSON producer control passed source count, parsed count and payload length",
    );
    context.action("begin same-budget small mark control");
    let small = control.execute(selected_sql(Case::FullEos).replacen(
        "SELECT ",
        &format!("WITH SESSION query_max_memory_per_node = '{CAPACITY_BYTES}B' SELECT "),
        1,
    ))?;
    require_membership_result(&small, "same-budget small RHS")?;
    context.action("complete large fixture read; small mark build passed the target budget");
    Ok(())
}

fn require_result_types(result: &StatementResult, types: &[&str]) -> Result<()> {
    ensure!(
        result.is_result_set() && result.columns.len() == types.len(),
        "expected a result set with {} columns: {result:?}",
        types.len()
    );
    for (column, expected) in result.columns.iter().zip(types) {
        let arguments: &[TypeArgument] = match *expected {
            "varchar" => &[TypeArgument::Long(2_147_483_647)],
            _ => &[],
        };
        ensure!(
            column.type_name == *expected
                && column.type_signature.raw_type == *expected
                && column.type_signature.arguments == arguments,
            "expected {expected} result column, got {column:?}"
        );
    }
    Ok(())
}

fn require_membership_result(result: &StatementResult, phase: &str) -> Result<()> {
    require_result_types(result, &["bigint", "boolean"])?;
    ensure!(
        result.columns[0].name == "id" && result.columns[1].name == "present",
        "{phase} changed the signed result names: {:?}",
        result.columns
    );
    ensure!(
        result.rows.len() == PROBES as usize,
        "{phase} mark join changed outer row multiplicity"
    );
    for (ordinal, row) in result.rows.iter().enumerate() {
        let (id, present) = match row.as_slice() {
            [TrinoValue::Integer(id), TrinoValue::Boolean(present)] => (*id, Some(*present)),
            [TrinoValue::Integer(id), TrinoValue::Null] => (*id, None),
            _ => bail!("{phase} expected non-null bigint id and nullable boolean: {row:?}"),
        };
        let expected = if id % 17 == 0 || id % 13 > 8 {
            None
        } else {
            Some(true)
        };
        ensure!(
            id == ordinal as i64 + 1 && present == expected,
            "{phase} id={id} actual={present:?} expected={expected:?}"
        );
    }
    Ok(())
}

// Independent integer arithmetic for keys 1..=rows; does not parse query output.
fn decimal_digit_total(rows: i64) -> i64 {
    let mut total = 0;
    let mut low = 1;
    let mut digits = 1;
    while low <= rows {
        let high = (low * 10 - 1).min(rows);
        total += (high - low + 1) * digits;
        low *= 10;
        digits += 1;
    }
    total
}
