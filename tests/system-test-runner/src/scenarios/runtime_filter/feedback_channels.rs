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

use super::*;
use crate::scenario::definition_input;
use crate::scenarios::{query_concurrency::statement_work::Hold, trino_protocol::marker_value};
use novarocks_observation_markers as markers;
use novarocks_test_functional_catalog::InputKind;

pub(super) fn declare(declaration: &mut ScenarioDeclaration) {
    declaration
        .owned_inputs
        .push(definition_input(file!(), InputKind::Member));
    declaration.owned_inputs.push(definition_input(
        "src/scenarios/query_concurrency/statement_work.rs",
        InputKind::Container,
    ));
}

fn query() -> String {
    let tables = pruning_tables();
    let db = format!("{}.{}", tables.catalog, tables.database);
    format!(
        "SELECT CAST(p.id AS BIGINT) FROM {db}.probe p JOIN {db}.build b ON p.k = b.k JOIN {db}.detail d ON p.id = d.id WHERE b.flag = 'Y' AND d.flag = 'Y' ORDER BY p.id"
    )
}

pub(super) fn spec() -> StatementSpec {
    StatementSpec {
        sql: query(),
        faults: vec![],
        observations: (0..REQUIRED_BACKENDS)
            .map(|index| {
                (
                    index,
                    markers::ObservationAction::ReaderMarker.as_str(),
                    None,
                )
            })
            .collect(),
    }
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    intent: &SqlIntentOwner,
) -> Result<()> {
    let tables = pruning_tables();
    let detail = format!("{}.{}.detail", tables.catalog, tables.database);
    let deadline = context.deadline();
    rf_execute(
        control,
        format!("CREATE TABLE {detail} (id INT NOT NULL, flag VARCHAR(8))"),
        deadline,
    )?;
    rf_execute(
        control,
        format!("INSERT INTO {detail} VALUES (3001,'Y'), (4000,'Y'), (4001,'Y'), (3500,'N')"),
        deadline,
    )?;
    let sql = query();
    let plan = text_rows(rf_execute(
        control,
        format!("EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {sql}"),
        deadline,
    )?)?
    .join("\n");
    ensure!(
        plan.matches("HASH JOIN (BROADCAST").count() == 2
            && plan.matches("producer binding").count() >= 2
            && plan.matches("consumer binding").count() >= 2,
        "missing two broadcast filters: {plan}"
    );
    context.action(format!("two broadcast joins: {plan}"));
    rf_execute(
        control,
        "SET SESSION enable_dynamic_filtering = false",
        deadline,
    )?;
    let baseline = integer_rows(rf_execute(control, &sql, deadline)?)?;
    ensure!(
        baseline == [3001, 4000],
        "unexpected unfiltered rows {baseline:?}"
    );
    for (index, controlled) in [false, true].into_iter().enumerate() {
        let selected = intent.take(index)?;
        let mut client = connect_control(context, "connect two-channel query")?;
        configure_broadcast_runtime_filter(&mut client, deadline)?;
        rf_execute(
            &mut client,
            "SET SESSION enable_dynamic_filtering = true",
            deadline,
        )?;
        // Longer than the hold below, so only the filters can end the wait.
        rf_execute(
            &mut client,
            format!(
                "SET SESSION {}.dynamic_filtering_wait_timeout = '20s'",
                tables.catalog
            ),
            deadline,
        )?;
        let resources = resource_snapshot(context)?;
        let before = context.handle().fe_log_contents()?;
        let (pending, observation) = arm_selected(context, &client, &selected, &sql)?;
        let result = (|| {
            let (ready, done, actor) =
                start_runtime_filter_query(client, pending, deadline, integer_rows)?;
            let phase = (|| {
                ready.recv_timeout(context.remaining("receive broadcast query id")?)?;
                if controlled {
                    let mut hold = Hold::entered(
                        context,
                        intent,
                        &selected,
                        novarocks_dev_controls::HOLD_FEEDBACK_READ,
                    )?;
                    // Outlast the default wait of the catalog. A scan that
                    // ignored the session property would have started.
                    let default_wait_over = Instant::now() + Duration::from_millis(1_500);
                    loop {
                        let log = context.handle().fe_log_contents()?;
                        let appended = log
                            .strip_prefix(&before)
                            .context("FE log changed during feedback hold")?;
                        let line = appended
                            .lines()
                            .find(|line| line.contains(markers::RF_FEEDBACK_SELECTED))
                            .context("held read lacks a selected publisher")?;
                        if check(
                            context,
                            appended,
                            marker_value(line, "execution_id=")?,
                            true,
                        )? && Instant::now() >= default_wait_over
                        {
                            break;
                        }
                        thread::sleep(
                            context
                                .remaining("await original channel feedback")?
                                .min(RESOURCE_POLL_INTERVAL),
                        );
                    }
                    hold.release(context)?;
                }
                let rows =
                    done.recv_timeout(context.remaining("complete two-channel query")?)??;
                ensure!(rows == baseline, "incorrect broadcast rows {rows:?}");
                Ok(())
            })();
            settle_query(actor, &done, phase)?;
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
            ensure!(
                terminal.worker_node_executions_converged && terminal.failure_fact.is_none(),
                "broadcast execution did not converge: {terminal:?}"
            );
            let execution = terminal
                .execution_id
                .as_deref()
                .context("missing selected execution")?;
            let log = context.handle().fe_log_contents()?;
            ensure!(
                check(context, &log, execution, false)?,
                "incomplete feedback after both joins for {execution}"
            );
            Ok(())
        })();
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        merge_cleanup(
            merge_cleanup(result, drain),
            context
                .handle()
                .await_query_execution_resource_convergence(&resources, deadline),
        )?;
    }
    cancel_held_read(context, intent)
}

fn cancel_held_read(context: &mut ScenarioContext, intent: &SqlIntentOwner) -> Result<()> {
    let selected = intent.take(2)?;
    let deadline = context.deadline();
    let mut client = connect_control(context, "connect cancellable feedback query")?;
    configure_broadcast_runtime_filter(&mut client, deadline)?;
    let resources = resource_snapshot(context)?;
    let (pending, observation) = arm_selected(context, &client, &selected, &selected.sql)?;
    let phase = (|| {
        let target = start_blocking_runtime_filter_query(client, pending, deadline)?;
        let result = (|| {
            let query = target
                .ready
                .recv_timeout(context.remaining("receive cancellable query id")?)?;
            let mut hold = Hold::entered(
                context,
                intent,
                &selected,
                novarocks_dev_controls::HOLD_FEEDBACK_READ,
            )?;
            target.thread.delete()?;
            hold.release(context)?;
            assert_cancelled_query(
                &target.done,
                context.remaining("cancel selected feedback read")?,
            )?;
            context.action(format!(
                "observed USER_CANCELED for {query} after DELETE during the original feedback read"
            ));
            Ok(())
        })();
        settle_query(target.thread, &target.done, result)
    })();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    merge_cleanup(
        merge_cleanup(phase, drain),
        context
            .handle()
            .await_query_execution_resource_convergence(&resources, deadline),
    )
}

fn scoped<'a>(log: &'a str, marker: &str, execution: &str) -> Vec<&'a str> {
    log.lines()
        .filter(|line| {
            line.contains(marker) && marker_value(line, "execution_id=").ok() == Some(execution)
        })
        .collect()
}

// The probe scan prunes by both columns, so its first wait covers both filters
// whether one Task or two report them.
fn check(context: &mut ScenarioContext, log: &str, execution: &str, held: bool) -> Result<bool> {
    let selected = scoped(log, markers::RF_FEEDBACK_SELECTED, execution);
    let admitted = scoped(log, markers::RF_FEEDBACK_ADMITTED, execution);
    let waits = scoped(log, markers::RF_SPLIT_INITIAL_WAIT_RESOLVED, execution);
    let mut tasks = BTreeSet::new();
    let mut channels = BTreeSet::new();
    let topology = context.handle().launched_worker_topology()?;
    let mut publications = Vec::new();
    for index in 0..REQUIRED_BACKENDS {
        let be = context.handle().be_log_contents(index)?;
        for line in scoped(&be, markers::TASK_DYNAMIC_FILTER_ADVERTISED, execution) {
            publications.push((index, line.to_owned()));
        }
    }
    for line in &selected {
        let worker = marker_value(line, "worker=")?;
        let stage = marker_value(line, "stage=")?;
        let task = marker_value(line, "task=")?;
        let channel = marker_value(line, "channel=")?;
        tasks.insert((worker, stage, task));
        ensure!(
            channels.insert(channel),
            "multiple publishers for channel {channel}"
        );
        if !publications.iter().any(|(index, entry)| {
            topology[*index].process_id.as_deref() == Some(worker)
                && marker_value(entry, "channel=").ok() == Some(channel)
                && marker_value(entry, "stage=").ok() == Some(stage)
                && marker_value(entry, "task=").ok() == Some(task)
        }) {
            return Ok(false);
        }
    }
    ensure!(
        channels.len() == 2 && publications.len() == 2,
        "unexpected feedback: {selected:?} {publications:?}"
    );
    let ended = waits
        .iter()
        .filter(|line| !line.contains("outcome=\"no_filter\""))
        .collect::<Vec<_>>();
    if held {
        let expected = tasks.len() - 1;
        if admitted.len() < expected {
            return Ok(false);
        }
        ensure!(
            admitted.len() == expected,
            "a held Task was admitted: {admitted:?}"
        );
        ensure!(
            ended.is_empty(),
            "a scan started without every filter: {ended:?}"
        );
    } else {
        let received = admitted
            .iter()
            .map(|line| marker_value(line, "channel="))
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(
            channels == received,
            "missing admitted channel: {admitted:?}"
        );
        ensure!(
            ended.len() == 1 && ended[0].contains("outcome=\"ready\""),
            "the probe scan did not end its wait with both filters: {waits:?}"
        );
    }
    context.action(format!("held={held} selected={selected:?} committed={publications:?} admitted={admitted:?} waits={waits:?}"));
    Ok(true)
}
