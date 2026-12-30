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

//! Bind the actual POST before its first GET. Keep the SQL actor alive while
//! the controlling thread reads independent role evidence and releases input.
use super::{
    DROP_ACK, DelayedS3Proxy, Duration, HOLD, KEEPER, Result, ScenarioContext, TARGET, Value,
    ensure, evidence, json, with_cleanup, write,
};
use crate::actors::sql::{SqlSession, StatementResult, TrinoValue};
use crate::scenarios::{
    connector::{
        appended_since, backend_log_snapshots, connector_control_plan::settle_statement_observation,
    },
    iceberg_delete_applicability::CATALOG,
    mv_uea7::require_preconfigured_catalog,
    sql_execution_controls::SelectedStatement,
};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::native_fault::{NativeFaultWindow, Requirement};
use std::{fs::File, io::Write, thread};

fn drain(proxy: &DelayedS3Proxy, output: &mut File) -> Result<()> {
    let events = proxy.take_event_log()?;
    let connections = proxy.take_connection_log()?;
    if events.is_empty() && connections.is_empty() {
        return Ok(());
    }
    let events=events.into_iter().map(|e|json!({"kind":format!("{:?}",e.kind),"request":e.request_id,"connection":e.connection_id,
        "ms":e.elapsed_millis,"method":e.method.as_str(),"object":e.object_id,"range":e.range,"bytes":e.bytes})).collect::<Vec<_>>();
    let connections=connections.into_iter().map(|e|json!({"kind":format!("{:?}",e.kind),"connection":e.connection_id,"ms":e.elapsed_millis})).collect::<Vec<_>>();
    serde_json::to_writer(
        &mut *output,
        &json!({"events":events,"connections":connections}),
    )?;
    writeln!(output)?;
    Ok(())
}

fn rows(result: StatementResult) -> Result<Vec<[i64; 3]>> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 3
            && result
                .columns
                .iter()
                .all(|c| c.type_signature.raw_type == "bigint"
                    && c.type_signature.arguments.is_empty()),
        "expected three Iceberg BIGINT fields"
    );
    let mut rows = result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Integer(a),
                TrinoValue::Integer(b),
                TrinoValue::Integer(c),
            ] => Ok([*a, *b, *c]),
            _ => anyhow::bail!("unexpected Iceberg large read row: {row:?}"),
        })
        .collect::<Result<Vec<_>>>()?;
    rows.sort_unstable();
    Ok(rows)
}

/// Ends the remaining actions on the chosen backends. One failure does not
/// leave the others armed.
fn end(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    live: &mut Vec<(usize, &'static str)>,
    chosen: impl Fn(usize) -> bool,
) -> Result<()> {
    let mut result = Ok(());
    for (index, kind) in live.extract_if(.., |(index, _)| chosen(*index)) {
        let ended =
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, kind, &selected.token);
        result = with_cleanup(result, ended);
    }
    result
}

pub(super) fn run(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    name: &str,
    case: &Value,
    proxy: &DelayedS3Proxy,
) -> Result<()> {
    let deadline = context.deadline();
    let root = context.scenario_root().to_path_buf();
    let mut previous = File::create(root.join(format!("{name}-before-ranges.jsonl")))?;
    drain(proxy, &mut previous)?;
    drop(previous);
    let mut events = File::create(root.join(format!("{name}-ranges.jsonl")))?;
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    require_preconfigured_catalog(&mut session, CATALOG, deadline)?;
    session.execute("SET SESSION task_concurrency = 4")?;
    let before = backend_log_snapshots(context)?;
    write(
        root.join(format!("{name}-input.json")),
        json!({"sql":selected.sql,"actions":selected.faults,"snapshot":case["snapshot_id"]}),
    )?;
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let mut live = selected.faults.clone();
    let mut held = Vec::new();
    let mut replay = (name == "replay").then(|| {
        NativeFaultWindow::new(
            DROP_ACK,
            &selected.token,
            [TARGET],
            Requirement::MatchedReplay,
        )
    });
    let mut succeeded = false;
    let primary = (|| -> Result<()> {
        let worker = match thread::Builder::new()
            .name(format!("iceberg-{name}"))
            .spawn(move || session.run_pending(pending))
        {
            Ok(worker) => worker,
            Err(error) => {
                return with_cleanup(
                    Err(error.into()),
                    cancel.delete(deadline).map_err(Into::into),
                );
            }
        };
        let tracking = (|| -> Result<()> {
            while !worker.is_finished() {
                drain(proxy, &mut events)?;
                if name == "affinity" && held.is_empty() {
                    if let Some((target, lines)) = evidence::overflow(context, &selected, case)? {
                        write(
                            root.join("affinity-held.json"),
                            json!({"target":target,"events":lines}),
                        )?;
                        end(context, &selected, &mut live, |_| true)?;
                        held.push(target);
                    }
                } else if name == "pressure" && held.is_empty() {
                    if let Some((targets, lines)) = evidence::stopped(context, &selected)? {
                        write(
                            root.join("pressure-held.json"),
                            json!({"bindings":targets,"before_release":lines}),
                        )?;
                        // Ending the exact original action is the independent release signal.
                        end(context, &selected, &mut live, |index| index == TARGET)?;
                        held = targets;
                    }
                } else if name == "pressure"
                    && !live.is_empty()
                    && let Some(resumed) = evidence::resumed(context, &selected, &held)?
                {
                    let others = live.iter().map(|(index, _)| *index).collect::<Vec<_>>();
                    write(
                        root.join("pressure-release.json"),
                        json!({"first":{"backend":TARGET,"observed":resumed},"second":others}),
                    )?;
                    end(context, &selected, &mut live, |_| true)?;
                } else if let Some(replay) = &mut replay
                    && live.contains(&(KEEPER, HOLD))
                    && replay.poll(context.handle())?
                    && context
                        .handle()
                        .selected_split_hold(KEEPER, &selected.token)?
                        .is_some()
                {
                    end(context, &selected, &mut live, |index| index == KEEPER)?;
                }
                thread::sleep(
                    context
                        .remaining("observe the original large read")?
                        .min(Duration::from_millis(25)),
                );
            }
            Ok(())
        })();
        let tracking = if tracking.is_err() {
            with_cleanup(tracking, cancel.delete(deadline).map_err(Into::into))
        } else {
            tracking
        };
        let result = worker
            .join()
            .map_err(|_| anyhow::anyhow!("Iceberg SQL actor panicked"))
            .and_then(|answer| answer.map_err(Into::into));
        succeeded = result.is_ok();
        let result = with_cleanup(result, tracking)?;
        if matches!(name, "pressure" | "affinity") {
            ensure!(
                !held.is_empty() && live.is_empty(),
                "query finished before the held queues stopped and the first one resumed"
            );
        }
        ensure!(
            name != "replay" || !live.contains(&(KEEPER, HOLD)),
            "query finished before the lost reply was replayed"
        );
        let actual = rows(result)?;
        let mut java: Vec<[i64; 3]> =
            serde_json::from_value(case["java_row_read"]["rows"].clone())?;
        java.sort_unstable();
        write(
            root.join(format!("{name}-rows.json")),
            json!({"actual":actual,"java":java}),
        )?;
        ensure!(
            actual == java,
            "large Iceberg row bag differs from the independent Java scan"
        );
        let after = backend_log_snapshots(context)?;
        let added = appended_since(&after, &before, name)?
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        evidence::verify(context, &selected, name, case, &added, &held)
    })();
    // Check the original replay even on a failed read, before retiring its
    // fault or draining the statement observation.
    let primary = if let Some(replay) = replay {
        let replay = replay.finish(context.handle()).and_then(|hits| {
            context
                .handle()
                .verify_statement_execution(&observation, &hits, deadline)
        });
        with_cleanup(primary, replay)
    } else {
        primary
    };
    let release = end(context, &selected, &mut live, |_| true);
    let settled = settle_statement_observation(context, &observation, succeeded, deadline);
    let drained = drain(proxy, &mut events);
    let record = write(
        root.join(format!("{name}-cleanup.json")),
        json!({"action_ended":release.is_ok(),"statement_settled":settled.is_ok(),
        "proxy_drained":drained.is_ok(),"overflow":proxy.snapshot().event_overflow}),
    );
    with_cleanup(
        primary,
        with_cleanup(
            release,
            with_cleanup(settled, with_cleanup(drained, record)),
        ),
    )
}
