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

//! A single join and a hand-written answer. Release only the actual
//! producers of this statement, before local adoption or remote dispatch.
use super::*;
use crate::scenario::definition_input;
use crate::scenarios::trino_protocol::marker_value;
use novarocks_observation_markers as markers;
use novarocks_test_functional_catalog::InputKind;

pub(super) fn declare(declaration: &mut ScenarioDeclaration) {
    declaration
        .owned_inputs
        .push(definition_input(file!(), InputKind::Container));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Range,
    All,
    Unavailable,
    ExactFirst,
    Loss,
    FailedTask,
    Replay,
}
const CASES: [Case; 6] = [
    Case::Range,
    Case::All,
    Case::Unavailable,
    Case::ExactFirst,
    Case::Loss,
    Case::FailedTask,
];
impl Case {
    fn broadcast(self) -> bool {
        matches!(
            self,
            Self::Range | Self::All | Self::Unavailable | Self::ExactFirst
        )
    }
    fn action(self) -> &'static str {
        match self {
            Self::Range => "membership-range",
            Self::All => "membership-all",
            Self::Unavailable | Self::FailedTask => "membership-unavailable",
            Self::Loss => "membership-loss",
            Self::ExactFirst | Self::Replay => "membership-hold",
        }
    }
    fn db(self) -> String {
        let tables = if self == Self::Replay {
            runtime_filter_tables("retry")
        } else {
            pruning_tables()
        };
        format!("{}.{}", tables.catalog, tables.database)
    }
    fn spec(self) -> StatementSpec {
        let db = self.db();
        let mut faults = (0..REQUIRED_BACKENDS)
            .map(|i| (i, self.action()))
            .collect::<Vec<_>>();
        if self == Self::Replay {
            faults.extend((0..REQUIRED_BACKENDS).map(|i| (i, ACK_DROP_RENDEZVOUS_FAULT_KIND)));
        }
        StatementSpec {
            sql: format!(
                "SELECT CAST(p.k AS BIGINT) FROM {db}.probe_keys p JOIN {db}.build_keys b ON p.k = b.k WHERE b.flag = 'Y' ORDER BY p.k"
            ),
            faults,
            observations: final_node_execution::observe_tasks(),
        }
    }
}
pub(super) fn specs() -> Vec<StatementSpec> {
    CASES.into_iter().map(Case::spec).collect()
}
pub(super) fn retry_spec() -> StatementSpec {
    Case::Replay.spec()
}

fn prepare(context: &mut ScenarioContext, control: &mut SqlSession, case: Case) -> Result<()> {
    let db = case.db();
    let deadline = context.deadline();
    rf_execute(
        control,
        format!("CREATE TABLE {db}.build_keys (k INT, flag VARCHAR(8))"),
        deadline,
    )?;
    rf_execute(
        control,
        format!("CREATE TABLE {db}.probe_keys (k INT)"),
        deadline,
    )?;
    rf_execute(
        control,
        format!(
            "INSERT INTO {db}.build_keys SELECT sequential_number,'Y' FROM TABLE(sequence(1,229))"
        ),
        deadline,
    )?;
    rf_execute(
        control,
        format!("INSERT INTO {db}.build_keys VALUES (500,'Y')"),
        deadline,
    )?;
    // Each file includes at least one match. File-level pruning cannot
    // explain any reduction. Every additional row has the same absent key.
    for (i, key) in [1, 229, 229, 500].into_iter().enumerate() {
        rf_execute(
            control,
            format!(
                "INSERT INTO {db}.probe_keys SELECT CASE WHEN sequential_number=1 THEN {key} ELSE 230 END FROM TABLE(sequence(1,{}))",
                1001 + i
            ),
            deadline,
        )?;
    }
    rf_execute(
        control,
        "SET SESSION enable_dynamic_filtering = false",
        deadline,
    )?;
    ensure!(
        integer_rows(rf_execute(control, case.spec().sql, deadline)?)? == [1, 229, 229, 500],
        "unexpected RF-off answer"
    );
    Ok(())
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    intent: &SqlIntentOwner,
) -> Result<()> {
    prepare(context, control, Case::Range)?;
    for (index, case) in CASES.into_iter().enumerate() {
        run(context, &intent.take(3 + index)?, case)?;
    }
    Ok(())
}
pub(super) fn verify_retry(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    selected: &SelectedStatement,
) -> Result<()> {
    prepare(context, control, Case::Replay)?;
    run(context, selected, Case::Replay)
}

#[derive(Debug)]
pub(super) struct Held {
    pub(super) index: usize,
    pub(super) execution: String,
    pub(super) channel: u32,
    source: u32,
    publisher: bool,
    tail: bool,
}
pub(super) fn held(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    action: &'static str,
) -> Result<Vec<Held>> {
    let mut found = Vec::new();
    for index in 0..REQUIRED_BACKENDS {
        // ManagedProcess concatenates independently growing stdout and
        // stderr snapshots. Identify the query from its original grant.
        let evidence = context
            .handle()
            .native_fault_evidence(index, action, &selected.token)?;
        if !evidence.hit {
            continue;
        }
        let binding = evidence.binding.context("missing handoff binding")?;
        let id = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = context.handle().be_log_contents(index)?;
        for line in log.lines().filter(|l| {
            l.contains(markers::RF_MEMBERSHIP_HELD)
                && marker_value(l, "execution_id=").ok() == Some(id.as_str())
        }) {
            ensure!(
                marker_value(line, "action=")? == action,
                "unexpected handoff {line}"
            );
            found.push(Held {
                index,
                execution: marker_value(line, "execution_id=")?.into(),
                channel: marker_value(line, "channel=")?.parse()?,
                source: marker_value(line, "participant=")?.parse()?,
                publisher: marker_value(line, "publisher=")?.parse()?,
                tail: marker_value(line, "maximum=")? == "500",
            });
        }
    }
    Ok(found)
}

fn release(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    index: usize,
    case: Case,
    released: &mut BTreeSet<usize>,
) -> Result<()> {
    if !released.contains(&index) {
        context.handle().end_selected_query_lifecycle_fault(
            index,
            case.action(),
            &selected.token,
        )?;
        released.insert(index);
    }
    Ok(())
}

fn active(context: &mut ScenarioContext, done: &mpsc::Receiver<Result<Vec<i64>>>) -> Result<()> {
    match done.try_recv() {
        Ok(outcome) => bail!("query ended before handoff: {outcome:?}"),
        Err(mpsc::TryRecvError::Disconnected) => bail!("query actor disconnected"),
        Err(mpsc::TryRecvError::Empty) => {}
    }
    thread::yield_now();
    context.remaining("observe held membership")?;
    Ok(())
}

fn admitted(context: &mut ScenarioContext, target: &Held) -> Result<bool> {
    let log = context.handle().fe_log_contents()?;
    Ok(log.lines().any(|l| {
        l.contains(markers::RF_FEEDBACK_ADMITTED)
            && marker_value(l, "execution_id=").ok() == Some(target.execution.as_str())
            && marker_value(l, "channel=")
                .ok()
                .and_then(|n| n.parse::<u32>().ok())
                == Some(target.channel)
    }))
}

fn run(context: &mut ScenarioContext, selected: &SelectedStatement, case: Case) -> Result<()> {
    let deadline = context.deadline();
    let mut client = connect_control(context, "connect held Task membership")?;
    if case.broadcast() {
        configure_broadcast_runtime_filter(&mut client, deadline)?;
    } else {
        configure_partitioned_runtime_filter(&mut client, deadline)?;
    }
    rf_execute(
        &mut client,
        "SET SESSION enable_dynamic_filtering = true",
        deadline,
    )?;
    if case == Case::ExactFirst {
        // Longer than the hold, so the probe scan starts only after the
        // designated copy, which is released last.
        rf_execute(
            &mut client,
            format!(
                "SET SESSION {}.dynamic_filtering_wait_timeout = '60s'",
                pruning_tables().catalog
            ),
            deadline,
        )?;
    }
    let sql = &selected.sql;
    let plan = text_rows(rf_execute(
        &mut client,
        format!("EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {sql}"),
        deadline,
    )?)?
    .join("\n");
    let distribution = if case.broadcast() {
        "BROADCAST"
    } else {
        "PARTITIONED"
    };
    ensure!(
        plan.contains(&format!("HASH JOIN ({distribution}"))
            && plan.contains("producer binding")
            && plan.contains("consumer binding"),
        "missing controlled join: {plan}"
    );
    context.action(format!("{case:?} plan {plan}"));
    let baseline = resource_snapshot(context)?;
    let (pending, observation) = arm_selected(context, &client, selected, sql)?;
    let window = NativeFaultWindow::new(
        case.action(),
        &selected.token,
        0..REQUIRED_BACKENDS,
        Requirement::Hit,
    );
    let mut ack = NativeFaultWindow::new(
        ACK_DROP_RENDEZVOUS_FAULT_KIND,
        &selected.token,
        0..REQUIRED_BACKENDS,
        Requirement::MatchedReplay,
    );
    let phase = (|| {
        let (ready, done, actor) =
            start_runtime_filter_query(client, pending, deadline, integer_rows)?;
        let mut released = BTreeSet::new();
        let phase = (|| {
            ready.recv_timeout(context.remaining("receive membership query id")?)?;
            let producers = loop {
                let states = held(context, selected, case.action())?;
                if states.len() >= if case.broadcast() { 3 } else { 2 } {
                    break states;
                }
                active(context, &done)?;
            };
            context.action(format!("{case:?} held {producers:?}"));
            // The harness retires a grant when it is released. Capture
            // the original binding while all producers are still parked.
            let handoffs = window.finish(context.handle())?;
            ensure!(
                handoffs.len() == producers.len(),
                "handoff count differs from the selected grants"
            );
            let first = &producers[0];
            ensure!(
                producers
                    .iter()
                    .all(|p| p.execution == first.execution && p.channel == first.channel),
                "mixed handoffs"
            );
            let publisher_index = producers.iter().find(|p| p.publisher).map(|p| p.index);
            let (sender, receiver) = if case.broadcast() {
                let publisher = producers
                    .iter()
                    .find(|p| p.publisher)
                    .context("missing designated publisher")?;
                let replicas = producers
                    .iter()
                    .filter(|p| !p.publisher)
                    .collect::<Vec<_>>();
                ensure!(
                    replicas.len() == 2 && producers.iter().all(|p| p.tail),
                    "incomplete broadcast replicas"
                );
                let sender = if case == Case::ExactFirst {
                    replicas[0]
                } else {
                    release(context, selected, publisher.index, case, &mut released)?;
                    while !admitted(context, publisher)? {
                        active(context, &done)?;
                    }
                    replicas[0]
                };
                let receiver = replicas[1];
                release(context, selected, sender.index, case, &mut released)?;
                loop {
                    let log = context.handle().be_log_contents(receiver.index)?;
                    if let Some(line) = log.lines().find(|line| {
                        line.contains(markers::RF_MEMBERSHIP_RECEIVED)
                            && marker_value(line, "execution_id=").ok()
                                == Some(first.execution.as_str())
                    }) {
                        ensure!(
                            marker_value(line, "source=")?.parse::<u32>()? == sender.source
                                && marker_value(line, "channel=")?.parse::<u32>()? == first.channel
                                && line.contains("Artifact"),
                            "wrong first delivery: {line}"
                        );
                        context.action(format!("{case:?} first remote delivery {line}"));
                        break;
                    }
                    active(context, &done)?;
                }
                (sender, Some(receiver.index))
            } else {
                let tail = producers
                    .iter()
                    .find(|p| p.tail)
                    .context("500 was not assigned to a remote Task")?;
                let sender = producers
                    .iter()
                    .find(|p| !p.tail)
                    .context("missing other remote Task")?;
                release(context, selected, sender.index, case, &mut released)?;
                if case == Case::Replay {
                    await_ack_drop_while_query_active(context, &mut ack, &baseline, true, &done)?;
                }
                ensure!(
                    !admitted(context, tail)?,
                    "published before the original tail arrived"
                );
                (sender, None)
            };
            for producer in &producers {
                release(context, selected, producer.index, case, &mut released)?;
            }
            let rows = done.recv_timeout(context.remaining("complete held membership")?)??;
            ensure!(
                rows == [1, 229, 229, 500],
                "incorrect controlled result {rows:?}"
            );
            Ok((
                first.execution.clone(),
                first.channel,
                sender.index,
                receiver,
                handoffs,
                publisher_index,
            ))
        })();
        let mut cleanup = Ok(());
        for i in 0..REQUIRED_BACKENDS {
            cleanup = merge_cleanup(cleanup, release(context, selected, i, case, &mut released));
        }
        let (execution, channel, sender, receiver, handoffs, publisher_index) =
            settle_query(actor, &done, merge_cleanup(phase, cleanup))?;
        let snapshot = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            snapshot.execution_id.as_deref() == Some(execution.as_str())
                && snapshot.worker_node_executions_converged
                && snapshot.failure_fact.is_none(),
            "execution did not converge: {snapshot:?}"
        );
        let (participants, _) = available_rollup(&snapshot)?;
        assert_complete_nonduplicated_rollup(participants)?;
        context
            .handle()
            .verify_statement_execution(&observation, &handoffs, deadline)?;
        let details = |index| {
            handoffs
                .iter()
                .find(|h| h.backend_index == index)
                .and_then(|h| {
                    participants
                        .iter()
                        .find(|p| p.participant.process_id == h.worker_process_id)
                })
                .and_then(available_details)
                .context("handoff not tied to terminal Worker")
        };
        if let Some(index) = receiver {
            let publisher = publisher_index.context("missing designated publisher")?;
            let process = &handoffs
                .iter()
                .find(|hit| hit.backend_index == publisher)
                .context("publisher never reached handoff")?
                .worker_process_id;
            let log = context.handle().fe_log_contents()?;
            let mut actual = log.lines().filter(|line| {
                line.contains(markers::RF_FEEDBACK_ADMITTED)
                    && marker_value(line, "execution_id=").ok() == Some(execution.as_str())
            });
            let feedback = actual.next().context("missing terminal feedback")?;
            let expected = match case {
                Case::All => "unconstrained",
                Case::Range => "range",
                Case::Unavailable => "unavailable",
                Case::ExactFirst => "discrete",
                _ => unreachable!(),
            };
            ensure!(
                marker_value(feedback, "worker=")? == process
                    && marker_value(feedback, "channel=")?.parse::<u32>()? == channel
                    && marker_value(feedback, "predicate=")? == expected
                    && actual.next().is_none(),
                "unexpected publisher or predicate: {feedback}"
            );
            if case != Case::ExactFirst {
                ensure!(
                    !details(publisher)?
                        .transport_routes
                        .iter()
                        .any(|route| route.channel_id == channel && route.sent_count > 0),
                    "non-restrictive replica sent a remote terminal"
                );
            }
            // Only `ExactFirst` delivers the remote copy before the scan
            // starts. In the others the batches may be read ahead of it.
            let consumers = &details(index)?.consumers;
            ensure!(
                consumers.iter().any(|c| c.channel_id == channel
                    && c.latest_delivered_logical_version.is_some()
                    && (case != Case::ExactFirst
                        || (c.latest_applied_logical_version.is_some()
                            && c.input_rows > c.output_rows
                            && c.output_rows > 0))),
                "held receiver did not take the remote filter: {consumers:?}"
            );
            context.action(format!("{case:?} receiver {index} took {consumers:?}"));
        } else if case == Case::Loss || case == Case::FailedTask {
            let applied = participants
                .iter()
                .flat_map(available_details)
                .flat_map(|p| p.consumers.iter())
                .any(|consumer| {
                    consumer.channel_id == channel
                        && consumer.latest_applied_logical_version.is_some()
                });
            ensure!(!applied, "an incomplete membership was applied at the scan");
        } else if case == Case::Replay {
            let hits = ack.finish(context.handle())?;
            context
                .handle()
                .verify_statement_execution(&observation, &hits, deadline)?;
            let routes = &details(sender)?.transport_routes;
            ensure!(
                routes.iter().any(|r| r.channel_id == channel
                    && r.sent_count == 1
                    && r.retried_count > 0
                    && r.acked_count == 1),
                "first Task retry not ACKed: {routes:?}"
            );
            context.action(format!("original Task retry before 500: {routes:?}"));
        }
        Ok(())
    })();
    let clear = context.handle().clear_query_lifecycle_faults();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    let result = merge_cleanup(phase, merge_cleanup(clear, drain));
    merge_cleanup(
        result,
        context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline),
    )
}
