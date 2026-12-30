// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::limit_zero::{FAULT, QueryRead, release_observed_then_clear};
use super::*;
use crate::actors::sql::{StatementFailure, StatementResult};
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::paimon::scan_statement_actor::combine;
use crate::scenarios::task_create_hold::{HeldCreate, HoldListener};
use novarocks_cluster_harness::LaunchProfile;
use novarocks_observation_markers::{
    COORDINATOR_FROZEN_LIMIT, EXCHANGE_SNAPSHOT, ObservationAction, TASK_PREPARED_DOP,
    TASK_PREPARED_LIMIT, TASK_SPLIT_ASSIGNMENT_ACCEPTED,
};

const LOCAL_GATHER_HOLD: &str = "exchange-deliver-before-rpc-hold";
const QUERIES: [(&str, &str, &str); 2] = [
    (
        "SELECT v FROM dpx_catalog.dpx_db.dpx_data LIMIT 10",
        "0",
        "Some(10)",
    ),
    (
        "SELECT v FROM dpx_catalog.dpx_db.dpx_data OFFSET 5 LIMIT 10",
        "5",
        "Some(15)",
    ),
];

#[derive(Default)]
pub(super) struct DistributedLimitStages {
    intent: SqlIntentOwner,
}

impl Scenario for DistributedLimitStages {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "limit",
            secondary: &["exchange.gather"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "exact SQL, Task stages and cross-worker gather delivery",
            ))
    }

    fn name(&self) -> &'static str {
        "limit/distributed-stages"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(crate::scenarios::connector::connector_launch_config())
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let statements = QUERIES
            .iter()
            .map(|(sql, _, _)| StatementSpec {
                sql: (*sql).into(),
                faults: (0..REQUIRED_BACKENDS)
                    .flat_map(|index| [(index, FAULT), (index, LOCAL_GATHER_HOLD)])
                    .collect(),
                observations: (0..REQUIRED_BACKENDS)
                    .flat_map(|index| {
                        [
                            ObservationAction::TaskProtocol,
                            ObservationAction::ExchangeSnapshot,
                            ObservationAction::ReaderMarker,
                        ]
                        .map(|action| (index, action.as_str(), None))
                    })
                    .collect(),
            })
            .collect();
        Ok(Some(self.intent.freeze(
            statements,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let warehouse =
            crate::scenarios::connector::create_warehouse(context, "distributed-limit-stages")?;
        let mut setup =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        crate::scenarios::connector::create_catalog(&mut setup, "dpx_catalog", &warehouse)?;
        setup.execute("CREATE SCHEMA dpx_catalog.dpx_db")?;
        setup.execute("SET SESSION dpx_catalog.collect_extended_statistics_on_write = false")?;
        setup.execute("CREATE TABLE dpx_catalog.dpx_db.dpx_data (v BIGINT)")?;
        let result = (|| {
            let rows = ["ROW(7)"; 32].join(", ");
            let insert = format!("INSERT INTO dpx_catalog.dpx_db.dpx_data VALUES {rows}");
            for _ in 0..3 {
                setup.execute(&insert)?;
            }
            for (index, (_, offset, bound)) in QUERIES.into_iter().enumerate() {
                run_positive(context, self.intent.take(index)?, offset, bound)?;
            }
            Ok(())
        })();
        combine(
            result,
            setup
                .execute("DROP TABLE dpx_catalog.dpx_db.dpx_data")
                .map(|_| ())
                .map_err(Into::into),
        )
    }
}

fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_whitespace()
        .filter_map(|word| word.split_once('='))
        .find_map(|(name, value)| (name == key).then_some(value))
}

fn matches_fields(line: &str, fields: &[(&str, &str)]) -> bool {
    fields
        .iter()
        .all(|(key, value)| field(line, key) == Some(*value))
}

fn required_field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    field(line, key).with_context(|| format!("missing {key} in {line}"))
}

fn task_matches(line: &str, create: &HeldCreate) -> bool {
    matches_fields(
        line,
        &[
            ("execution_id", &create.execution),
            ("stage", &create.stage),
            ("task", &create.task),
            ("backend", &create.process),
        ],
    )
}

fn read_creates(
    context: &mut ScenarioContext,
    listener: &HoldListener,
    token: &str,
    held: &mut Vec<HeldCreate>,
) -> Result<()> {
    while let Some(create) = listener.try_receive(token, context.deadline())? {
        ensure!(
            create.process
                == context
                    .handle()
                    .worker_process_id(create.backend)?
                    .to_string(),
            "Create did not name the launched backend: {}",
            create.payload
        );
        context.action(format!("held exact pre-Worker Create: {}", create.payload));
        held.push(create);
    }
    Ok(())
}

fn require_pending_limit(
    done: &mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>,
    witness: &str,
) -> Result<()> {
    match done.try_recv() {
        Err(mpsc::TryRecvError::Empty) => Ok(()),
        Err(mpsc::TryRecvError::Disconnected) => {
            bail!("distributed LIMIT client disconnected before {witness}")
        }
        Ok(Ok(_)) => bail!("distributed LIMIT completed before {witness}"),
        Ok(Err(error)) => {
            Err(anyhow::Error::new(error)
                .context(format!("distributed LIMIT failed before {witness}")))
        }
    }
}

fn run_positive(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    offset: &str,
    bound: &str,
) -> Result<()> {
    let baseline = resource_snapshot(context)?;
    let deadline = context.deadline();
    let listener = HoldListener::bind(&selected.token, context.process_ids().backends.len())?;
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let (done_tx, done) = mpsc::sync_channel(1);
    let query = QueryRead(Some(thread::spawn(move || {
        done_tx
            .send(session.run_pending(pending))
            .map_err(|_| anyhow::anyhow!("distributed limit result receiver closed"))
    })));
    let mut held = Vec::new();
    let result = (|| -> Result<String> {
        let (root_index, local_sender_index) = loop {
            read_creates(context, &listener, &selected.token, &mut held)?;
            // A single node batch can admit the root before its local sender.
            // Let the receiver through, keeping every sender held until the
            // exact local gather selector is installed.
            for root in held.iter_mut().filter(|create| create.outbound_edges == 0) {
                root.release()?;
            }
            if let Some(root) = held.iter().position(|create| create.outbound_edges == 0)
                && let Some(local_sender) = held.iter().position(|create| {
                    create.outbound_edges == 1
                        && create.execution == held[root].execution
                        && create.backend == held[root].backend
                })
                && held.iter().any(|create| {
                    create.outbound_edges == 1
                        && create.execution == held[root].execution
                        && create.stage == held[local_sender].stage
                        && create.backend != held[root].backend
                })
            {
                break (root, local_sender);
            }
            require_pending_limit(
                &done,
                "the original root and local and remote sender Creates",
            )?;
            thread::sleep(
                context
                    .remaining("reach original root and local and remote senders")?
                    .min(RESOURCE_POLL_INTERVAL),
            );
        };
        let root_backend = held[root_index].backend;
        let execution = held[root_index].execution.clone();
        let coordinator = context.handle().fe_log_contents()?;
        let limits = coordinator_limits(&coordinator, &selected.token);
        let [partial, final_node] = limits.as_slice() else {
            bail!(
                "expected one frozen Partial/Final pair for {}: {limits:?}",
                selected.sql
            );
        };
        let (partial, final_node) = if field(partial, "phase") == Some("partial") {
            (*partial, *final_node)
        } else {
            (*final_node, *partial)
        };
        let version = required_field(partial, "plan_version")?;
        let sequence = required_field(partial, "sequence")?;
        let edge = required_field(partial, "edge")?;
        let source_fragment = required_field(partial, "fragment")?;
        let final_fragment = required_field(final_node, "fragment")?;
        let receiver = required_field(partial, "destination_node")?;
        ensure!(
            sequence.starts_with("Some(")
                && edge.starts_with("Some(")
                && receiver.starts_with("Some(")
                && matches_fields(
                    partial,
                    &[
                        ("phase", "partial"),
                        ("root", "true"),
                        ("row_limit", bound),
                        ("offset", "0"),
                        ("destination_fragment", &format!("Some({final_fragment})")),
                        ("delivery", "Some(DemandDriven)")
                    ]
                )
                && matches_fields(
                    final_node,
                    &[
                        ("phase", "final"),
                        ("row_limit", "Some(10)"),
                        ("offset", offset),
                        ("plan_version", version),
                        ("sequence", sequence),
                        ("edge", edge),
                        ("destination_node", receiver)
                    ]
                ),
            "frozen Limit stages do not share their exact demand-driven gather: {partial} / {final_node}"
        );

        let local_sender_stage = held[local_sender_index].stage.clone();
        let local_sender_task = held[local_sender_index].task.clone();
        let receiver_node = receiver
            .strip_prefix("Some(")
            .and_then(|node| node.strip_suffix(')'))
            .context("missing frozen gather receiver node")?
            .parse()?;
        // Split inputs are delivered serially. Allow every Task to install and
        // accept input, while the root-local sender's data waits before RPC.
        context.handle().publish_i4_probe_selector(
            root_backend,
            &selected.token,
            [
                local_sender_stage.parse()?,
                held[root_index].stage.parse()?,
                receiver_node,
            ],
        )?;
        context.action(format!(
            "selected root-local gather data hold for {} at receiver node {receiver_node}",
            held[local_sender_index].payload
        ));

        loop {
            read_creates(context, &listener, &selected.token, &mut held)?;
            for create in &mut held {
                ensure!(
                    create.execution == execution,
                    "fixture replaced its execution: {}",
                    create.payload
                );
                ensure!(
                    create.backend != root_backend
                        || create.outbound_edges == 0
                        || create.stage != local_sender_stage
                        || create.task == local_sender_task,
                    "a different local Task matches the gather data hold: {}",
                    create.payload
                );
                create.release()?;
            }
            let root_log = context.handle().be_log_contents(root_backend)?;
            let root = &held[root_index];
            let witness = root_log.lines().find_map(|line| {
                if !line.contains(EXCHANGE_SNAPSHOT)
                    || !matches_fields(
                        line,
                        &[
                            ("event", "source_data_handoff"),
                            ("execution_id", &execution),
                            ("destination", &root.process),
                            ("destination_stage", &root.stage),
                            ("destination_task", &root.task),
                            ("source_fragment", source_fragment),
                        ],
                    )
                    || !field(line, "edge").is_some_and(|id| format!("Some({id})") == edge)
                    || !field(line, "node_id").is_some_and(|id| format!("Some({id})") == receiver)
                    || !field(line, "rows")
                        .and_then(|n| n.parse::<usize>().ok())
                        .is_some_and(|n| n > 0)
                {
                    return None;
                }
                let sender = held.iter().position(|create| {
                    create.backend != root_backend
                        && create.outbound_edges == 1
                        && create.stage == local_sender_stage
                        && matches_fields(
                            line,
                            &[
                                ("source", &create.process),
                                ("source_stage", &create.stage),
                                ("source_task", &create.task),
                            ],
                        )
                })?;
                Some((line, sender))
            });
            if let Some((handoff, sender_index)) = witness {
                context.handle().end_selected_query_lifecycle_fault(
                    root_backend,
                    LOCAL_GATHER_HOLD,
                    &selected.token,
                )?;
                let sender = &held[sender_index];
                let root = &held[root_index];
                let sending_processes = held
                    .iter()
                    .filter(|create| {
                        create.execution == execution
                            && create.stage == sender.stage
                            && create.outbound_edges == 1
                    })
                    .map(|create| &create.process)
                    .collect::<BTreeSet<_>>();
                ensure!(
                    sending_processes.len() >= 2,
                    "the frozen Gather has fewer than two sending BE processes: {sending_processes:?}"
                );
                let sender_log = context.handle().be_log_contents(sender.backend)?;
                let check_prepared = |log: &str,
                                      task: &HeldCreate,
                                      plan_line: &str,
                                      scope: &str,
                                      fragment: &str,
                                      phase: &str|
                 -> Result<String> {
                    let node = required_field(plan_line, "node_id")?;
                    let offset = required_field(plan_line, "offset")?;
                    let rows = required_field(plan_line, "row_limit")?;
                    let observed = log
                        .lines()
                        .find(|line| {
                            line.contains(TASK_PREPARED_LIMIT)
                                && task_matches(line, task)
                                && matches_fields(
                                    line,
                                    &[
                                        ("plan_version", version),
                                        ("fragment", fragment),
                                        ("node_id", node),
                                        ("phase", phase),
                                        ("sequence", sequence),
                                        ("scope", scope),
                                        ("row_limit", rows),
                                        ("offset", offset),
                                        ("edge", edge),
                                    ],
                                )
                                && if phase == "partial" {
                                    field(line, "root") == Some("true")
                                } else {
                                    field(line, "input_node") == Some(receiver)
                                }
                        })
                        .with_context(|| {
                            format!(
                                "missing locally compiled original {phase}: {}",
                                task.payload
                            )
                        })?;
                    Ok(observed.to_owned())
                };
                let sender_plan = check_prepared(
                    &sender_log,
                    sender,
                    partial,
                    "PerInstance",
                    source_fragment,
                    "partial",
                )?;
                let receiver_plan = check_prepared(
                    &root_log,
                    root,
                    final_node,
                    "WholeInput",
                    final_fragment,
                    "final",
                )?;
                let dop_line = |log: &str, task: &HeldCreate| -> Result<String> {
                    log.lines()
                        .find(|line| {
                            line.contains(TASK_PREPARED_DOP)
                                && task_matches(line, task)
                                && field(line, "dop")
                                    .and_then(|value| value.parse::<usize>().ok())
                                    .is_some_and(|dop| dop > 0)
                        })
                        .map(str::to_owned)
                        .with_context(|| format!("missing prepared DOP: {}", task.payload))
                };
                let sender_dop = dop_line(&sender_log, sender)?;
                let receiver_dop = dop_line(&root_log, root)?;
                let task_key = required_field(&sender_dop, "task_key")?;
                let sender_backend = sender.backend;
                let split = loop {
                    let log = context.handle().be_log_contents(sender_backend)?;
                    if let Some(line) = log.lines().find(|line| {
                        line.contains(TASK_SPLIT_ASSIGNMENT_ACCEPTED)
                            && matches_fields(
                                line,
                                &[("execution_id", &execution), ("task_key", task_key)],
                            )
                            && field(line, "enqueued")
                                .and_then(|n| n.parse::<usize>().ok())
                                .is_some_and(|n| n > 0)
                    }) {
                        break line.to_owned();
                    }
                    read_creates(context, &listener, &selected.token, &mut held)?;
                    for create in &mut held {
                        ensure!(
                            create.execution == execution,
                            "statement replaced its original attempt"
                        );
                        create.release()?;
                    }
                    require_pending_limit(&done, "the assigned scan input for the remote sender")?;
                    thread::sleep(
                        context
                            .remaining("observe assigned scan input for the remote data sender")?
                            .min(RESOURCE_POLL_INTERVAL),
                    );
                };
                for line in [
                    partial,
                    final_node,
                    &sender_plan,
                    &receiver_plan,
                    &sender_dop,
                    &receiver_dop,
                    &split,
                    handoff,
                ] {
                    context.action(line);
                }
                break;
            }
            require_pending_limit(&done, "the nonempty remote gather handoff")?;
            thread::sleep(
                context
                    .remaining("observe nonempty remote gather handoff")?
                    .min(RESOURCE_POLL_INTERVAL),
            );
        }

        // Release any same-identity retry between the witness and the public terminal.
        let answer = loop {
            read_creates(context, &listener, &selected.token, &mut held)?;
            for create in &mut held {
                ensure!(
                    create.execution == execution,
                    "statement replaced its original attempt"
                );
                create.release()?;
            }
            match done.try_recv() {
                Ok(result) => break result?,
                Err(mpsc::TryRecvError::Disconnected) => {
                    bail!("distributed limit client disconnected")
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
            thread::sleep(
                context
                    .remaining("await original successful client terminal page")?
                    .min(RESOURCE_POLL_INTERVAL),
            );
        };
        ensure!(
            answer.is_result_set()
                && answer.columns.len() == 1
                && answer.columns[0].name == "v"
                && answer.columns[0].type_signature.raw_type == "bigint"
                && answer.rows == vec![vec![TrinoValue::Integer(7)]; 10],
            "unexpected LIMIT answer: {answer:?}"
        );
        context.action(format!(
            "read ten non-null values and the successful terminal page on {execution}"
        ));
        Ok(execution)
    })();

    let released = release_observed_then_clear(&mut held, || {
        context.handle().clear_query_lifecycle_faults()
    });
    drop(listener);
    let cancelled = if result.is_err() {
        cancel.delete(deadline).map_err(Into::into)
    } else {
        Ok(())
    };
    let result = combine(result, combine(released, combine(cancelled, query.join())));
    let terminal = result.and_then(|execution| {
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            terminal.execution_id.as_deref() == Some(execution.as_str())
                && terminal.failure_fact.is_none()
                && terminal.worker_node_executions_converged,
            "wrong physical attempt or incomplete cleanup: {terminal:?}"
        );
        Ok(())
    });
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    let convergence = await_resource_convergence(context, &baseline);
    combine(terminal, combine(drained, convergence))
}

fn coordinator_limits<'a>(log: &'a str, token: &str) -> Vec<&'a str> {
    log.lines()
        .filter(|line| {
            line.contains(COORDINATOR_FROZEN_LIMIT) && field(line, "token") == Some(token)
        })
        .collect()
}

pub(super) fn assert_zero_plan(
    context: &mut ScenarioContext,
    token: &str,
    root: &HeldCreate,
    offset: &str,
) -> Result<()> {
    let coordinator_log = context.handle().fe_log_contents()?;
    let limits = coordinator_limits(&coordinator_log, token);
    let [single] = limits.as_slice() else {
        bail!("LIMIT 0 expected exactly one frozen limit, got {limits:?}");
    };
    let counts = [
        ("phase", "single"),
        ("sequence", "None"),
        ("row_limit", "Some(0)"),
        ("offset", offset),
    ];
    ensure!(
        matches_fields(single, &counts),
        "zero limit was split or changed: {single}"
    );
    let version = required_field(single, "plan_version")?;
    let fragment = required_field(single, "fragment")?;
    let node = required_field(single, "node_id")?;
    let backend_log = context.handle().be_log_contents(root.backend)?;
    let local = backend_log
        .lines()
        .find(|line| {
            line.contains(TASK_PREPARED_LIMIT)
                && task_matches(line, root)
                && matches_fields(line, &counts)
                && matches_fields(
                    line,
                    &[
                        ("fragment", fragment),
                        ("node_id", node),
                        ("scope", "WholeInput"),
                        ("plan_version", version),
                    ],
                )
        })
        .context("original receiving task did not compile a zero Single limit")?;
    context.action(*single);
    context.action(local);
    Ok(())
}
