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

//! A canceled query leaves a Worker while one of its peers cannot be reached.
use super::data_outage::{field, selected_execution};
use super::*;
use crate::scenario::ScenarioFixture;
use crate::scenarios::connector::{create_catalog, create_warehouse};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::exchange_flow;
use crate::scenarios::paimon::scan_statement_actor::combine;
use std::path::PathBuf;

use novarocks_observation_markers::{
    EXCHANGE_GRANT_ONLY_PROBE, NODE_RESOURCES_RETIRED, ObservationAction, TASK_PREPARED_CLIENT_ROOT,
};

/// Rows flow through a partitioned Exchange until the query is canceled.
const QUERY: &str = "SELECT count(*) FROM (\
     SELECT s.g * (a.x * 1000000 + b.y * 100 + c.z) AS k FROM cut.db.seeds s \
     CROSS JOIN UNNEST(sequence(1, 10000)) a(x) \
     CROSS JOIN UNNEST(sequence(1, 10000)) b(y) \
     CROSS JOIN UNNEST(sequence(1, 100)) c(z)) p \
     JOIN cut.db.seeds q ON p.k = q.g";
const AFTERWARDS: &str =
    "SELECT count(*), sum(p.g) FROM cut.db.seeds p JOIN cut.db.seeds q ON p.g = q.g";
const FILES: i64 = 6;
/// Makes work that waits for its peer visible as detached work.
const TERMINATION: &str = "5s";
/// Leaving is local work. This only bounds how long a stuck exit is watched.
const LOCAL_EXIT: Duration = Duration::from_secs(20);

#[derive(Default)]
pub(super) struct UnreachablePeerLocalExit {
    intent: SqlIntentOwner,
}

impl Scenario for UnreachablePeerLocalExit {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.cancel",
            secondary: &["exchange.lifecycle"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind the canceled execution and the Exchange streams each Worker sent",
            ))
    }

    fn name(&self) -> &'static str {
        "query-cancel/unreachable-peer-local-exit"
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig {
            fault_proxies: CrossProcessRpcFaultProxyConfig {
                backend_retained_byte_limits: (0..REQUIRED_BACKENDS)
                    .map(|index| (index, 64 * 1024))
                    .collect(),
            },
            ..Default::default()
        };
        let overlay = &mut launch.config_overlay;
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            overlay.set(
                role,
                RoleFile::Config,
                "task.termination-timeout",
                TERMINATION,
            );
        }
        for index in 0..REQUIRED_BACKENDS {
            overlay.set(
                RoleTarget::Be(index),
                RoleFile::Config,
                "log.path",
                root.join(worker_log(index)).to_string_lossy().as_ref(),
            );
        }
        for (key, value) in [("", "INFO"), ("novarocks_worker::coordination", "DEBUG")] {
            overlay.set(RoleTarget::AllBe, RoleFile::Log, key, value);
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut statement = observed_statement(QUERY);
        statement.observations.extend(
            (0..cluster_size)
                .map(|index| (index, ObservationAction::ExchangeSnapshot.as_str(), None)),
        );
        Ok(Some(self.intent.freeze(
            vec![statement],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let warehouse = create_warehouse(context, "unreachable-peer")?;
        let mut setup =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        create_catalog(&mut setup, "cut", &warehouse)?;
        setup.execute("CREATE SCHEMA cut.db")?;
        setup.execute("SET SESSION cut.collect_extended_statistics_on_write = false")?;
        setup.execute("CREATE TABLE cut.db.seeds (g BIGINT)")?;
        let result = (|| {
            // One file for each split, so every Worker produces rows.
            for seed in 1..=FILES {
                setup.execute(format!("INSERT INTO cut.db.seeds VALUES ROW({seed})"))?;
            }
            exercise(context, self.intent.take(0)?)
        })();
        combine(
            result,
            setup
                .execute("DROP TABLE cut.db.seeds")
                .map(|_| ())
                .map_err(Into::into),
        )
    }
}

fn worker_log(index: usize) -> PathBuf {
    PathBuf::from(format!("worker-{index}/novarocks.INFO"))
}

/// Workers that sent data of this execution to the target process.
fn senders_to(
    context: &mut ScenarioContext,
    execution: &str,
    target: &str,
) -> Result<BTreeSet<usize>> {
    let mut senders = BTreeSet::new();
    for index in 0..REQUIRED_BACKENDS {
        let log = context.handle().be_log_contents(index)?;
        if log.lines().any(|line| {
            line.contains(EXCHANGE_GRANT_ONLY_PROBE)
                && field(line, "event") == Some("deliver_started")
                && field(line, "execution_id") == Some(execution)
                && field(line, "destination") == Some(target)
        }) {
            senders.insert(index);
        }
    }
    Ok(senders)
}

struct Peer {
    index: usize,
    process: String,
}

struct Placement {
    execution: String,
    cut: Peer,
    survivors: Vec<Peer>,
}

/// The first Worker without the Root that both other Workers sent data to.
fn find_placement(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<Option<Placement>> {
    let Some(execution) = selected_execution(context, selected)? else {
        return Ok(None);
    };
    let roots =
        task_evidence::backends_with_marker(context, TASK_PREPARED_CLIENT_ROOT, &execution)?;
    if roots.is_empty() {
        return Ok(None);
    }
    let mut peers = (0..REQUIRED_BACKENDS)
        .map(|index| {
            Ok(Peer {
                index,
                process: context.handle().worker_process_id(index)?.to_string(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    for position in 0..peers.len() {
        if roots.contains(&peers[position].index) {
            continue;
        }
        let senders = senders_to(context, &execution, &peers[position].process)?;
        if (0..REQUIRED_BACKENDS)
            .filter(|&index| index != peers[position].index)
            .all(|index| senders.contains(&index))
        {
            let cut = peers.remove(position);
            return Ok(Some(Placement {
                execution,
                cut,
                survivors: peers,
            }));
        }
    }
    Ok(None)
}

/// How often this Worker retired the execution. The line follows the exit of
/// every Task and the release of the node's resources.
fn retirements(context: &ScenarioContext, execution: &str, peer: &Peer) -> Result<usize> {
    let path = context.scenario_root().join(worker_log(peer.index));
    let log = match std::fs::read_to_string(path) {
        Ok(log) => log,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error).context("read Worker retirement evidence"),
    };
    let mut parts = execution.split(':');
    let mut part = || parts.next().context("execution identity");
    let (high, low, attempt) = (part()?, part()?, part()?);
    Ok(log
        .lines()
        .filter(|line| {
            line.contains(NODE_RESOURCES_RETIRED)
                && field(line, "query_high") == Some(high)
                && field(line, "query_low") == Some(low)
                && field(line, "attempt") == Some(attempt)
                && field(line, "backend") == Some(&peer.process)
        })
        .count())
}

fn await_local_exits(context: &ScenarioContext, placement: &Placement) -> Result<()> {
    let started = Instant::now();
    loop {
        let counts = placement
            .survivors
            .iter()
            .map(|peer| {
                Ok((
                    peer.index,
                    retirements(context, &placement.execution, peer)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        if counts.iter().all(|&(_, count)| count == 1) {
            return Ok(());
        }
        ensure!(
            counts.iter().all(|&(_, count)| count <= 1),
            "a Worker retired one execution twice: {counts:?}"
        );
        ensure!(
            started.elapsed() < LOCAL_EXIT,
            "Workers did not leave the canceled query within {LOCAL_EXIT:?} while BE[{}] was unreachable: {counts:?}",
            placement.cut.index
        );
        thread::sleep(RESOURCE_POLL_INTERVAL.min(context.remaining("await local exits")?));
    }
}

fn exercise(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<()> {
    let deadline = context.deadline();
    let before = context.process_ids().backends.clone();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    for setting in exchange_flow::settings(true, 120) {
        session.execute(setting)?;
    }
    // The aggregate must not shrink the rows before they are exchanged.
    session.execute("SET SESSION novarocks_disable_optimizer_rules = 'AggregatePushdown'")?;
    let pending = session.submit(QUERY)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, QUERY)?;
    let result = thread::scope(|scope| -> Result<()> {
        let reader = scope.spawn(move || session.run_pending(pending));
        let mut cut = None;
        let phase = (|| -> Result<()> {
            let placement = loop {
                ensure!(
                    !reader.is_finished(),
                    "the query ended before both peers sent data"
                );
                if let Some(placement) = find_placement(context, &selected)? {
                    break placement;
                }
                thread::sleep(
                    RESOURCE_POLL_INTERVAL.min(context.remaining("await exchanged data")?),
                );
            };
            let detached = context.detached_work("before cancellation")?;
            let proxy = cut.insert(context.handle().rpc_data_fault_proxy(placement.cut.index)?);
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Drop);
            let started = Instant::now();
            cancel.delete(deadline)?;
            context.action(format!(
                "canceled {} with BE[{}] Data unreachable",
                placement.execution, placement.cut.index
            ));
            await_local_exits(context, &placement)?;
            context.action(format!(
                "BE{:?} left the query after {:?}",
                placement
                    .survivors
                    .iter()
                    .map(|peer| peer.index)
                    .collect::<Vec<_>>(),
                started.elapsed()
            ));
            let after = context.detached_work("after local exits")?;
            for peer in &placement.survivors {
                detached.assert_delta(&after, Some(peer.index), "task", 0, 0)?;
            }
            Ok(())
        })();
        if let Some(proxy) = cut {
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
        }
        let canceled = if phase.is_err() && !reader.is_finished() {
            cancel.delete(deadline).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let outcome = reader
            .join()
            .map_err(|_| anyhow::anyhow!("canceled query reader panicked"))?;
        combine(phase, canceled)?;
        ensure!(outcome.is_err(), "the canceled query returned {outcome:?}");
        Ok(())
    });
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    combine(result, drain)?;

    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    for setting in exchange_flow::settings(true, 120) {
        session.execute(setting)?;
    }
    let answer = session.execute(AFTERWARDS)?;
    ensure!(
        answer.rows
            == [vec![
                TrinoValue::Integer(FILES),
                TrinoValue::Integer(FILES * (FILES + 1) / 2)
            ]],
        "wrong result after the peer returned: {answer:?}"
    );
    ensure!(
        context.process_ids().backends == before,
        "a Worker process changed during the outage"
    );
    Ok(())
}
