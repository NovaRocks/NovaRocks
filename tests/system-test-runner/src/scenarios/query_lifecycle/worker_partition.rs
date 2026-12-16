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
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};

/// A live process that becomes unreachable is not a process exit.
///
/// Observe both the original Task creation and its active Root request.
/// A Create marker alone can precede authentication of the data connection.
/// Pausing its advertised RPC endpoint must revoke it for *future*
/// admission without replacing its process identity. The old read is kept
/// unread and must remain nonterminal until its path is restored; a new read
/// then proves the revoked backend cannot contaminate a fresh attempt.
#[derive(Default)]
pub(super) struct LiveWorkerPartition {
    intent: SqlIntentOwner,
}

impl Scenario for LiveWorkerPartition {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "exact Task Create observation to bind the live worker partition",
            ))
    }

    fn name(&self) -> &'static str {
        "membership/live-worker-partition"
    }

    fn launch_config(
        &self,
        _scenario_root: &std::path::Path,
    ) -> Result<crate::scenario::ScenarioLaunchConfig> {
        Ok(crate::scenario::ScenarioLaunchConfig {
            fault_proxies: CrossProcessRpcFaultProxyConfig {
                backend_retained_byte_limits: (0..REQUIRED_BACKENDS)
                    .map(|index| (index, 64 * 1024))
                    .collect::<BTreeMap<_, _>>(),
            },
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![
                observed_statement(NID2_FENCE_QUERY),
                observed_statement(BASELINE_QUERY),
            ],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_snapshot(context)?;
        let create_counts = (0..context.handle().be_count())
            .map(|index| {
                context
                    .handle()
                    .be_log_count(index, novarocks_observation_markers::TASK_CREATE_APPLIED)
            })
            .collect::<Result<Vec<_>>>()?;

        use crate::scenarios::paimon::scan_statement_actor::combine;

        let deadline = context.deadline();
        let selected = self.intent.take(0)?;
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(NID2_FENCE_QUERY)?;
        let cancel = pending.cancel_handle();
        let (pending, old_observation) =
            selected.arm_pending(context, pending, NID2_FENCE_QUERY)?;
        let partition = thread::scope(|scope| -> Result<_> {
            let (done_tx, done) = mpsc::sync_channel(1);
            let worker = scope.spawn(move || -> Result<()> {
                match done_tx.send(session.run_pending(pending)) {
                    Ok(()) => Ok(()),
                    Err(mpsc::SendError(Err(error))) => Err(error.into()),
                    Err(mpsc::SendError(Ok(_))) => bail!("old read result receiver closed"),
                }
            });
            let mut paused = None;
            let phase = (|| -> Result<_> {
                await_resource_activity(context, &baseline)?;
                let target = await_original_root_read(context, &create_counts, &done)?;
                context.action(format!(
                    "observed original Task and active Root read on BE[{target}]"
                ));
                let process_before = context.process_ids().backends[target];
                let proxy = context.handle().rpc_fault_proxy(target)?;
                await_proxy_connection(context, &proxy, target)?;
                let proxy = paused.insert(proxy);
                proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
                proxy.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Paused);
                context.action(format!(
                    "paused both directions for admitted live BE[{target}]"
                ));
                await_backend_revoked_for_future_admission(context, target, process_before)?;
                assert_partition_read_pending(&done, target)?;

                let mut independent =
                    SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
                let terminal = run_observed_baseline(
                    context,
                    &mut independent,
                    &self.intent.take(1)?,
                    "post-partition independent",
                )?;
                let participants = task_evidence::assert_query_completed_across_boundary(
                    context,
                    &terminal,
                    "post-partition independent read",
                )?;
                ensure!(
                    !participants.contains(&target),
                    "fresh read used revoked BE[{target}]: {participants:?}"
                );
                assert_partition_read_pending(&done, target)?;
                context.action(format!(
                    "independent query used {participants:?} while original query stayed pending and BE[{target}] was revoked"
                ));
                Ok((target, process_before))
            })();
            if let Some(proxy) = paused {
                proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
                proxy.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
                context.action("restored both RPC transport directions");
            }
            let primary = phase.and_then(|(target, process_before)| {
                let result = done
                    .recv_timeout(context.remaining("await restored old read")?)
                    .context("old read did not finish after RPC transport restoration")??;
                ensure!(
                    result.columns.len() == 1
                        && result.columns[0].name == "v"
                        && result.columns[0].type_signature.raw_type == "boolean"
                        && result.columns[0].type_signature.arguments.is_empty()
                        && result.rows
                            == [
                                vec![TrinoValue::Boolean(true)],
                                vec![TrinoValue::Boolean(true)]
                            ],
                    "restored old read returned unexpected result: {result:?}"
                );
                Ok((target, process_before))
            });
            let cancelled = if primary.is_err() {
                cancel.delete(deadline).map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            let joined = worker
                .join()
                .map_err(|_| anyhow::anyhow!("old live-partition read actor panicked"))
                .and_then(|result| result);
            combine(primary, combine(cancelled, joined))
        });
        let terminal = partition.and_then(|(target, process_before)| {
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&old_observation, true, deadline)?;
            ensure!(
                terminal.attempt_id == 1,
                "restored old read unexpectedly replaced its attempt: {}",
                terminal.attempt_id
            );
            ensure!(
                context.process_ids().backends[target] == process_before,
                "BE[{target}] process identity changed during a live transport partition"
            );
            context.action(format!(
                "restored old attempt completed without replacing BE[{target}] process identity"
            ));
            Ok(())
        });
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&old_observation, deadline);
        let convergence = await_resource_convergence(context, &baseline);
        combine(terminal, combine(drained, convergence))
    }
}

fn assert_partition_read_pending(
    done: &mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>,
    target: usize,
) -> Result<()> {
    match done.try_recv() {
        Err(mpsc::TryRecvError::Empty) => Ok(()),
        Ok(outcome) => {
            bail!("old read became terminal while BE[{target}] remained partitioned: {outcome:?}")
        }
        Err(mpsc::TryRecvError::Disconnected) => {
            bail!("old read actor disconnected while BE[{target}] remained partitioned")
        }
    }
}

// The isolated cluster runs only the first read until this partition starts.
// A proxy socket can be a Control connection or an unfinished TLS handshake.
fn await_original_root_read(
    context: &mut ScenarioContext,
    create_counts: &[usize],
    done: &mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>,
) -> Result<usize> {
    loop {
        for (index, &initial) in create_counts.iter().enumerate() {
            if context
                .handle()
                .be_log_count(index, novarocks_observation_markers::TASK_CREATE_APPLIED)?
                <= initial
            {
                continue;
            }
            let rows = crate::scenarios::rpc_ingress::read_worker_metrics(context, index)?;
            if crate::scenarios::result_delivery_support::metric(
                &rows,
                "novarocks_rpc_ingress_slots",
                &[
                    ("class", "root_result"),
                    ("phase", "running"),
                    ("dimension", "used"),
                ],
            )? > 0
            {
                return Ok(index);
            }
        }
        match done.try_recv() {
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => bail!("read actor exited before partition"),
            Ok(outcome) => {
                bail!("read finished before its active Root request was observed: {outcome:?}")
            }
        }
        let remaining = context.remaining("observe original Root RPC before partition")?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

fn await_proxy_connection(
    context: &ScenarioContext,
    proxy: &novarocks_cluster_harness::rpc_fault_proxy::RpcFaultProxyControl,
    target: usize,
) -> Result<()> {
    loop {
        if proxy.active_connections() > 0 {
            return Ok(());
        }
        let remaining = context.remaining(&format!(
            "observe a live RPC connection through BE[{target}] proxy"
        ))?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

fn await_backend_revoked_for_future_admission(
    context: &mut ScenarioContext,
    target: usize,
    expected_pid: u32,
) -> Result<()> {
    let advertised_port = context.handle().rpc_be_endpoint(target)?.port();
    loop {
        let snapshot = resource_snapshot(context)?;
        let backend = snapshot
            .backends
            .get(target)
            .with_context(|| format!("resource snapshot omitted BE[{target}]"))?;
        ensure!(
            backend.process_running,
            "BE[{target}] exited while its RPC endpoint was partitioned"
        );
        ensure!(
            context.process_ids().backends[target] == expected_pid,
            "BE[{target}] process identity changed while awaiting transport revocation"
        );
        let still_eligible = context
            .handle()
            .coordinator_worker_topology()?
            .iter()
            .any(|row| row.grpc_port == Some(advertised_port) && row.is_eligible_live());
        if !still_eligible {
            return Ok(());
        }
        let remaining = context.remaining(&format!(
            "observe FE revoke partitioned BE[{target}] from future admission"
        ))?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}
