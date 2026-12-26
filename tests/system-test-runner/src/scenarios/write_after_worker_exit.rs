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

//! Kill an admitted writer while append is held. Only this fresh table and
//! the failed statement's initial terminal and zero finish calls make a new INSERT safe.

use super::connector;
use super::declarations::DOCKER_ENVIRONMENT;
use super::distributed_writer::{
    assert_initial_uncommitted, assert_no_finish, publication_terminals,
};
use super::execution_failure::run_original_pending;
use super::query_lifecycle::{self, single_attempt};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner};
use super::task_evidence;
use super::writer_statement_actor::combine;
use crate::actors::sql::{self, PendingStatement, SqlSession, StatementFailure, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleStructuredSnapshot as Terminal, RoleFile, RoleTarget, TestClusterOwner,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_dev_controls::target_binding::StatementExecutionBinding;
use novarocks_test_trino_client::{TerminalStatementStats, TrinoError};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

const APPEND_HOLD: &str = "connector-write-append-hold";
const INSERT: &str = "INSERT INTO worker_exit.ns.orders VALUES (1, 10), (2, 20)";
const READ: &str = "SELECT k1, v2 FROM worker_exit.ns.orders ORDER BY k1";
const POLL: Duration = Duration::from_millis(25);

#[derive(Default)]
pub(super) struct WriteAfterWorkerExit {
    intent: SqlIntentOwner,
}

impl Scenario for WriteAfterWorkerExit {
    fn name(&self) -> &'static str {
        "query-recovery/write-after-worker-exit"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        // The failed write and the lost node's closure each wait out this window.
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "query.remote-task.max-error-duration",
            "10s",
        );
        Ok(launch)
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "writer Task and append hold, worker exit, publication and independent INSERT",
            ))
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let workers = (0..cluster_size).collect::<Vec<_>>();
        let mut first = query_lifecycle::observed_statement(INSERT);
        first.faults = workers.iter().map(|&index| (index, APPEND_HOLD)).collect();
        Ok(Some(self.intent.freeze(
            vec![first, query_lifecycle::observed_statement(INSERT)],
            &workers,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        connector::require_three_backends(context)?;
        let baseline = query_lifecycle::resource_snapshot(context)?;
        let deadline = context.deadline();
        let mut warehouse = connector::create_warehouse(context, "write-worker-exit")?;
        let mut restore = None;
        let primary = (|| -> Result<()> {
            let mut setup = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            for sql in [
                connector::local_rest_catalog_sql("worker_exit", &warehouse),
                "CREATE SCHEMA worker_exit.ns".into(),
                "CREATE TABLE worker_exit.ns.orders (k1 INT, v2 BIGINT)".into(),
            ] {
                let pending = setup.submit(sql)?;
                run_original_pending(&mut setup, pending, deadline)?;
            }
            drop(setup);

            // This FE has no other writer between the two publication samples.
            let before = publication_terminals(context, "write")?;
            let selected = self.intent.take(0)?;
            let (id, (binding, error), terminal, calls) =
                observed_insert(context, &selected, |context, session, pending| {
                    interrupt_writer(context, &selected, session, pending, &mut restore)
                })?;
            single_attempt::check_failure(context, &binding, &terminal, &error)?;
            let after = publication_terminals(context, "write")?;
            context.action(format!(
                "original INSERT {id} publication before={before:?} after={after:?}"
            ));
            assert_no_finish(calls, "writer exit during append")?;
            assert_initial_uncommitted(before, after, "writer exit during append")?;

            single_attempt::await_survivors(context, &binding)?;
            check_orders(context, &[])?;
            let (new_id, (), next, next_calls) =
                observed_insert(context, &self.intent.take(1)?, |_, mut session, pending| {
                    let id = pending.query_id.clone();
                    let result = session.run_pending(pending)?;
                    check_page(&id, result.terminal_stats.as_ref(), "FINISHED")?;
                    ensure!(
                        result.query_id == id && result.update_type.as_deref() == Some("INSERT"),
                        "independent INSERT returned an unrelated completion: {result:?}"
                    );
                    sql::expect_update_count(&result, 2)
                })?;
            ensure!(
                next_calls == 1,
                "replacement INSERT must invoke finish once"
            );
            single_attempt::check_resubmission(context, &id, &terminal, &new_id, &next)?;
            let participants = task_evidence::assert_query_completed_across_boundary(
                context,
                &next,
                "independent INSERT",
            )?;
            ensure!(
                !participants.contains(&binding.backend_index),
                "exited writer participated in the new INSERT: {participants:?}"
            );
            context.action(format!(
                "independent INSERT {new_id} wrote two rows on {participants:?}"
            ));
            check_orders(context, &[(1, 10), (2, 20)])
        })();
        let settled = query_lifecycle::await_resource_convergence(context, &baseline);
        let restored = restore.map_or(Ok(()), |target| -> Result<()> {
            context
                .handle()
                .restart_be_until(target, deadline)
                .with_context(|| format!("restore writer BE[{target}]"))?;
            let process = context.handle().worker_process_id(target)?;
            context.action(format!(
                "verified replacement READY for BE[{target}] process={process}"
            ));
            Ok(())
        });
        combine(
            combine(primary, settled),
            combine(restored, warehouse.shutdown()),
        )
    }
}

/// Bind a single POST before its first GET. Each call owns a new client and
/// drains its observation even if the reader fails.
fn observed_insert<T>(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    drive: impl FnOnce(&mut ScenarioContext, SqlSession, PendingStatement) -> Result<T>,
) -> Result<(String, T, Terminal, usize)> {
    let deadline = context.deadline();
    let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(INSERT)?;
    let id = pending.query_id.clone();
    let details = pending.submission_observation().detail.cloned();
    let cancel = pending.cancel_handle();
    let (pending, observation) = match selected.arm_pending(context, pending, INSERT) {
        Ok(armed) => armed,
        Err(error) => return combine(Err(error), context.handle().clear_query_lifecycle_faults()),
    };
    context.action(format!("armed INSERT client={id}"));
    let primary = (|| -> Result<_> {
        let result = drive(context, session, pending)?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
        single_attempt::check_pending_details(
            context,
            &details.context("INSERT omitted infoUri")?,
            &terminal,
        )?;
        Ok((
            id,
            result,
            terminal,
            context
                .handle()
                .statement_finish_invocations(&observation, deadline)?,
        ))
    })();
    let cleanup = if primary.is_err() {
        combine(
            cancel.delete(deadline).map_err(Into::into),
            context.handle().clear_query_lifecycle_faults(),
        )
    } else {
        Ok(())
    };
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    combine(primary, combine(cleanup, drained))
}

fn interrupt_writer(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    mut session: SqlSession,
    pending: PendingStatement,
    restore: &mut Option<usize>,
) -> Result<(StatementExecutionBinding, TrinoError)> {
    let id = pending.query_id.clone();
    let cancel = pending.cancel_handle();
    thread::scope(|scope| {
        let reader = thread::Builder::new()
            .name("held-insert".into())
            .spawn_scoped(scope, move || session.run_pending(pending))?;
        let injected = (|| -> Result<_> {
            let binding = 'held: loop {
                for &(index, action) in &selected.faults {
                    // The hit validates its own execution, grant, token and
                    // process. Append has no Task selector. Require a separate
                    // Task admission for this statement on that same process.
                    if context.handle().selected_query_lifecycle_fault_hit(
                        index,
                        action,
                        &selected.token,
                    )? && let Some(binding) =
                        single_attempt::participant(context, selected, index)?
                    {
                        break 'held binding;
                    }
                }
                ensure!(!reader.is_finished(), "INSERT ended before the writer hold");
                thread::sleep(POLL.min(context.remaining("observe held writer append")?));
            };
            let target = binding.backend_index;
            context.action(format!(
                "INSERT {id} reached {APPEND_HOLD} on BE[{target}] process={} execution={:?}",
                binding.worker_process_id,
                binding.execution()?
            ));
            ensure!(!reader.is_finished(), "INSERT ended before worker exit");
            *restore = Some(target);
            context.handle().kill_be(target)?;
            query_lifecycle::await_backend_exit(context, target)?;
            context.action(format!("confirmed held writer BE[{target}] exited"));
            context.handle().end_selected_query_lifecycle_fault(
                target,
                APPEND_HOLD,
                &selected.token,
            )?;
            Ok(binding)
        })();
        // If injection failed, cancel before releasing a possibly live writer.
        let cancelled = if injected.is_err() {
            cancel
                .delete(context.deadline())
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        // Retire all other candidates, even those never reached by this plan.
        let released = context.handle().clear_query_lifecycle_faults();
        let response = reader
            .join()
            .map_err(|_| anyhow::anyhow!("INSERT reader panicked"))
            .and_then(|result| match result {
                Err(StatementFailure::Trino(error)) => Ok(error),
                Err(error) => Err(error.into()),
                Ok(result) => bail!("original INSERT unexpectedly succeeded: {result:?}"),
            });
        let injected = combine(injected, combine(cancelled, released));
        let (binding, error) = match (injected, response) {
            (Ok(binding), response) => (binding, response?),
            (Err(primary), Ok(error)) => {
                return combine(Err(primary), Err(StatementFailure::Trino(error).into()));
            }
            (Err(primary), Err(error)) => return combine(Err(primary), Err(error)),
        };
        context.action(format!("original INSERT {id} failed: {error:?}"));
        check_page(&id, error.terminal_stats.as_deref(), "FAILED")?;
        Ok((binding, error))
    })
}

fn check_page(id: &str, stats: Option<&TerminalStatementStats>, state: &str) -> Result<()> {
    let stats = stats.context("INSERT omitted its terminal page")?;
    let raw = stats
        .raw_stats
        .as_deref()
        .context("INSERT omitted terminal stats")?;
    ensure!(
        stats.query_id == id
            && serde_json::from_str::<serde_json::Value>(raw.get())?["state"] == state,
        "INSERT {id} expected terminal state {state}, got {stats:?}"
    );
    Ok(())
}

fn check_orders(context: &mut ScenarioContext, expected: &[(i64, i64)]) -> Result<()> {
    let mut client = SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let pending = client.submit(READ)?;
    let result = run_original_pending(&mut client, pending, context.deadline())?;
    let rows = expected
        .iter()
        .map(|&(k, v)| vec![TrinoValue::Integer(k), TrinoValue::Integer(v)])
        .collect::<Vec<_>>();
    ensure!(
        result.is_result_set()
            && result.columns.len() == 2
            && result.columns[0].type_signature.raw_type == "integer"
            && result.columns[1].type_signature.raw_type == "bigint"
            && result
                .columns
                .iter()
                .all(|column| column.type_signature.arguments.is_empty())
            && result.rows == rows,
        "expected exactly {expected:?} in the private table, got {result:?}"
    );
    context.action(format!(
        "independent read {} returned {expected:?}",
        result.query_id
    ));
    Ok(())
}
