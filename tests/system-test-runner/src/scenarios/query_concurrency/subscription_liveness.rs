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

//! One real fleet with disjoint phases. Never carry a fault into the next phase.
use super::node_execution::{field, marked, wait};
use super::*;
use crate::scenarios::task_creation::RawBackendSession;
use novarocks_observation_markers as mark;

mod single_stream;

const SILENT: &str = "SELECT sleep(25) FROM TABLE(sequence(1, 1))";
const A: Duration = Duration::from_millis(client_timeout_ms(REMOTE_CLEANUP_TIMEOUT_MS));
const OPEN: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct SubscriptionLiveness {
    intent: SqlIntentOwner,
}

impl Scenario for SubscriptionLiveness {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize original SQL and per-connection server observations",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Match stream generations and Data proxy bytes to the verified BE process",
            ));
        for path in [
            "src/scenarios/query_concurrency.rs",
            "src/scenarios/query_concurrency/node_execution.rs",
            "src/scenarios/query_concurrency/subscription_liveness/single_stream.rs",
        ] {
            declaration
                .owned_inputs
                .push(crate::scenario::definition_input(
                    path,
                    novarocks_test_functional_catalog::InputKind::Container,
                ));
        }
        declaration
    }
    fn name(&self) -> &'static str {
        "query-concurrency/subscription-liveness"
    }
    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = fault_launch_config(1, REMOTE_CLEANUP_TIMEOUT_MS);
        for edit in &mut launch.config_overlay.role_overrides {
            // The BE must abandon its unobserved execution before the FE
            // gives up reconnecting and sends Abort over the live Control path.
            if edit.key == "query.remote-task.max-error-duration" {
                edit.value = Some("10s".into());
            }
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
        Ok(Some(self.intent.freeze_subscription_liveness(
            vec![spec(SILENT)],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = query_resources(context)?;
        single_stream::run(context)?;
        await_resource_convergence(context, &baseline)?;
        self.silence(context, &baseline)?;
        await_resource_convergence(context, &baseline)
    }
}

struct Held {
    selected: SelectedStatement,
    stream: Stream,
    observation: novarocks_cluster_harness::QueryLifecycleStatementObservation,
    query: PendingConcurrencyQuery,
}

impl Held {
    fn open(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<Self> {
        let before = task_create_counts(context)?;
        let deadline = context.deadline();
        let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(&selected.sql)?;
        let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
        let started = Instant::now();
        let query = PendingConcurrencyQuery::start(session, pending, deadline)?;
        let target = await_fresh_task_create(context, &before, &selected, Some(1))?;
        let stream = Stream::selected(context, target, &selected)?;
        ensure!(
            started.elapsed() < OPEN,
            "original catch-up exceeded open budget: {stream:?}"
        );
        let endpoint = context.handle().rpc_be_endpoint(target)?;
        context.action(format!(
            "caught up {stream:?} in {:?} at {endpoint}",
            started.elapsed()
        ));
        Ok(Self {
            stream,
            selected,
            observation,
            query,
        })
    }
    fn finish(self, context: &mut ScenarioContext) -> Result<QueryResponse> {
        let response = self.query.finish(context);
        drain_timed_hold(context, &self.observation)?;
        self.stream.await_exit(context)?;
        response
    }
}

impl SubscriptionLiveness {
    fn silence(
        &self,
        context: &mut ScenarioContext,
        baseline: &QueryExecutionResourceSnapshot,
    ) -> Result<()> {
        let original = Held::open(context, self.intent.take(0)?)?;
        let stream = original.stream.clone();
        await_exchange_open(context, &stream, OPEN)?;
        let index = stream.index;
        let proxy = context.handle().rpc_data_fault_proxy(index)?;
        let advertised = context.handle().rpc_be_endpoint(index)?;
        ensure!(
            advertised.port() == proxy.address().port(),
            "Data proxy does not match {advertised}"
        );
        pause(&proxy);
        let _restore = Restore(proxy.clone());
        let frozen = proxy
            .connection(stream.peer)
            .context("missing original upstream socket")?;
        ensure!(
            frozen.to_client > 0 && frozen.to_upstream > 0,
            "socket did not carry two-way traffic"
        );
        context.action(format!(
            "paused Data alone on {advertised}, {stream:?}, {frozen:?}"
        ));
        let mut last_live = Instant::now();
        let mut timed_out = false;
        let mut exited = false;
        loop {
            ensure!(
                proxy.connection(stream.peer) == Some(frozen),
                "original socket changed or forwarded bytes while paused"
            );
            let log = context.handle().be_log_contents(index)?;
            if !timed_out
                && let Some(line) = log.lines().find(|l| {
                    marked(l, mark::SUBSCRIPTION_CONNECTION_CLOSED) && stream.same_connection(l)
                })
            {
                ensure!(
                    field(line, "stage") == Some("http2") && line.contains("KeepAliveTimedOut"),
                    "original Data connection ended for a different reason: {line}"
                );
                context.action(line.to_owned());
                timed_out = true;
            }
            if !exited {
                exited = stream.exited(&log)?;
                if !exited {
                    last_live = Instant::now();
                }
            }
            if stream.abandoned(context, &original.selected)? {
                ensure!(
                    timed_out && exited && last_live.elapsed() >= A,
                    "BE abandoned before original keepalive timeout, exit and full unobserved interval"
                );
                break;
            }
            wait(
                context,
                "observe keepalive timeout, stream exit and BE-local abandonment",
            )?;
        }
        let heartbeat = RawBackendSession::connect(context, index, None, None)?;
        ensure!(
            heartbeat.backend.to_string() == stream.backend,
            "Control changed process after Data loss"
        );
        await_resource_convergence(context, baseline)?;
        ensure!(
            proxy.connection(stream.peer) == Some(frozen),
            "Data resumed before local cleanup"
        );
        context.action(format!("original Control stayed live with no forwarding {frozen:?} through BE retirement after {:?}",last_live.elapsed()));
        // Keep the transport fault in place until the original reader sees
        // it. Otherwise an in-flight read can reach the retired Root after
        // forwarding resumes and race the transport failure with a refusal.
        match original.finish(context)? {
            Err(StatementFailure::Trino(e))
                if matches!(
                    e.error_name.as_str(),
                    "REMOTE_HOST_GONE"
                        | "PAGE_TRANSPORT_TIMEOUT"
                        | "REMOTE_TASK_ERROR"
                        | "PAGE_TRANSPORT_ERROR"
                ) =>
            {
                context.action(format!("original lost BE returned {}", e.error_name))
            }
            result => bail!("unexpected original outcome after BE abandonment: {result:?}"),
        }
        ensure!(
            proxy.connection(stream.peer) == Some(frozen),
            "Data resumed before the original query failed"
        );
        resume(&proxy);
        execute_follow_up_query(context)?;
        while proxy.retained_bytes() != 0 {
            wait(context, "drain paused Data bytes")?
        }
        context.action("restored original Data forwarding and completed a fresh typed result");
        Ok(())
    }
}
