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
use std::collections::BTreeMap;

mod single_stream;

// The selected control-rpc fixture gives each of four physical connections two
// long stream positions. No assumption about scheduler affinity is needed.
const BASE: usize = 4;
const SLOTS: usize = 2;
const K: usize = BASE * SLOTS;
const CANDIDATES: usize = K * REQUIRED_BACKENDS + 1;
const SILENT: &str = "SELECT sleep(25) FROM TABLE(sequence(1, 1))";
const HELD: &str = "SELECT sleep(15) FROM TABLE(sequence(1, 1))";
const A: Duration = Duration::from_millis(REMOTE_CLEANUP_TIMEOUT_MS + 2000);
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
            .with_observation(ScenarioObservation::Prelaunch("Authorize original SQL, subscription pool and per-connection server observations"))
            .with_observation(ScenarioObservation::DuringExecution("Match stream generations, admission, extra connections and Data proxy bytes to the verified BE process"));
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
        let mut launch = fault_launch_config(CANDIDATES + 1, REMOTE_CLEANUP_TIMEOUT_MS);
        // Max simultaneous sleepers on a BE plus the independent short read.
        for edit in &mut launch.config_overlay.role_overrides {
            // The BE must abandon its unobserved execution before the FE
            // gives up reconnecting and sends Abort over the live Control path.
            if edit.key == "query.remote-task.max-error-duration" {
                edit.value = Some("10s".into());
            }
            if edit.key == "novarocks.runtime.pipeline-exec-thread-pool-thread-num" {
                edit.value = Some((K + 2).to_string());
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
        // Only the first statement is granted FE exchange-open receipts.
        // Reserve it for the partition, even though capacity runs first.
        let candidates = std::iter::once(spec(SILENT))
            .chain((0..CANDIDATES).map(|_| spec(HELD)))
            .collect();
        Ok(Some(self.intent.freeze_subscription_liveness(
            candidates,
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = query_resources(context)?;
        self.capacity(context)?;
        await_resource_convergence(context, &baseline)?;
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

fn pool(line: &str, backend: &str, event: &str) -> bool {
    marked(line, mark::SUBSCRIPTION_POOL_EVENT)
        && field(line, "backend") == Some(backend)
        && field(line, "event") == Some(event)
}

fn originals_live(context: &mut ScenarioContext, held: &[Held]) -> Result<()> {
    let state = coordinator_state(context)?;
    let governance = &state.workload.governance;
    ensure!(
        governance.admitted_queries == held.len()
            && governance.queued_queries == 0
            && governance.peak_queued_queries == 0,
        "capacity used the admission queue: {}",
        state.diagnostic()
    );
    for index in 0..REQUIRED_BACKENDS {
        let log = context.handle().be_log_contents(index)?;
        for original in held.iter().filter(|item| item.stream.index == index) {
            ensure!(
                matches!(
                    original.query.done.try_recv(),
                    Err(mpsc::TryRecvError::Empty)
                ) && !original.stream.exited(&log)?
                    && !log.lines().any(|l| original
                        .stream
                        .matches(l, mark::NODE_EXECUTION_RELEASE_APPLIED))
                    && context.handle().i4_node_execution_records(
                        index,
                        &original.selected.token,
                        1
                    )?[0]
                        .is_none(),
                "original node execution left before pressure ended: {:?}",
                original.stream
            );
        }
    }
    Ok(())
}

impl SubscriptionLiveness {
    fn capacity(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut held = Vec::new();
        let mut groups = BTreeMap::<String, Vec<Stream>>::new();
        let extra = loop {
            if !held.is_empty() {
                originals_live(context, &held)?;
            }
            let item = Held::open(context, self.intent.take(1 + held.len())?)?;
            let stream = item.stream.clone();
            held.push(item);
            let group = groups.entry(stream.backend.clone()).or_default();
            if group.len() == K {
                let mut counts = BTreeMap::<(u64, std::net::SocketAddr), usize>::new();
                for s in group.iter() {
                    ensure!(s.index == stream.index, "placement moved");
                    *counts.entry((s.connection, s.peer)).or_default() += 1;
                }
                ensure!(
                    counts.len() == BASE
                        && counts.values().all(|n| *n == SLOTS)
                        && !counts.contains_key(&(stream.connection, stream.peer)),
                    "extra node execution reused or replaced a base connection: {counts:?}, {stream:?}"
                );
                break stream;
            }
            group.push(stream);
        };
        originals_live(context, &held)?;
        let since = Instant::now();
        let log = context.handle().fe_log_contents()?;
        let extension = |line: &str, event: &str| {
            pool(line, &extra.backend, event)
                && field(line, "slot").and_then(|s| s.parse::<usize>().ok()) == Some(BASE)
        };
        ensure!(
            log.lines().any(|l| extension(l, "expanded"))
                && !log.lines().any(|l| extension(l, "contracted")),
            "missing live extension for {extra:?}"
        );
        let control = RawBackendSession::connect(context, extra.index, None, None)?;
        ensure!(
            control.backend.to_string() == extra.backend,
            "Control probe reached another process"
        );
        // Analysis fetches real Task detail using short reads, independently
        // of the long status streams. Verify the read on the pressured BE.
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        // A fresh analysis may land on any live worker. Keep probing while
        // the original K+1 are all live and require a new read on that BE.
        let short_reads = |log: &str| {
            log.lines()
                .filter(|l| pool(l, &extra.backend, "short_read"))
                .count()
        };
        let before = short_reads(&log);
        loop {
            originals_live(context, &held)?;
            let detail =
                session.execute("EXPLAIN ANALYZE SELECT COUNT(*) FROM TABLE(sequence(1, 100))")?;
            ensure!(
                detail.is_result_set() && !detail.rows.is_empty(),
                "analysis omitted its result"
            );
            if short_reads(&context.handle().fe_log_contents()?) > before {
                break;
            }
            context.remaining("observe a fresh short read on the pressured BE")?;
        }
        while since.elapsed() < A + SAMPLE_INTERVAL {
            originals_live(context, &held)?;
            thread::sleep(
                context
                    .remaining("hold original streams across the abandonment interval")?
                    .min(SAMPLE_INTERVAL),
            );
        }
        originals_live(context, &held)?;
        context.action(format!("verified {} simultaneous admissions, K={K}, extra {extra:?}, original Control and short read across {:?}",held.len(),since.elapsed()));
        for original in held {
            let stream = original.stream.clone();
            let token = original.selected.token.clone();
            assert_follow_up(&original.finish(context)??)?;
            ensure!(
                context
                    .handle()
                    .i4_node_execution_records(stream.index, &token, 1)?[0]
                    .is_none(),
                "capacity caused abandonment: {stream:?}"
            );
        }
        loop {
            let fe = context.handle().fe_log_contents()?;
            ensure!(
                !fe.lines().any(|l| marked(l, mark::SUBSCRIPTION_POOL_EVENT)
                    && field(l, "event") == Some("expired")),
                "an open expired during pressure"
            );
            let log = context.handle().be_log_contents(extra.index)?;
            if fe.lines().any(|l| extension(l, "contracted"))
                && log.lines().any(|l| {
                    marked(l, mark::SUBSCRIPTION_CONNECTION_CLOSED) && extra.same_connection(l)
                })
            {
                break;
            }
            wait(
                context,
                "observe extra slot reclamation and original socket closure",
            )?;
        }
        context.action(format!(
            "all typed results succeeded and extra connection retired: {extra:?}"
        ));
        Ok(())
    }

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
