use super::result_delivery_deadline::set_query_timeout;
use super::trino_protocol::{
    Observation, query_detail_tasks, require_error, require_original_statement_held,
    timed_observation,
};
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::actors::trino_protocol::{QueryDetails, RawResponse, TrinoClient};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use crate::scenarios::task_evidence;
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    CrossProcessRpcFaultProxyConfig, QueryExecutionResourceSnapshot,
    QueryLifecycleStructuredSnapshot, RoleFile, RoleTarget, TestClusterOwner,
    process_resources::ProcessLaunchIdentity,
    rpc_fault_proxy::{ProxyDirection, ProxyMode},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use crate::scenarios::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};

mod coordinator_crash;
mod distributed_limit;
mod limit_zero;
mod task_protocol_fences;
mod worker_partition;

const REQUIRED_BACKENDS: usize = 3;
const IO_TIMEOUT_CAP: Duration = Duration::from_secs(10);
const RESOURCE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const BASELINE_QUERY: &str = "SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v";
/// A slow distributed read used by Task protocol and query lifecycle witnesses.
///
/// Unlike the coordinator-local baseline it has to place real tasks on a
/// backend, because every one of these faults is claimed on an operation about
/// a task: two on `CreateTask` and one on a status frame. The sleep keeps a
/// task running rather than being needed by any fault -- a status frame exists
/// only while a task does, and a constant relation can finish before its
/// subscription has carried one.
pub(super) const NID2_FENCE_QUERY: &str =
    "SELECT v FROM (SELECT sleep(10) AS v UNION ALL SELECT sleep(10)) t ORDER BY v";

fn observed_statement(sql: &str) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: vec![],
        observations: (0..REQUIRED_BACKENDS)
            .map(|index| {
                (
                    index,
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    None,
                )
            })
            .collect(),
    }
}
fn fault_statement(sql: &str, fault: &'static str) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: (0..REQUIRED_BACKENDS).map(|index| (index, fault)).collect(),
        observations: vec![],
    }
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(DistributedBaseline::default()),
        Box::new(coordinator_crash::CoordinatorCrash::slow_read()),
        Box::new(coordinator_crash::CoordinatorCrash::retained_build()),
        Box::new(ClientAbandonment),
        Box::new(QueryTimeout),
        Box::new(NoEffectReadAfterBackendExit::default()),
        Box::new(worker_partition::LiveWorkerPartition::default()),
        Box::new(limit_zero::LimitZeroUnknownSender::default()),
        Box::new(distributed_limit::DistributedLimitStages::default()),
        Box::new(task_protocol_fences::CreateRejectedAfterApply::default()),
        Box::new(task_protocol_fences::ForeignCreateReceipt::default()),
        Box::new(task_protocol_fences::ForeignStatusProcess::default()),
    ]
}

fn ordinary_coordinator_has_test_controls(records: &serde_json::Value) -> Result<bool> {
    let mut captures = records
        .as_array()
        .context("ordinary peer build captures are not an array")?
        .iter()
        .filter(|record| record["launch_capture"] == "fe.build-info.json");
    let capture = captures
        .next()
        .context("ordinary peer omitted its original FE build capture")?;
    ensure!(
        captures.next().is_none(),
        "ordinary peer repeats its FE build capture"
    );
    let info = &capture["build_info"];
    ensure!(
        info["schema_version"] == 1 && info["package"] == "novarocks-server",
        "ordinary peer FE build identity is invalid"
    );
    let mut owners = info["capabilities"]
        .as_array()
        .context("ordinary FE omitted owner capabilities")?
        .iter()
        .filter(|owner| owner["owner"] == "novarocks-coordinator");
    let owner = owners
        .next()
        .context("ordinary FE omitted application capabilities")?;
    ensure!(
        owners.next().is_none(),
        "ordinary FE repeats application capabilities"
    );
    let capabilities = owner["compiled_capabilities"]
        .as_array()
        .context("ordinary FE capabilities are invalid")?;
    ensure!(
        capabilities.iter().all(serde_json::Value::is_string),
        "ordinary FE capability is not a string"
    );
    Ok(capabilities
        .iter()
        .any(|capability| capability == "test-controls"))
}

fn ordinary_call_refusal_matches(message: &str, controls_compiled: bool) -> bool {
    if controls_compiled {
        message.contains("MV test CALL requires explicit authorization")
    } else {
        message.contains("unsupported") && message.contains("novarocks_imv_stateless_rebuild")
    }
}

#[derive(Default)]
struct DistributedBaseline {
    intent: SqlIntentOwner,
}

impl DistributedBaseline {
    fn run_ordinary_baseline(context: &mut ScenarioContext) -> Result<()> {
        use novarocks_cluster_harness::test_sessions::{ClusterTestSessionPlan, RoleSlot};

        let deadline = context.deadline();
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        let coordinator = plan.reserve_launch(RoleSlot::Coordinator)?;
        let backends = (0..REQUIRED_BACKENDS)
            .map(|index| plan.reserve_launch(RoleSlot::Backend(index)))
            .collect::<Result<Vec<_>>>()?;
        plan.authorize_ordinary_launch(&coordinator)?;
        for backend in &backends {
            plan.authorize_ordinary_launch(backend)?;
        }
        let mut peer = context.launch_peer_cluster_with_test_session(
            "ordinary-baseline",
            ScenarioLaunchConfig::default(),
            plan,
        )?;
        let primary = (|| -> Result<()> {
            ensure!(
                peer.be_count() == REQUIRED_BACKENDS,
                "ordinary baseline requires 1FE+3BE, got 1FE+{}BE",
                peer.be_count()
            );
            let controls_compiled =
                ordinary_coordinator_has_test_controls(&peer.build_information_evidence()?)?;
            let baseline = peer
                .query_execution_resource_snapshot()?
                .context("binary baseline peer did not expose the public query-resource oracle")?;
            context.action("captured binary artifact 1FE+3BE query-resource baseline");
            let query = (|| -> Result<()> {
                let mut session =
                    SqlSession::new(peer.sql_user(), peer.runtime().fe_trino_port, deadline)?;
                for level in ["package", "wipe"] {
                    let sql = format!(
                        "CALL test_control_probe.system.novarocks_imv_stateless_rebuild(\"table\" => 'ns.mv', level => '{level}')"
                    );
                    let case = format!("binary CALL {level}");
                    context.action(format!("ordinary baseline CASE={case} starting"));
                    match session.execute_observed(&sql, |phase, trace| {
                        eprintln!("ordinary baseline CASE={case} phase={phase} trace={trace:?}");
                    }) {
                        Err(StatementFailure::Trino(error)) => {
                            ensure!(
                                error.error_code == 65536
                                    && error.error_name == "GENERIC_INTERNAL_ERROR"
                                    && error.error_type == "INTERNAL_ERROR"
                                    && ordinary_call_refusal_matches(
                                        &error.message,
                                        controls_compiled
                                    ),
                                "ordinary test-only CALL returned another SQL failure: {error:?}"
                            );
                        }
                        Err(error) => {
                            return Err(anyhow::Error::new(error).context(format!(
                                "CASE={case}: binary test-only CALL did not return a public SQL error"
                            )));
                        }
                        Ok(_) => bail!("binary artifact accepted test-only {level} CALL"),
                    }
                }
                for ordinal in ["binary first", "binary second", "binary third"] {
                    context.action(format!("ordinary baseline CASE={ordinal} SELECT starting"));
                    let result = session
                        .execute_observed(BASELINE_QUERY, |phase, trace| {
                            eprintln!(
                                "ordinary baseline CASE={ordinal} SELECT phase={phase} trace={trace:?}"
                            );
                        })
                        .with_context(|| format!("CASE={ordinal} SELECT"))?;
                    assert_baseline_rows(&result, ordinal)?;
                }
                Ok(())
            })();
            let convergence = peer
                .await_query_execution_resource_convergence(&baseline, deadline)
                .context("await binary baseline public query-resource convergence");
            match (query, convergence) {
                (Ok(()), Ok(())) => {
                    ensure!(
                        Instant::now() < deadline,
                        "ordinary baseline original deadline expired before resource convergence completed"
                    );
                    context.action(
                        "ordinary artifact rejected package/wipe CALL through public SQL errors, then returned [1, 2] for all three baseline queries; all original statements reached terminal pages and query resources converged",
                    );
                    Ok(())
                }
                (Err(primary), Err(cleanup)) => {
                    bail!("{primary:#}; binary baseline resource convergence: {cleanup:#}")
                }
                (Err(error), _) | (_, Err(error)) => Err(error),
            }
        })();
        if primary.is_err() {
            peer.retain_runtime_artifacts();
        }
        let failure_logs = if primary.is_err() {
            match peer.failure_log_sources(REQUIRED_BACKENDS, 64 * 1024) {
                Ok(sources) => sources,
                Err(error) => {
                    eprintln!("ordinary baseline role-log source capture failed: {error:#}");
                    None
                }
            }
        } else {
            None
        };
        let failure_log_path = peer
            .runtime_dir()
            .join("ordinary-baseline-failure-role-logs.json");
        let cleanup = TestClusterOwner::shutdown(&mut peer);
        if let Some(sources) = failure_logs {
            let captured = (|| -> Result<()> {
                let captured = sources.capture(64 * 1024)?;
                let logs = captured
                    .logs
                    .into_iter()
                    .map(|log| {
                        serde_json::json!({
                            "name": log.name,
                            "original_bytes": log.original_bytes,
                            "contents": log.contents,
                        })
                    })
                    .collect::<Vec<_>>();
                std::fs::write(
                    &failure_log_path,
                    serde_json::to_vec_pretty(&serde_json::json!({
                        "backend_count": captured.backend_count,
                        "max_tail_bytes_per_role": 64 * 1024,
                        "logs": logs,
                    }))?,
                )?;
                Ok(())
            })();
            if let Err(error) = captured {
                eprintln!("ordinary baseline role-log artifact capture failed: {error:#}");
            }
        }
        match (primary, cleanup) {
            (Ok(()), Ok(())) => {
                context.action("binary baseline peer roles actually stopped and reaped");
                Ok(())
            }
            (Err(primary), Err(cleanup)) => {
                bail!("{primary:#}; binary baseline peer shutdown: {cleanup:#}")
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
        }
    }
}

impl Scenario for DistributedBaseline {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Task protocol attribution for the original SQL",
            ))
    }

    fn name(&self) -> &'static str {
        "task-lifecycle/distributed-baseline"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let plan = self.intent.freeze(
            (0..3).map(|_| observed_statement(BASELINE_QUERY)).collect(),
            &[],
            cluster_size,
            deadline,
        )?;
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        Self::run_ordinary_baseline(context)?;
        let baseline = resource_snapshot(context)?;
        context.action("captured query-resource baseline");

        let deadline = context.deadline();
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let mut snapshots = Vec::new();
        for (index, ordinal) in ["first", "second", "third"].into_iter().enumerate() {
            snapshots.push(run_observed_baseline(
                context,
                &mut session,
                &self.intent.take(index)?,
                ordinal,
            )?);
        }
        let [first, second, third] = snapshots.as_slice() else {
            unreachable!("exactly three selected baseline statements")
        };
        let snapshots = [first, second, third];
        assert_process_attribution(&snapshots)?;
        assert_process_attribution_diagnostics(context, &snapshots)?;
        context.action(format!(
            "verified three terminal snapshots share namespace=0x{:016x}, use consecutive sequence {}, {}, {}, and attempt=1",
            first.process_namespace,
            first.local_sequence,
            second.local_sequence,
            third.local_sequence,
        ));

        await_resource_convergence(context, &baseline)
    }
}

struct ClientAbandonment;

const CLIENT_IDLE_TIMEOUT: Duration = Duration::from_millis(3500);
const RENEWAL_WITNESS: Duration = Duration::from_secs(5);
const ACTIVE_TASKS: &str = "native_query_active_tasks";
const ABANDONMENT_QUERY: &str = "SELECT v FROM (SELECT sleep(30) AS v UNION ALL SELECT sleep(30) UNION ALL SELECT sleep(30)) t ORDER BY v";

impl Scenario for ClientAbandonment {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.cancel",
            secondary: &["trino.protocol"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::DuringExecution(
                "Trino continuation renewal, attributed remote Task, abandonment and resource convergence",
            ))
    }

    fn name(&self) -> &'static str {
        "query-cancel/client-abandonment"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "query.client.timeout",
            format!("{}ms", CLIENT_IDLE_TIMEOUT.as_millis()),
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        // The shared actor captures full responses. Keep bearer continuations
        // private and publish only the observations recorded by this scenario.
        let private_http = tempfile::tempdir_in(context.runtime_dir())?;
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            private_http.path(),
        )?;
        let run = AbandonmentRun {
            actor,
            origin: Instant::now(),
            events: Mutex::default(),
        };
        let mut registered_uri = None;
        let mut running_uri = None;
        let mut baseline = None;
        let outcome = (|| {
            let initial = AbandonmentBaseline::idle(context, &run, "initial")?;
            baseline = Some(initial);
            run.registered_expiry(context, &mut registered_uri)?;
            let initial = baseline.as_ref().expect("initial baseline captured");
            initial.converge(context, &run, "after-post-only")?;
            let executing = AbandonmentBaseline::idle(context, &run, "before-renewal")?;
            ensure!(
                executing.launches == initial.launches,
                "role identities changed between abandonment phases"
            );
            baseline = Some(executing);
            run.executing_abandonment(
                context,
                baseline.as_ref().expect("execution baseline captured"),
                &mut running_uri,
            )
        })();

        let registered_cancel = run.cancel("cleanup-post-only", registered_uri);
        let running_cancel = run.cancel("cleanup-renewal", running_uri);
        let private_cleanup = private_http.close();
        // Persist the request history before any potentially lengthy cleanup wait.
        let retained = run.write(context);
        let convergence = baseline.as_ref().map_or(Ok(()), |baseline| {
            baseline.converge(context, &run, "after-renewal")
        });
        let final_evidence = run.write(context);
        if outcome.is_err()
            || registered_cancel.is_err()
            || running_cancel.is_err()
            || convergence.is_err()
            || private_cleanup.is_err()
            || retained.is_err()
            || final_evidence.is_err()
        {
            bail!(
                "Trino abandonment failed: outcome={outcome:?}, post_only_cancel={registered_cancel:?}, running_cancel={running_cancel:?}, convergence={convergence:?}, private_capture_cleanup={private_cleanup:?}, evidence={retained:?}, final_evidence={final_evidence:?}"
            );
        }
        context
            .action("verified original query renewal, remote execution, abandonment and recovery");
        Ok(())
    }
}

struct AbandonmentBaseline {
    launches: Vec<ProcessLaunchIdentity>,
    resources: QueryExecutionResourceSnapshot,
    registry: Observation,
}

impl AbandonmentBaseline {
    fn idle(context: &mut ScenarioContext, trace: &AbandonmentRun, phase: &str) -> Result<Self> {
        let launches = trace.roles(context, phase)?;
        let worker_ids = launches
            .iter()
            .skip(1)
            .filter_map(|launch| launch.ready.as_ref().map(|ready| &ready.process_id))
            .collect::<BTreeSet<_>>();
        let resources = trace.resources(context, phase)?;
        let (registry, _) = trace.registry(context, phase, None)?;
        ensure!(
            launches.len() == REQUIRED_BACKENDS + 1
                && worker_ids.len() == REQUIRED_BACKENDS
                && resources.fe_running
                && resources.backends.len() == REQUIRED_BACKENDS
                && resources
                    .backends
                    .iter()
                    .enumerate()
                    .all(|(index, backend)| {
                        backend.index == index
                            && backend.process_running
                            && backend.resources.values().all(|&value| value == 0.0)
                    })
                && registry.active == 0,
            "abandonment requires an idle FE and all three workers"
        );
        Ok(Self {
            launches,
            resources,
            registry,
        })
    }

    fn converge(
        &self,
        context: &mut ScenarioContext,
        trace: &AbandonmentRun,
        phase: &str,
    ) -> Result<()> {
        loop {
            let current = trace.resources(context, phase)?;
            ensure!(
                current.fe_running
                    && current.backends.len() == REQUIRED_BACKENDS
                    && current
                        .backends
                        .iter()
                        .all(|backend| backend.process_running),
                "an original role is not live during abandonment cleanup"
            );
            if current == self.resources {
                break;
            }
            thread::sleep(
                context
                    .remaining("await exact abandonment resource baseline")?
                    .min(RESOURCE_POLL_INTERVAL),
            );
        }
        let launches = trace.roles(context, phase)?;
        ensure!(
            launches == self.launches,
            "an original role was replaced during abandonment"
        );
        Ok(())
    }
}

struct AbandonmentRun {
    actor: TrinoClient,
    origin: Instant,
    events: Mutex<Vec<Value>>,
}

impl AbandonmentRun {
    fn record(&self, event: &str, phase: &str, sent: Instant, returned: Instant, observed: Value) {
        let entry = json!({
            "event": event,
            "phase": phase,
            "sent_us": sent.duration_since(self.origin).as_micros(),
            "returned_us": returned.duration_since(self.origin).as_micros(),
            "observed": observed,
        });
        self.events
            .lock()
            .expect("abandonment evidence")
            .push(entry);
    }

    fn http(
        &self,
        phase: &str,
        uri: Option<&str>,
        send: impl FnOnce() -> Result<RawResponse>,
    ) -> Result<(RawResponse, Instant, Instant)> {
        let sent = Instant::now();
        let response = send();
        let returned = Instant::now();
        let body = response
            .as_ref()
            .ok()
            .and_then(|response| response.json().ok());
        self.record("http", phase, sent, returned, json!({
            "status": response.as_ref().ok().map(|response| response.status),
            "requested_continuation_sha256": uri.map(continuation_digest),
            "next_continuation_sha256": body.as_ref().and_then(|body| body["nextUri"].as_str().map(continuation_digest)),
            "next_page_token": body.as_ref().and_then(|body| body["nextUri"].as_str())
                .and_then(|uri| uri.rsplit_once('/')).and_then(|(_, token)| token.parse::<u64>().ok()),
            "query_id": body.as_ref().and_then(|body| body["id"].as_str()),
            "query_state": body.as_ref().and_then(|body| body["stats"]["state"].as_str()),
            "error": body.as_ref().and_then(|body| body.get("error")).map(|error| json!({
                "code": error["errorCode"], "name": error["errorName"], "type": error["errorType"],
            })),
        }));
        Ok((response?, sent, returned))
    }

    fn registry(
        &self,
        context: &mut ScenarioContext,
        phase: &str,
        last_get: Option<Instant>,
    ) -> Result<(Observation, Instant)> {
        let sent = Instant::now();
        let result = timed_observation(context, phase);
        let returned = result
            .as_ref()
            .map_or_else(|_| Instant::now(), |(_, returned)| *returned);
        self.record(
            "registry",
            phase,
            sent,
            returned,
            json!({
                "crosses_timeout": last_get.is_some_and(|get| {
                    sent.duration_since(get) < CLIENT_IDLE_TIMEOUT
                        && returned.duration_since(get) >= CLIENT_IDLE_TIMEOUT
                }),
                "counters": result.as_ref().ok().map(|(snapshot, _)| snapshot),
            }),
        );
        result
    }

    fn roles(&self, context: &ScenarioContext, phase: &str) -> Result<Vec<ProcessLaunchIdentity>> {
        let sent = Instant::now();
        let launches = context.recheck_live_process_launch_identities();
        self.record(
            "roles",
            phase,
            sent,
            Instant::now(),
            json!(launches.as_ref().ok()),
        );
        launches
    }

    fn resources(
        &self,
        context: &mut ScenarioContext,
        phase: &str,
    ) -> Result<QueryExecutionResourceSnapshot> {
        let sent = Instant::now();
        let result = resource_snapshot(context);
        self.record(
            "resources",
            phase,
            sent,
            Instant::now(),
            json!(result.as_ref().ok()),
        );
        result
    }

    fn write(&self, context: &ScenarioContext) -> Result<()> {
        std::fs::write(
            context.scenario_root().join("abandonment-clock.json"),
            serde_json::to_vec_pretty(&json!({
                "timeout_ms": CLIENT_IDLE_TIMEOUT.as_millis(),
                "renewal_minimum_ms": RENEWAL_WITNESS.as_millis(),
                "events": self.events.lock().expect("abandonment evidence").as_slice(),
            }))?,
        )
        .context("retain redacted abandonment observations")
    }

    fn remember_uri(&self, page: &Value, id: &str, live_uri: &mut Option<String>) -> Result<u64> {
        let next = page["nextUri"]
            .as_str()
            .context("Trino page omitted the next continuation")?;
        let prefix = format!("{}/v1/statement/executing/{id}/", self.actor.base());
        let (slug, token) = next
            .strip_prefix(&prefix)
            .and_then(|path| path.split_once('/'))
            .context("continuation does not identify the original coordinator and query")?;
        ensure!(
            !slug.is_empty() && slug.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "continuation does not carry an original query slug"
        );
        let token: u64 = token
            .parse()
            .context("continuation has an invalid page token")?;
        if let Some(previous) = live_uri.as_deref() {
            let (previous_query, previous_token) = previous
                .rsplit_once('/')
                .context("invalid previous continuation")?;
            let (next_query, _) = next.rsplit_once('/').context("invalid next continuation")?;
            ensure!(
                previous_query == next_query
                    && previous_token.parse::<u64>()?.checked_add(1) == Some(token),
                "original continuation did not advance"
            );
        }
        *live_uri = Some(next.to_owned());
        Ok(token)
    }

    fn post(
        &self,
        phase: &str,
        sql: &str,
        live_uri: &mut Option<String>,
    ) -> Result<(RawResponse, Instant)> {
        let (response, _, returned) = self.http(phase, None, || self.actor.submit(sql))?;
        ensure!(
            response.status == 200,
            "Trino POST returned HTTP {}",
            response.status
        );
        let page = response.json()?;
        let id = page["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("original POST omitted query id")?;
        let token = self.remember_uri(&page, id, live_uri)?;
        ensure!(
            token == 0 && page["stats"]["state"] == "QUEUED" && page.get("error").is_none(),
            "original POST did not return its registered continuation"
        );
        Ok((response, returned))
    }

    fn cancel(&self, phase: &str, uri: Option<String>) -> Result<()> {
        if let Some(uri) = uri.as_deref() {
            let (response, _, _) = self.http(phase, Some(uri), || self.actor.delete(uri))?;
            ensure!(
                response.status == 204,
                "cleanup DELETE returned HTTP {}",
                response.status
            );
        }
        Ok(())
    }

    fn registered_expiry(
        &self,
        context: &mut ScenarioContext,
        live_uri: &mut Option<String>,
    ) -> Result<()> {
        let (_, returned) = self.post("post-only-submit", "SELECT 1", live_uri)?;
        let due = returned + CLIENT_IDLE_TIMEOUT + Duration::from_millis(300);
        let wait = due.saturating_duration_since(Instant::now());
        ensure!(
            context.remaining("await POST-only expiry")? > wait,
            "POST-only expiry exceeds case budget"
        );
        thread::sleep(wait);
        let uri = live_uri
            .as_deref()
            .context("missing registered continuation")?;
        let (response, sent, _) =
            self.http("post-only-first-get", Some(uri), || self.actor.get(uri))?;
        ensure!(
            sent >= due && response.status == 404,
            "registered query did not expire to HTTP 404"
        );
        ensure!(
            self.registry(context, "post-only-expired", None)?.0.active == 0,
            "registered query held active execution after expiry"
        );
        *live_uri = None;
        Ok(())
    }

    fn executing_abandonment(
        &self,
        context: &mut ScenarioContext,
        baseline: &AbandonmentBaseline,
        live_uri: &mut Option<String>,
    ) -> Result<()> {
        let (post, _) = self.post("renewal-submit", ABANDONMENT_QUERY, live_uri)?;
        let details = self.actor.bind_query_details(&post)?;
        let last_get = self.renew_until_remote_work(context, &details, baseline, live_uri)?;
        let latest = CLIENT_IDLE_TIMEOUT + IO_TIMEOUT_CAP;
        let mut active_before_timeout = false;
        loop {
            context.remaining("observe abandoned query settlement")?;
            let (current, returned) = self.registry(context, "idle", Some(last_get))?;
            let elapsed = returned.duration_since(last_get);
            if current.active == 0 {
                ensure!(
                    active_before_timeout && (CLIENT_IDLE_TIMEOUT..=latest).contains(&elapsed),
                    "first idle settlement observation was outside the original timeout window at {elapsed:?}"
                );
                let expected = Observation {
                    abandoned: baseline.registry.abandoned + 1,
                    ..baseline.registry.clone()
                };
                ensure!(
                    current == expected,
                    "invalid abandonment settlement: {current:?}; expected {expected:?}"
                );
                break;
            }
            require_active_abandonment(&current, &baseline.registry)?;
            active_before_timeout |= elapsed < CLIENT_IDLE_TIMEOUT;
            ensure!(
                elapsed < latest,
                "original query exceeded its abandonment observation window"
            );
            thread::sleep(
                context
                    .remaining("await abandoned query")?
                    .min(RESOURCE_POLL_INTERVAL),
            );
        }
        let uri = live_uri
            .as_deref()
            .context("missing unvisited continuation after renewal")?;
        let (terminal, _, _) =
            self.http("abandoned-terminal", Some(uri), || self.actor.get(uri))?;
        let page =
            require_error(&terminal, (2, "ABANDONED_QUERY", "USER_ERROR")).map_err(|_| {
                anyhow::anyhow!(
                    "original continuation did not return the typed abandonment terminal"
                )
            })?;
        ensure!(
            page["id"] == details.id(),
            "abandonment changed the original query id"
        );
        *live_uri = None;
        Ok(())
    }

    fn renew_until_remote_work(
        &self,
        context: &mut ScenarioContext,
        details: &QueryDetails,
        baseline: &AbandonmentBaseline,
        live_uri: &mut Option<String>,
    ) -> Result<Instant> {
        // Keep taking original continuations while the main thread samples all roles.
        let (first_page, active) = mpsc::channel();
        let (notify, attributed) = mpsc::channel();
        thread::scope(|scope| -> Result<Instant> {
            let pager = thread::Builder::new()
                .name("abandonment-pagination".into())
                .spawn_scoped(scope, || {
                    self.read_renewal_pages(details.id(), live_uri, first_page, attributed)
                })
                .context("start the original query pager")?;
            let witness = (|| -> Result<()> {
                active
                    .recv_timeout(context.remaining("await first active continuation")?)
                    .context("first active continuation was not available")?;
                require_active_abandonment(
                    &self.registry(context, "renewing", None)?.0,
                    &baseline.registry,
                )?;
                require_original_statement_held(context, "abandonment-renewing")?;
                loop {
                    ensure!(
                        !pager.is_finished(),
                        "query stopped renewing before remote Task attribution"
                    );
                    if self.observe_task(context, details, baseline)? {
                        notify
                            .send(())
                            .context("pager exited during remote Task attribution")?;
                        return Ok(());
                    }
                    thread::sleep(
                        context
                            .remaining("attribute original remote Task")?
                            .min(RESOURCE_POLL_INTERVAL),
                    );
                }
            })();
            drop(notify);
            let renewal = pager
                .join()
                .map_err(|_| anyhow::anyhow!("original query pager panicked"))
                .and_then(|result| result);
            match (renewal, witness) {
                (Ok(final_get), Ok(())) => Ok(final_get),
                (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
                (Err(renewal), Err(witness)) => bail!(
                    "query renewal failed: {renewal:#}; remote-work witness failed: {witness:#}"
                ),
            }
        })
    }

    fn read_renewal_pages(
        &self,
        query_id: &str,
        live_uri: &mut Option<String>,
        first_page: mpsc::Sender<()>,
        attributed: mpsc::Receiver<()>,
    ) -> Result<Instant> {
        let mut first = None;
        let mut remote_work_seen = false;
        loop {
            if !remote_work_seen {
                match attributed.try_recv() {
                    Ok(()) => remote_work_seen = true,
                    Err(mpsc::TryRecvError::Empty) => {}
                    Err(mpsc::TryRecvError::Disconnected) => {
                        bail!("remote-work observation failed")
                    }
                }
            }
            let uri = live_uri
                .as_deref()
                .context("missing original continuation")?;
            let (response, sent, returned) =
                self.http("renewal-get", Some(uri), || self.actor.get(uri))?;
            ensure!(
                response.status == 200,
                "renewal GET returned HTTP {}",
                response.status
            );
            let page = response.json()?;
            ensure!(
                page["id"] == query_id,
                "renewal changed the original query id"
            );
            if page["nextUri"].is_null()
                && (page.get("error").is_some() || page["stats"]["state"] == "FINISHED")
            {
                *live_uri = None;
                bail!("original query reached a terminal page during renewal");
            }
            self.remember_uri(&page, query_id, live_uri)?;
            ensure!(
                page["stats"]["state"] == "RUNNING"
                    && page.get("error").is_none()
                    && page.get("data").is_none(),
                "renewal did not return an error-free activity page"
            );
            if first.is_none() {
                first = Some(returned);
                first_page
                    .send(())
                    .context("active continuation observer exited")?;
            }
            if remote_work_seen
                && sent.saturating_duration_since(first.expect("first activity page"))
                    >= RENEWAL_WITNESS
            {
                return Ok(sent);
            }
        }
    }

    fn observe_task(
        &self,
        context: &mut ScenarioContext,
        details: &QueryDetails,
        baseline: &AbandonmentBaseline,
    ) -> Result<bool> {
        let query_sent = Instant::now();
        let response = details.read(None);
        let query_returned = Instant::now();
        let detail = response
            .as_ref()
            .ok()
            .and_then(|response| response.json().ok());
        let tasks = detail
            .as_ref()
            .into_iter()
            .flat_map(query_detail_tasks)
            .filter_map(|task| {
                let worker = task["backendProcessId"].as_str()?;
                let task_id = task["taskId"].as_u64()?;
                (task_id != 0 && task["acceptance"] == "accepted").then_some((worker, task_id))
            })
            .collect::<Vec<_>>();
        self.record(
            "query-detail",
            "running-task",
            query_sent,
            query_returned,
            json!({
                "query_id": details.id(),
                "status": response.as_ref().ok().map(|response| response.status),
                "state": detail.as_ref().map(|detail| &detail["state"]),
                "accepted_tasks": tasks,
            }),
        );
        let response = response?;
        ensure!(
            response.status == 200,
            "original query detail returned HTTP {}",
            response.status
        );
        let detail = detail.as_ref().context("decode original query detail")?;
        if detail["state"] != "RUNNING" {
            return Ok(false);
        }
        let resources = self.resources(context, "running-task")?;
        for (worker, task_id) in tasks {
            // Launch order is coordinator followed by workers in resource-index order.
            // The harness binds each worker's canonical READY id to its managed PID.
            let Some(index) = baseline.launches[1..].iter().position(|launch| {
                launch
                    .ready
                    .as_ref()
                    .is_some_and(|ready| ready.process_id == worker)
            }) else {
                continue;
            };
            let backend = resources
                .backends
                .get(index)
                .context("matched worker resource sample is absent")?;
            let active = *backend
                .resources
                .get(ACTIVE_TASKS)
                .context("matched worker task gauge is absent")?;
            let before = *baseline.resources.backends[index]
                .resources
                .get(ACTIVE_TASKS)
                .context("baseline worker task gauge is absent")?;
            if backend.index != index || !backend.process_running || active <= before {
                continue;
            }
            ensure!(
                self.roles(context, "running-task")? == baseline.launches,
                "worker identity changed during remote Task attribution"
            );
            self.record(
                "attribution",
                "running-task",
                query_sent,
                Instant::now(),
                json!({
                    "query_id": details.id(), "task_id": task_id, "backend_process_id": worker,
                    "backend_index": index, "baseline_active_tasks": before, "active_tasks": active,
                }),
            );
            return Ok(true);
        }
        Ok(false)
    }
}

fn continuation_digest(uri: &str) -> String {
    format!("{:x}", Sha256::digest(uri.as_bytes()))
}

fn require_active_abandonment(current: &Observation, baseline: &Observation) -> Result<()> {
    let expected = Observation {
        active: 1,
        ..baseline.clone()
    };
    ensure!(
        *current == expected,
        "original query did not remain solely active: {current:?}; expected {expected:?}"
    );
    Ok(())
}

struct QueryTimeout;

impl Scenario for QueryTimeout {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.timeout")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::DuringExecution(
                "original SQL deadline and resource convergence",
            ))
    }

    fn name(&self) -> &'static str {
        "query-timeout/statement-deadline"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_snapshot(context)?;
        context.action("captured query-resource baseline");

        let deadline = Instant::now() + bounded_io_timeout(context, "Trino lifecycle timeout")?;
        let mut actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            deadline,
            &context.scenario_root().join("timeout-http"),
        )?;
        let mut live_uri = None;
        let outcome = (|| -> Result<()> {
            set_query_timeout(&mut actor, 1, &mut live_uri)?;
            let post = actor.submit(NID2_FENCE_QUERY)?;
            live_uri = post.next_uri()?;
            let submitted = post.assert_success()?;
            let id = submitted["id"]
                .as_str()
                .context("POST omitted query identity")?;
            let first = live_uri.as_deref().context("POST omitted nextUri")?;
            // The first GET starts execution and can wait as long as this query's
            // deadline. Observe its resources while the original GET runs.
            let (first_page, activity) = thread::scope(|scope| {
                let get = scope.spawn(|| actor.get(first));
                let activity = (|| -> Result<_> {
                    while !get.is_finished() {
                        let snapshot = resource_snapshot(context)?;
                        if snapshot != baseline && !get.is_finished() {
                            return Ok(snapshot);
                        }
                        thread::sleep(RESOURCE_POLL_INTERVAL);
                    }
                    bail!("initial GET completed before observing in-flight resources");
                })();
                (get.join(), activity)
            });
            let mut page = first_page.map_err(|_| anyhow::anyhow!("initial GET panicked"))??;
            live_uri = page.next_uri()?;
            let activity = activity?;
            std::fs::write(
                context.scenario_root().join("timeout-activity.txt"),
                format!("baseline={baseline:#?}\nin_flight={activity:#?}\n"),
            )?;
            context.action("observed in-flight distributed query resources before timeout");
            loop {
                let value = page.json()?;
                ensure!(
                    value["id"] == id,
                    "Trino continuation changed the original query id"
                );
                if let Some(uri) = live_uri.as_deref() {
                    page.assert_success()?;
                    ensure!(
                        value.get("data").is_none(),
                        "query produced data before its original deadline"
                    );
                    page = actor.get(uri)?;
                    live_uri = page.next_uri()?;
                } else {
                    require_error(
                        &page,
                        (131075, "EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES"),
                    )?;
                    break;
                }
            }
            Ok(())
        })();
        let cleanup = cancel_live_trino_query(&actor, live_uri.as_deref());
        let convergence = await_resource_convergence(context, &baseline);
        if outcome.is_err() || cleanup.is_err() || convergence.is_err() {
            bail!(
                "Trino lifecycle timeout failed: outcome={outcome:?}, cleanup={cleanup:?}, convergence={convergence:?}"
            );
        }
        Ok(())
    }
}

fn cancel_live_trino_query(actor: &TrinoClient, live_uri: Option<&str>) -> Result<()> {
    if let Some(uri) = live_uri {
        let response = actor.delete(uri)?;
        ensure!(
            response.status == 204,
            "cleanup DELETE returned {}",
            response.status
        );
    }
    Ok(())
}

/// A read may replace its attempt only before it has made any result visible.
///
/// This case stops continuation requests after the first empty Trino page
/// until the selected BE has exited. A fresh task-create marker is the admission witness:
/// it identifies the process that accepted this exact in-flight attempt without
/// guessing a scheduler placement. The slow expression is workload, not the
/// oracle; the marker is what orders the kill after task admission.
#[derive(Default)]
struct NoEffectReadAfterBackendExit {
    intent: SqlIntentOwner,
}

impl Scenario for NoEffectReadAfterBackendExit {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "original Task Create observation and worker exit recovery identity",
            ))
    }

    fn name(&self) -> &'static str {
        "query-recovery/no-effect-read-after-worker-exit"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let statement = StatementSpec {
            sql: NID2_FENCE_QUERY.into(),
            faults: vec![],
            observations: (0..REQUIRED_BACKENDS)
                .flat_map(|index| {
                    [1, 2].map(move |attempt| {
                        (
                            index,
                            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                            Some(attempt),
                        )
                    })
                })
                .collect(),
        };
        Ok(Some(self.intent.freeze(
            vec![statement],
            &[0, 1, 2],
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

        use super::paimon::scan_statement_actor::combine;

        let deadline = context.deadline();
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            deadline,
            &context.scenario_root().join("no-effect-recovery-http"),
        )?;
        let selected = self.intent.take(0)?;
        let post = actor.submit(NID2_FENCE_QUERY)?;
        let mut live = post.next_uri()?;
        let armed = (|| -> Result<_> {
            let value = post.assert_success()?;
            let id = value["id"]
                .as_str()
                .context("POST omitted query identity")?;
            ensure!(live.is_some(), "POST omitted first continuation");
            let observation = selected.arm_client_query(context, id, NID2_FENCE_QUERY)?;
            Ok((id.to_owned(), observation))
        })();
        let (id, observation) = match armed {
            Ok(armed) => armed,
            Err(error) => {
                return combine(Err(error), cancel_live_trino_query(&actor, live.as_deref()));
            }
        };

        let recovery = (|| -> Result<_> {
            let initial = actor.get(live.as_deref().context("missing first continuation")?)?;
            live = initial.next_uri()?;
            let value = initial.assert_success()?;
            ensure!(
                value["id"] == id && value.get("data").is_none() && live.is_some(),
                "first GET did not preserve the original running query without visible rows"
            );
            let target = await_fresh_task_create(context, &create_counts)?;
            context.action(format!(
                "observed a fresh TaskCreate for the original unread query on BE[{target}]"
            ));
            context
                .handle()
                .kill_be(target)
                .with_context(|| format!("kill admitted BE[{target}] without restarting it"))?;
            await_backend_exit(context, target)?;
            context.action(format!(
                "confirmed BE[{target}] exited before fetching any result rows"
            ));

            let mut rows = 0;
            while let Some(uri) = live.as_deref() {
                let page = actor.get(uri)?;
                let value = page.assert_success()?;
                ensure!(
                    value["id"] == id,
                    "recovery changed the original Trino query identity"
                );
                live = page.next_uri()?;
                if let Some(data) = value.get("data") {
                    let columns = &value["columns"];
                    ensure!(
                        columns.as_array().is_some_and(|columns| columns.len() == 1)
                            && columns[0]["name"] == "v"
                            && columns[0]["typeSignature"]["rawType"] == "boolean"
                            && columns[0]["typeSignature"]["arguments"] == serde_json::json!([]),
                        "recovered read changed its boolean result declaration"
                    );
                    for row in data.as_array().context("invalid recovered data array")? {
                        ensure!(
                            *row == serde_json::json!([true]),
                            "invalid recovered row: {row}"
                        );
                        rows += 1;
                    }
                }
                if live.is_none() {
                    ensure!(
                        value["stats"]["state"] == "FINISHED"
                            && value.get("data").is_none()
                            && value.get("updateType").is_none()
                            && value.get("updateCount").is_none(),
                        "recovered read did not reach a successful query terminal"
                    );
                }
            }
            ensure!(
                rows == 2,
                "recovered read returned {rows} rows instead of two"
            );
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
            std::fs::write(
                context
                    .scenario_root()
                    .join("no-effect-recovery-terminal.txt"),
                format!("{terminal:#?}\n"),
            )?;
            Ok((target, terminal))
        })();
        let cancelled = cancel_live_trino_query(&actor, live.as_deref());
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let (target, terminal) = combine(recovery, combine(cancelled, drained))?;
        ensure!(
            terminal.attempt_id == 2,
            "no-effect read after BE exit must complete on replacement attempt 2, got attempt {}",
            terminal.attempt_id
        );
        let participants = task_evidence::assert_query_completed_across_boundary(
            context,
            &terminal,
            "no-effect read after BE exit",
        )?;
        ensure!(
            !participants.contains(&target),
            "replacement attempt unexpectedly completed through exited BE[{target}]: {participants:?}"
        );
        context.action(format!(
            "verified unread no-effect read completed as attempt=2 on remaining task participants {participants:?}"
        ));

        await_resource_convergence(context, &baseline)?;
        let deadline = context.deadline();
        context
            .handle()
            .restart_be_until(target, deadline)
            .with_context(|| format!("restore BE[{target}] after no-restart recovery assertion"))?;
        context.action(format!(
            "restored BE[{target}] only after the no-restart recovery assertion completed"
        ));
        Ok(())
    }
}

/// Waits until some backend logged `marker` carrying one of `tokens`.
///
/// The marker name and the token have to come from the same line, so the
/// evidence is one emission of this scenario's own arming rather than a marker
/// from an earlier case standing next to a token from this one.
pub(super) fn await_token_scoped_marker(
    context: &mut ScenarioContext,
    marker: &str,
    tokens: &[String],
) -> Result<usize> {
    let needles = tokens
        .iter()
        .map(|token| format!("token={token}"))
        .collect::<Vec<_>>();
    loop {
        for backend_index in 0..context.handle().be_count() {
            let log = context
                .handle()
                .be_log_contents(backend_index)
                .with_context(|| format!("read BE[{backend_index}] log for {marker}"))?;
            if log.lines().any(|line| {
                line.contains(marker) && needles.iter().any(|needle| line.contains(needle))
            }) {
                return Ok(backend_index);
            }
        }
        let remaining = context.remaining(&format!(
            "observe {marker} carrying one of this arming's tokens {tokens:?}"
        ))?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

/// Finds the BE that admitted a task after this scenario captured its own log
/// counts. The marker is emitted only after the backend has accepted the
/// CreateTask operation, so a returned index is an actual participant rather
/// than a scheduler prediction.
pub(super) fn await_fresh_task_create(
    context: &mut ScenarioContext,
    baseline_counts: &[usize],
) -> Result<usize> {
    loop {
        for (index, baseline) in baseline_counts.iter().copied().enumerate() {
            let current = context
                .handle()
                .be_log_count(index, novarocks_observation_markers::TASK_CREATE_APPLIED)
                .with_context(|| format!("read TaskCreate evidence from BE[{index}]"))?;
            if current > baseline {
                return Ok(index);
            }
        }
        let remaining =
            context.remaining("observe a fresh TaskCreate admission for the unread read")?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

pub(super) fn await_backend_exit(context: &mut ScenarioContext, target: usize) -> Result<()> {
    loop {
        let snapshot = resource_snapshot(context)?;
        let backend = snapshot
            .backends
            .get(target)
            .with_context(|| format!("resource snapshot omitted BE[{target}]"))?;
        if !backend.process_running {
            return Ok(());
        }
        let remaining = context.remaining(&format!("observe BE[{target}] process exit"))?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

/// The delayed read returns two `sleep(10)` values. We intentionally begin
/// reading only after the BE exit above, so this validates both result delivery
/// and that no result became visible before recovery was required.
fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let actual = context.handle().be_count();
    ensure!(
        actual == REQUIRED_BACKENDS,
        "{} requires 1FE+3BE, but the runner launched 1FE+{actual}BE",
        context.name()
    );
    context.action("verified 1FE+3BE topology");
    Ok(())
}

pub(super) fn resource_snapshot(
    context: &mut ScenarioContext,
) -> Result<QueryExecutionResourceSnapshot> {
    context
        .handle()
        .query_execution_resource_snapshot()?
        .context("cross-process harness did not expose the query-resource oracle")
}

fn assert_baseline_rows(result: &StatementResult, ordinal: &str) -> Result<()> {
    ensure!(
        sql::integer_column(result)? == [1, 2],
        "{ordinal} distributed baseline returned unexpected rows: {:?}",
        result.rows
    );
    Ok(())
}

fn run_observed_baseline(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    selected: &SelectedStatement,
    ordinal: &str,
) -> Result<QueryLifecycleStructuredSnapshot> {
    use super::paimon::scan_statement_actor::combine;

    let deadline = context.deadline();
    let pending = session.submit(BASELINE_QUERY)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, BASELINE_QUERY)?;
    let result = session.run_pending(pending);
    let cancelled = if matches!(&result, Err(error) if !matches!(error, StatementFailure::Trino(_)))
    {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    let primary = (|| -> Result<_> {
        assert_baseline_rows(&result?, ordinal)?;
        context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)
    })();
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    combine(primary, combine(cancelled, drained))
}

fn assert_process_attribution(snapshots: &[&QueryLifecycleStructuredSnapshot]) -> Result<()> {
    ensure!(
        !snapshots.is_empty(),
        "attribution requires at least one snapshot"
    );
    for pair in snapshots.windows(2) {
        let previous = pair[0];
        let next = pair[1];
        ensure!(
            previous.process_namespace == next.process_namespace,
            "consecutive baseline queries changed process namespace: previous=0x{:016x}, next=0x{:016x}",
            previous.process_namespace,
            next.process_namespace,
        );
        ensure!(
            previous.local_sequence.checked_add(1) == Some(next.local_sequence),
            "consecutive baseline query sequences are not adjacent: previous={}, next={}",
            previous.local_sequence,
            next.local_sequence,
        );
    }
    for (ordinal, snapshot) in snapshots.iter().enumerate() {
        let ordinal = ordinal + 1;
        ensure!(
            snapshot.attempt_id == 1,
            "baseline query {ordinal} used unexpected attempt id {}",
            snapshot.attempt_id
        );
        // Three participant-outcome assertions stood here: the list was not
        // empty, it held no more entries than the topology, and every entry
        // was a positive proof. All three are retired rather than restated,
        // because their subject no longer exists: the task protocol mints no
        // `ParticipantTerminalOutcome` at all, and the coordinator deliberately
        // publishes an empty list instead of inventing proofs the protocol
        // never made (ADR-0135). What they were proving -- that a backend
        // really executed the attempt and its work completed -- is now proved
        // per query by `assert_query_completed_across_boundary`, from the
        // establish and release receipts and the coordinator's own report that
        // every placed context answered.
    }
    ensure!(
        snapshots.len() >= 2,
        "attribution acceptance requires at least two consecutive queries"
    );
    Ok(())
}

fn assert_process_attribution_diagnostics(
    context: &mut ScenarioContext,
    snapshots: &[&QueryLifecycleStructuredSnapshot],
) -> Result<()> {
    let snapshot = snapshots
        .last()
        .context("attribution diagnostics require at least one snapshot")?;
    let namespace = format!("0x{:016x}", snapshot.process_namespace);
    let namespace_field = format!("query_process_namespace={namespace}");
    let startup_message = novarocks_observation_markers::QUERY_PROCESS_NAMESPACE;
    let startup_count = context.handle().fe_log_count(startup_message)?;
    ensure!(
        startup_count == 1,
        "expected exactly one FE process namespace startup publication, found {startup_count}"
    );
    ensure!(
        context
            .handle()
            .fe_log_contents()?
            .contains(&namespace_field),
        "FE startup diagnostics did not publish {namespace_field}"
    );
    // A per-backend loop over `NOVAROCKS_QUERY_INIT_APPLIED` and
    // `query_process_namespace=<namespace>` stood here. Both were emitted only
    // by the retired lifecycle registry, so neither has a producer on the task
    // path, and neither can be restated as an all-three-backends fact: a query
    // context is established only where the scheduler placed a task, and this
    // baseline query -- constant rows, no scan, no splits -- places tasks on
    // one backend. The loop also matched the whole accumulated log, so it
    // never actually attributed a marker to this query.
    //
    // The replacement is scoped to the attempt instead of to the cluster.
    // Backend markers carry the execution identity, whose high and low halves
    // are the namespace and local sequence the coordinator published, so an
    // establish admitted under this identity is the same cross-process
    // attribution fact the retired `namespace_field` assertion was making --
    // now provably about this query.
    //
    // Checked for every baseline query rather than only the last, because the
    // retired participant-outcome assertions it replaces also ran per query.
    let mut backends = BTreeSet::new();
    for (ordinal, snapshot) in snapshots.iter().enumerate() {
        backends.extend(task_evidence::assert_query_completed_across_boundary(
            context,
            snapshot,
            &format!("baseline query {}", ordinal + 1),
        )?);
    }
    context.action(format!(
        "verified one FE startup namespace publication for {namespace} and matching task-protocol \
         attribution on the backends that ran the attempts: {backends:?}"
    ));
    Ok(())
}

fn await_resource_activity(
    context: &mut ScenarioContext,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    loop {
        if resource_snapshot(context)? != *baseline {
            return Ok(());
        }
        let remaining = context.remaining("observe in-flight distributed query resources")?;
        thread::sleep(remaining.min(RESOURCE_POLL_INTERVAL));
    }
}

pub(super) fn await_resource_convergence(
    context: &mut ScenarioContext,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    let deadline = context.deadline();
    context
        .handle()
        .await_query_execution_resource_convergence(baseline, deadline)
        .context("await query-resource convergence after terminal lifecycle outcome")?;
    context.action("verified query resources converged after the terminal lifecycle outcome");
    Ok(())
}

fn bounded_io_timeout(context: &ScenarioContext, operation: &str) -> Result<Duration> {
    Ok(context.remaining(operation)?.min(IO_TIMEOUT_CAP))
}

#[cfg(test)]
mod ordinary_call_authorization_tests {
    use super::*;

    fn captures(capabilities: serde_json::Value) -> serde_json::Value {
        serde_json::json!([{"launch_capture":"fe.build-info.json", "build_info":{
            "schema_version":1, "package":"novarocks-server", "capabilities":[{
                "owner":"novarocks-coordinator", "compiled_capabilities":capabilities
            }]
        }}])
    }

    #[test]
    fn ordinary_negative_call_uses_the_actual_coordinator_capability_without_granting_mv() {
        assert!(
            ordinary_coordinator_has_test_controls(&captures(serde_json::json!(["test-controls"])))
                .unwrap()
        );
        assert!(!ordinary_coordinator_has_test_controls(&captures(serde_json::json!([]))).unwrap());
        assert!(ordinary_coordinator_has_test_controls(&serde_json::json!([])).is_err());
        assert!(ordinary_coordinator_has_test_controls(&captures(serde_json::json!([7]))).is_err());
        let duplicate = captures(serde_json::json!([]))[0].clone();
        assert!(
            ordinary_coordinator_has_test_controls(&serde_json::json!([duplicate, duplicate]))
                .is_err()
        );
        let authorized_only = "MV test CALL requires explicit authorization";
        let uncompiled = "unsupported procedure novarocks_imv_stateless_rebuild";
        assert!(ordinary_call_refusal_matches(authorized_only, true));
        assert!(!ordinary_call_refusal_matches(uncompiled, true));
        assert!(ordinary_call_refusal_matches(uncompiled, false));
        assert!(!ordinary_call_refusal_matches(authorized_only, false));
        for controls in [true, false] {
            assert!(!ordinary_call_refusal_matches(
                "permission denied",
                controls
            ));
            assert!(!ordinary_call_refusal_matches(
                "unsupported unrelated_procedure",
                controls
            ));
        }
    }
}
