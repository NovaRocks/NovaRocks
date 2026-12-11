// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::execution_failure::{
    assert_node_query_memory_error, assert_node_query_memory_fact, terminal_json,
};
use crate::scenarios::static_catalog_placement::StaticRestCatalogs;
use novarocks_cluster_harness::{
    QueryLifecycleFailureSite, QueryLifecycleStructuredSnapshot,
    preconfigured_catalog::PreparedRoleCatalogDirectory,
};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_execution_types::QueryId;
use novarocks_execution_types::TaskFailurePhase;
use novarocks_failpoint::{QueryLifecycleFaultKind, observation_marker::REPLACEMENT_QUERY_BACKING};
use serde_json::json;
use std::path::Path;

const MIB: u64 = 1024 * 1024;
const READ: &str = "WITH SESSION query_max_memory_per_node = '100MB' \
    SELECT a.ready AND b.ready \
    FROM (SELECT id, sleep(10) AS ready FROM memory_fixed.ns.input) a \
    FULL OUTER JOIN (SELECT id, sleep(10) AS ready FROM memory_peer.ns.input) b ON a.id = b.id";

struct ReplacementMemory {
    rest_catalogs: StaticRestCatalogs,
    retained: u64,
    requested: u64,
    release_first: bool,
    intent: SqlIntentOwner,
}

pub(super) fn scenarios() -> impl Iterator<Item = Box<dyn Scenario>> {
    [(60, 60), (70, 50)]
        .into_iter()
        .flat_map(|(retained, requested)| {
            [false, true].map(move |release_first| {
                Box::new(ReplacementMemory {
                    retained,
                    rest_catalogs: StaticRestCatalogs::default(),
                    requested,
                    release_first,
                    intent: SqlIntentOwner::default(),
                }) as Box<dyn Scenario>
            })
        })
}

impl ReplacementMemory {
    fn retains_query_scope(&self) -> bool {
        self.retained == 60
    }

    fn expects_memory_failure(&self) -> bool {
        self.retains_query_scope() && !self.release_first
    }

    fn action(&self) -> &'static str {
        if self.retained == 60 {
            QueryLifecycleFaultKind::ReplacementMemorySixtySixty.as_str()
        } else {
            QueryLifecycleFaultKind::ReplacementMemorySeventyFifty.as_str()
        }
    }
}

impl Scenario for ReplacementMemory {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.memory",
            secondary: &["task.lifecycle"],
        }
    }

    fn name(&self) -> &'static str {
        match (self.retained, self.release_first) {
            (60, false) => "task-creation/replacement-memory-60-60-retained",
            (60, true) => "task-creation/replacement-memory-60-60-released",
            (70, false) => "task-creation/replacement-memory-70-50-retained",
            (70, true) => "task-creation/replacement-memory-70-50-released",
            _ => unreachable!("the runner declares two original request sizes"),
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
        .with_workers(REQUIRED_BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_heavy(PRIVATE_REST)
        .with_observation(ScenarioObservation::Prelaunch("original fixed and peer catalog statements and selected replacement-memory observation"))
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &novarocks_cluster_harness::fixture_run::RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let fixed = self
            .rest_catalogs
            .catalog(root, budget, "memory_fixed", "memory-fixed")?;
        let peer = self
            .rest_catalogs
            .catalog(root, budget, "memory_peer", "memory-peer")?;
        let fe = PreparedRoleCatalogDirectory::prepare(
            &root.join("catalogs-fe"),
            &[fixed.clone(), peer.clone()],
        )?;
        let mut config = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut config.config_overlay, RoleTarget::Fe);
        for (index, catalog) in [fixed, peer.clone(), peer].into_iter().enumerate() {
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("catalogs-be-{index}")),
                &[catalog],
            )?;
            let target = RoleTarget::Be(index);
            config.config_overlay.set(
                target,
                RoleFile::Config,
                "query.max-memory-per-node",
                "100MB",
            );
            be.apply_to_overlay(&mut config.config_overlay, RoleTarget::Be(index));
        }
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut trial = creation_statement(READ, &[1, 2], None);
        trial.faults.push((0, self.action()));
        Ok(Some(self.intent.freeze(
            vec![creation_statement(READ, &[1], None), trial],
            &[1, 2],
            cluster_size,
            deadline,
        )?))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let startup_idle = CoordinatorCreationGauges::scrape(context)?;
        let mut session = creation_session(context)?;
        for catalog in ["memory_fixed", "memory_peer"] {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!("CREATE TABLE {catalog}.ns.input (id BIGINT)"))?;
            crate::actors::sql::expect_update_count(
                &session.execute(format!("INSERT INTO {catalog}.ns.input VALUES (7)"))?,
                1,
            )?;
        }
        await_idle_gauges(context, &startup_idle, "the setup statements")?;
        let baseline = resource_snapshot(context)?;
        let idle = CoordinatorCreationGauges::scrape(context)?;
        let clean = self.intent.take(0)?;
        let (reference, reference_binding) = creation_arm(context, &session, &clean)?;
        let deadline = context.deadline();
        let ran_cleanly = (|| -> Result<()> {
            check_rows(creation_run_pending(&mut session, reference, deadline)?)?;
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&reference_binding, true, deadline)?;
            ensure!(
                terminal.attempt_id == 1,
                "reference unexpectedly replaced its attempt"
            );
            Ok(())
        })();
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&reference_binding, deadline);
        creation_merge(ran_cleanly, drained)?;
        await_idle_gauges(context, &idle, "the reference read")?;
        let before = CoordinatorCreationGauges::scrape(context)?.static_fragments_frozen;
        let reference_static = before - idle.static_fragments_frozen;
        ensure!(reference_static > 0, "reference froze no static plan");

        let selected = self.intent.take(1)?;
        let (pending, binding) = creation_arm(context, &session, &selected)?;
        let cancel = pending.cancel_handle();
        let mut original_pending = Some(pending);
        let mut held = None::<HeldHttpResponse>;
        let mut action_open = true;
        let mut failed_backend = None;
        let phase = (|| -> Result<()> {
            let continuation = original_pending
                .as_ref()
                .context("original replacement submission is missing")?
                .initial_next_uri
                .as_deref()
                .context("replacement read omitted its first continuation")?;
            let client = RawTrinoClient::new(
                context.trino_port(),
                context.sql_user(),
                deadline,
                &context.scenario_root().join("unread-replacement"),
            )?;
            held = Some(client.open_get(continuation)?);
            let response = held.as_mut().context("replacement response is missing")?;
            ensure!(response.status() == 200, "replacement first GET failed");
            assert_unread(response)?;
            let old = await_backing(context, &selected.token)?;
            let pool = context.handle().worker_metrics_text(0)?;
            let residual = pool
                .lines()
                .find_map(|line| line.strip_prefix("novarocks_memory_pool_residual_bytes "))
                .context("original Worker omitted its residual gauge")?
                .parse::<i64>()?;
            if !self.retains_query_scope() {
                ensure!(
                    residual >= (self.retained * MIB) as i64,
                    "bare original backing did not remain in the pool residual"
                );
            }
            std::fs::write(
                context
                    .scenario_root()
                    .join("replacement-before-retry.prom"),
                pool,
            )?;

            let query = backing_query(&old)?;
            let attribution = query
                .process_attribution()
                .context("invalid original QueryId")?;
            let target = await_other_backend(context, query)?;
            ensure!(target != 0, "failure targeted the retained backing owner");
            if self.release_first {
                context.handle().end_selected_query_lifecycle_fault(
                    0,
                    self.action(),
                    &selected.token,
                )?;
                action_open = false;
            }
            context.handle().kill_be(target)?;
            failed_backend = Some(target);
            await_backend_exit(context, target)?;
            assert_unread(
                held.as_mut()
                    .context("original response was already released")?,
            )?;
            held.take()
                .context("original response was already released")?
                .interrupt()
                .require_clean()?;

            let read = creation_run_pending(
                &mut session,
                original_pending
                    .take()
                    .context("replacement replay was already consumed")?,
                deadline,
            );
            let wire = if !self.expects_memory_failure() {
                read.and_then(check_rows)
            } else {
                (|| -> Result<()> {
                    let Err(error) = read else {
                        bail!("retained allocation allowed the second request");
                    };
                    let wire = creation_sql_error(&error)
                        .with_context(|| format!("expected a Trino terminal error: {error:#}"))?;
                    std::fs::write(
                        context.scenario_root().join("replacement-wire-error.json"),
                        serde_json::to_vec_pretty(wire)?,
                    )?;
                    assert_node_query_memory_error(wire)
                })()
            };
            let observed_terminal = (|| -> Result<()> {
                let terminal = context
                    .handle()
                    .await_query_lifecycle_statement_observation(&binding, false, deadline)?;
                std::fs::write(
                    context.scenario_root().join("replacement-terminal.json"),
                    serde_json::to_vec_pretty(&terminal_json(&terminal))?,
                )?;
                ensure!(
                    terminal.attempt_id == 2
                        && terminal.process_namespace == attribution.namespace().get()
                        && terminal.local_sequence == attribution.sequence().get(),
                    "replacement terminal lost its original QueryId or attempt: {terminal:?}"
                );
                self.verify_terminal(&terminal, &old, query)
            })();
            let backing = self.verify_backing(context, &selected.token, &old, query);
            creation_merge(creation_merge(wire, observed_terminal), backing)?;
            let frozen =
                CoordinatorCreationGauges::scrape(context)?.static_fragments_frozen - before;
            ensure!(
                frozen == reference_static,
                "replacement encoded its own static plan"
            );
            Ok(())
        })();
        let original_body = held
            .take()
            .map_or(Ok(()), |body| body.interrupt().require_clean());
        let cancellation = if original_pending.is_some() {
            cancel.delete(deadline).map_err(Into::into)
        } else {
            Ok(())
        };
        let ended = if action_open {
            context
                .handle()
                .end_selected_query_lifecycle_fault(0, self.action(), &selected.token)
        } else {
            Ok(())
        };
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&binding, deadline);
        let cleanup = creation_merge(
            original_body,
            creation_merge(cancellation, creation_merge(ended, drained)),
        );
        let prior = creation_merge(phase, cleanup);
        let restored = failed_backend.map_or(Ok(()), |backend| {
            context.handle().restart_be_until(backend, deadline)
        });
        let converged = restored.and_then(|()| {
            await_idle_gauges(context, &idle, "the replaced read")?;
            await_resource_convergence(context, &baseline)?;
            std::fs::write(
                context.scenario_root().join("replacement-cleanup.json"),
                serde_json::to_vec_pretty(&json!({
                    "restarted_backend": failed_backend,
                    "baseline": baseline,
                    "after_convergence": resource_snapshot(context)?,
                }))?,
            )?;
            Ok(())
        });
        creation_merge(prior, converged)?;
        ensure!(
            crate::actors::sql::integer_column(
                &session.execute("SELECT id FROM memory_fixed.ns.input")?
            )? == [7],
            "independent query failed after releasing actual backing"
        );
        await_resource_convergence(context, &baseline)
    }
}

impl ReplacementMemory {
    fn verify_terminal(
        &self,
        terminal: &QueryLifecycleStructuredSnapshot,
        old: &str,
        query: QueryId,
    ) -> Result<()> {
        if !self.expects_memory_failure() {
            ensure!(
                terminal.failure_fact.is_none() && terminal.worker_participations_converged,
                "replacement read did not finish successfully with converged participations: {terminal:?}"
            );
            return Ok(());
        }
        let fact = terminal
            .failure_fact
            .context("missing original replacement failure")?;
        assert_node_query_memory_fact(fact, 100 * MIB)?;
        let Some(QueryLifecycleFailureSite::Task {
            identity,
            phase: TaskFailurePhase::Preparation,
        }) = terminal.failure_site.as_ref()
        else {
            bail!("replacement failure lost its original Task preparation: {terminal:?}");
        };
        ensure!(
            identity.worker_process_id().to_string() == field(old, "backend")?
                && identity.query_execution_id().attempt_id().get() == 2
                && identity.query_execution_id().query_id() == query,
            "replacement failure was attributed to another process or attempt"
        );
        let resource = fact
            .resource()
            .context("missing original replacement budget")?;
        ensure!(
            resource
                .committed
                .is_some_and(|bytes| bytes >= self.retained * MIB)
                && resource.requested == Some(self.requested * MIB)
                && resource.required_growth.is_none(),
            "the exact refused growth lost its predecessor's backing: {resource:?}"
        );
        Ok(())
    }

    fn verify_backing(
        &self,
        context: &mut ScenarioContext,
        token: &str,
        old: &str,
        query: QueryId,
    ) -> Result<()> {
        let log = context.handle().be_log_contents(0)?;
        let events = backing_events(&log, token);
        let [first, second, third] = events.as_slice() else {
            bail!("expected the exact three attributed allocation events: {events:?}");
        };
        ensure!(
            *first == old,
            "replacement changed original backing evidence"
        );
        let (release, replacement, result) = if self.release_first {
            (*second, *third, "granted")
        } else {
            (
                *third,
                *second,
                if self.expects_memory_failure() {
                    "rejected"
                } else {
                    "granted"
                },
            )
        };
        let original_scope = field(old, "scope")?;
        let ownership = if self.retains_query_scope() {
            "query"
        } else {
            "residual"
        };
        let backend = field(old, "backend")?;
        for line in [release, replacement] {
            ensure!(
                field(line, "backend")? == backend && backing_query(line)? == query,
                "replacement changed QueryId or backend process: {line}"
            );
        }
        ensure!(
            field(old, "attempt")? == "1"
                && field(old, "ownership")? == ownership
                && field(release, "ownership")? == ownership
                && field(replacement, "ownership")? == "query"
                && field(old, "bytes")?.parse::<u64>()? == self.retained * MIB
                && field(release, "event")? == "released"
                && field(release, "attempt")? == "1"
                && field(release, "scope")? == original_scope
                && field(release, "bytes")?.parse::<u64>()? == self.retained * MIB
                && field(replacement, "attempt")? == "2"
                && field(replacement, "event")? == result
                && field(replacement, "scope")? != original_scope
                && field(replacement, "bytes")?.parse::<u64>()? == self.requested * MIB,
            "unexpected original allocation order: {events:?}"
        );
        std::fs::write(
            context.scenario_root().join("replacement-backing.json"),
            serde_json::to_vec_pretty(&json!({
                "events": events,
                "original_scope": original_scope,
                "original_ownership": ownership,
            }))?,
        )?;
        Ok(())
    }
}

fn check_rows(result: StatementResult) -> Result<()> {
    ensure!(
        creation_sleep_rows(result)? == [true],
        "fixed-plan memory read returned different rows"
    );
    Ok(())
}

fn assert_unread(body: &mut HeldHttpResponse) -> Result<()> {
    let unread = body.observe_held()?;
    ensure!(
        !unread.first_byte_observed
            && !unread.eof_observed
            && unread.read_bytes == 0
            && unread.read_calls == 0,
        "replacement began after the first response was read: {unread:?}"
    );
    Ok(())
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    line.split_whitespace()
        .find_map(|item| {
            item.split_once('=')
                .filter(|(name, _)| *name == key)
                .map(|(_, value)| value)
        })
        .with_context(|| format!("missing {key} in {line}"))
}

fn backing_events<'a>(log: &'a str, token: &str) -> Vec<&'a str> {
    log.lines()
        .filter(|line| {
            line.contains(REPLACEMENT_QUERY_BACKING)
                && field(line, "token").is_ok_and(|value| value == token)
        })
        .collect()
}

fn backing_query(line: &str) -> Result<QueryId> {
    Ok(QueryId::new(
        field(line, "query_high")?.parse()?,
        field(line, "query_low")?.parse()?,
    ))
}

fn await_backing(context: &mut ScenarioContext, token: &str) -> Result<String> {
    loop {
        let log = context.handle().be_log_contents(0)?;
        if let [entry] = backing_events(&log, token).as_slice() {
            ensure!(
                field(entry, "event")? == "retained",
                "first event did not retain actual backing"
            );
            return Ok((*entry).to_owned());
        }
        thread::sleep(
            context
                .remaining("await original attributed backing")?
                .min(POLL_INTERVAL),
        );
    }
}

fn await_other_backend(context: &mut ScenarioContext, query: QueryId) -> Result<usize> {
    let original = format!("{}:{}:1", query.high(), query.low());
    loop {
        for index in [1, 2] {
            let log = context.handle().be_log_contents(index)?;
            if log.lines().any(|line| {
                line.contains(CREATE_APPLIED)
                    && field(line, "execution_id").is_ok_and(|value| value == original)
            }) {
                return Ok(index);
            }
        }
        thread::sleep(
            context
                .remaining("await original task on another BE")?
                .min(POLL_INTERVAL),
        );
    }
}
