mod comment_carry;
#[path = "mv_control_plan.rs"]
pub(super) mod control_plan;
pub(super) mod private_aggregate;
mod private_aggregate_concurrent;
mod private_aggregate_maintenance;
mod private_aggregate_withdrawal;
mod unknown_registration;

use super::mv_uea7::{ManagedMvRestFixture, property, status, wait_for_status_phase};
use super::mv_uea7::{
    mv_public_error, mv_response_needs_cancel, mv_response_with_cleanup, mv_rows, mv_text_lines,
    require_preconfigured_catalog,
};
use super::mv_uea7_documents::{current_mv_storage_name, load_metadata, load_mv_storage_metadata};
use super::sql_execution_controls::SelectedStatement;
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, bail, ensure};
use control_plan::FeLaunchIntent;
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::publication_catalog::{
    CatalogWireAction, CatalogWireTarget, FixtureControl, FixtureFaultGuard, MutationCounts,
    PublicationAction, PublicationCatalogFixture, PublicationFault, RetainedMvCommit,
};
use novarocks_cluster_harness::s3_write_fault::S3WriteFault;
use novarocks_cluster_harness::test_sessions::{ClusterTestSessionPlan, RoleSlot};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_failpoint::observation_marker::{
    MV_ACTION_ACTUAL_EXIT, MV_SCAN_PRUNING_COVERAGE, ObservationAction,
    RF_SPLIT_INITIAL_WAIT_RESOLVED, WRITER_DIAGNOSTIC,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use reqwest::blocking::Client;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const WORKERS: usize = 3;
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// The task protocol's only fault that fails a participant which was admitted,
/// published RUNNING, and then failed on its own. It replaces the retired
/// protocol's `start-ack-suppress` here because a suppressed start acknowledged
/// nothing, while a staged MV snapshot only exists once a task really ran.
const TASK_EXECUTION_FAILURE: &str = "task-execution-failure";

/// Stable evidence that the injection above actually fired.
const TASK_EXECUTION_FAILURE_MARKER: &str =
    novarocks_failpoint::observation_marker::TASK_EXECUTION_FAILURE_INJECTED;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(MvStateStoreRestart::default()),
        Box::new(MvExternallyTriggeredRefresh::default()),
        Box::new(private_aggregate::AggregateResetColdRecovery::default()),
        Box::new(MvConcurrentExternalRefresh::default()),
        Box::new(private_aggregate::AggregateConformance::empty_scope()),
        Box::new(private_aggregate::AggregateConformance::join_empty_scope()),
        Box::new(private_aggregate::AggregateConformance::present_scope()),
        Box::new(private_aggregate::AggregateConformance::avg()),
        Box::new(private_aggregate::AggregateConformance::extrema()),
        Box::new(private_aggregate::AggregateConformance::floating_extrema_refusal()),
        Box::new(private_aggregate::AggregateConformance::hll_default()),
        Box::new(private_aggregate::AggregateConformance::hll_explicit()),
        Box::new(private_aggregate::AggregateConformance::hll_explicit_p14()),
        Box::new(MvRewriteBindingBarrier::default()),
        Box::new(MvRewriteBindingBarrier {
            selective_projection: true,
            ..Default::default()
        }),
        Box::new(MvCurrentDependencyRecheck::default()),
        Box::new(MvStagedPublishedRecovery::default()),
        Box::new(MvContentPendingRecovery::default()),
        Box::new(MvContentPendingRecovery {
            mode: ContentRecoveryMode::SlotChange,
            ..Default::default()
        }),
        Box::new(MvContentPendingRecovery {
            mode: ContentRecoveryMode::Budget,
            ..Default::default()
        }),
        Box::new(MvNameGraceRestart::default()),
        Box::new(MvContentEffect::new(RetainedMvCommit::Publication)),
        Box::new(MvContentEffect::new(RetainedMvCommit::Retirement)),
        Box::new(MvContentEffect::new(RetainedMvCommit::PendingMarker)),
        Box::new(MvContentEffect::unknown(RetainedMvCommit::Publication)),
        Box::new(MvContentEffect::unknown(RetainedMvCommit::Retirement)),
        Box::new(MvContentEffect::unknown(RetainedMvCommit::PendingMarker)),
        Box::new(unknown_registration::MvPendingReleaseProof::default()),
        Box::new(MvFirstRefreshStaging::default()),
        Box::new(MvBaseIdentityReplacement::default()),
        Box::new(MvLakePublicationRestartRebuild::default()),
    ]
}

#[derive(Default)]
struct MvExternallyTriggeredRefresh {
    fixture: Mutex<Option<(ManagedMvRestFixture, TwoStagePublicationProxy, S3WriteFault)>>,
    withdrawal_faults: super::sql_execution_controls::SqlIntentOwner,
}

impl MvExternallyTriggeredRefresh {
    const CATALOG: &str = "system_mv_external";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.orders_mv";
}

impl Scenario for MvExternallyTriggeredRefresh {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.refresh")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Freeze controls for the original refresh and cold recovery statements",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/external-refresh-and-cold-recovery"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let proxy = TwoStagePublicationProxy::start(rest.rest_uri(), scenario_root, "mv-external")?;
        let objects = S3WriteFault::start(rest.object_store_endpoint(), Duration::from_secs(30))?;
        let mut launch = rest.static_launch_with_properties(
            &scenario_root.join("catalog-snapshot"),
            Self::CATALOG,
            proxy.entry.uri(),
            objects.endpoint(),
            std::collections::BTreeMap::from([(
                "iceberg.incremental-refresh-enabled".into(),
                "true".into(),
            )]),
        )?;
        disable_aggregate_observation_caches(&mut launch);
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))? =
            Some((rest, proxy, objects));
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut plan = self.withdrawal_faults.freeze(
            private_aggregate_withdrawal::fault_specs(cluster_size),
            &[],
            cluster_size,
            deadline,
        )?;
        for _ in 0..2 {
            control_plan::append_recovery_coordinator(&mut plan, Vec::new())?;
        }
        for erase_store in [false, true] {
            for (token, phase) in private_aggregate::COLD_STOPS {
                let token = private_aggregate::cold_token(token, erase_store);
                let directory = private_aggregate::hold_directory(scenario_root, &token);
                fs::create_dir_all(&directory)?;
                let grant = control_plan::recovery(
                    &format!("aggregate-cold-{token}"),
                    Self::CATALOG,
                    "ns",
                    private_aggregate::RESULT,
                    phase,
                    &token,
                    &directory,
                )?;
                control_plan::append_recovery_coordinator(&mut plan, vec![grant])?;
            }
            control_plan::append_recovery_coordinator(&mut plan, Vec::new())?;
        }
        for grants in [
            Vec::new(),
            Vec::new(),
            vec![private_aggregate_withdrawal::healthy_grant(scenario_root)?],
            Vec::new(),
        ] {
            control_plan::append_recovery_coordinator(&mut plan, grants)?;
        }
        plan.validate_selected_intents(cluster_size)?;
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;

        require_three_backends(context)?;
        let (rest, proxy, forwarding, row_reader) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let (rest, proxy, _) = fixture.as_ref().context("missing MV fixture")?;
            (
                rest.rest_uri().to_owned(),
                proxy.entry.control()?,
                proxy.forwarding.control()?,
                StorageRowOracle::new(rest)?,
            )
        };
        let mut conn = connect(context)?;
        require_preconfigured_catalog(&mut conn, Self::CATALOG, context.deadline())?;
        for (action, sql) in [
            (
                "create the test namespace",
                "CREATE SCHEMA system_mv_external.ns",
            ),
            (
                "create the unrelated namespace",
                "CREATE SCHEMA system_mv_external.denied",
            ),
            (
                "create the unrelated table",
                "CREATE TABLE system_mv_external.denied.unrelated (k INTEGER)",
            ),
            (
                "create the original source",
                "CREATE TABLE system_mv_external.ns.orders (k1 INTEGER NOT NULL, v2 BIGINT) WITH (format_version = 3)",
            ),
            (
                "insert the first source rows",
                "INSERT INTO system_mv_external.ns.orders VALUES (1, 10), (2, 20)",
            ),
            (
                "create the target",
                "CREATE MATERIALIZED VIEW system_mv_external.ns.orders_mv AS SELECT k1, v2 FROM system_mv_external.ns.orders",
            ),
            ("publish the first snapshot", Self::REFRESH),
        ] {
            execute(context, &mut conn, action, sql)?;
        }
        let withdrawal = private_aggregate_withdrawal::prepare(
            context,
            &mut conn,
            &rest,
            &proxy,
            &self.withdrawal_faults,
        )?;
        let initial = load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?;
        let orders_storage = current_mv_storage_name(context, &rest, "ns", "orders_mv")?;
        let counts = proxy.mutation_counts("ns", &orders_storage);
        let created_tasks = |context: &mut ScenarioContext| -> Result<Vec<f64>> {
            let cluster = context.handle();
            (0..cluster.be_count())
                .map(|index| cluster.worker_task_execution_tasks_created(index))
                .collect()
        };
        let before_tasks = created_tasks(context)?;
        let completion = require_no_change_refresh(context, &mut conn, Self::REFRESH)?;
        conn.execute("SET SESSION system_mv_external.incremental_refresh_enabled = false")?;
        let complete_preferred = require_no_change_refresh(context, &mut conn, Self::REFRESH)?;
        conn.execute("RESET SESSION system_mv_external.incremental_refresh_enabled")?;
        let after_tasks = created_tasks(context)?;
        ensure!(
            before_tasks == after_tasks,
            "NoChange admitted new BE tasks: {before_tasks:?} -> {after_tasks:?}"
        );
        fs::write(
            context.scenario_root().join("no-change-evidence.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "before_tasks": before_tasks,
                "after_tasks": after_tasks,
                "pages": completion.pages,
                "update_type": completion.update_type,
                "update_count": completion.update_count,
                "complete_strategy_preference_pages": complete_preferred.pages,
            }))?,
        )?;
        ensure!(
            counts == proxy.mutation_counts("ns", &orders_storage),
            "NoChange submitted an MV mutation"
        );
        ensure!(
            initial == load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?,
            "NoChange changed MV metadata"
        );

        execute(
            context,
            &mut conn,
            "move the base while the MV is idle",
            "INSERT INTO system_mv_external.ns.orders VALUES (3, 30)",
        )?;
        // The retired scheduler's default poll interval was 30 seconds.
        let idle_window = Duration::from_secs(31);
        ensure!(
            context.remaining("observe the idle MV before an external refresh")? > idle_window,
            "scenario budget cannot cover the retired scheduling interval"
        );
        thread::sleep(idle_window);
        ensure!(
            counts == proxy.mutation_counts("ns", &orders_storage),
            "the FE submitted autonomous MV changes"
        );
        ensure!(
            initial == load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?,
            "the FE changed MV metadata without a statement"
        );

        let mut unrelated = proxy.arm_next_for_table(
            PublicationAction::TableLoad.as_str(),
            PublicationFault::BeforeDispatchForbidden.as_str(),
            "denied",
            "unrelated",
        )?;
        for (empty_store, rows, latest) in [
            (false, vec![(1, 10), (2, 20), (3, 30)], 3),
            (true, vec![(1, 10), (2, 20), (3, 30), (4, 40)], 4),
        ] {
            if empty_store {
                execute(
                    context,
                    &mut conn,
                    "advance the source for the empty Store run",
                    "INSERT INTO system_mv_external.ns.orders VALUES (4, 40)",
                )?;
            }
            drop(conn);
            let deadline = context.deadline();
            context.handle().begin_fe_drain()?;
            context.handle().wait_fe_exit_until(deadline)?;
            if empty_store {
                context.handle().remove_stopped_fe_state_store()?;
            } else {
                ensure!(
                    context
                        .handle()
                        .stopped_fe_state_store_files()?
                        .main_bytes
                        .is_some(),
                    "expected a retained FE SQLite file"
                );
            }
            let request_offset = proxy.request_observations()?.len();
            context.handle().restart_fe_until(deadline)?;
            let mut first = connect(context)?;
            execute(
                context,
                &mut first,
                "refresh the fully qualified target as the first business statement",
                Self::REFRESH,
            )?;
            let observed = proxy.request_observations()?;
            ensure!(
                observed[request_offset..]
                    .iter()
                    .all(|event| match &event.event {
                        CatalogRequestEvent::Received { path, .. }
                            if path.contains("/namespaces") =>
                        {
                            path.ends_with("/namespaces/ns/views/orders_mv")
                                || path
                                    .ends_with(&format!("/namespaces/ns/tables/{orders_storage}"))
                                || path.ends_with("/namespaces/ns/tables/orders")
                        }
                        _ => true,
                    }),
                "cold startup or point refresh touched an unrelated catalog path"
            );
            let current = load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?;
            ensure!(
                current["table-uuid"] == initial["table-uuid"],
                "cold refresh replaced the target object"
            );
            ensure!(
                current["current-snapshot-id"] != initial["current-snapshot-id"],
                "cold refresh did not advance S"
            );
            assert_rows(
                context,
                &mut first,
                "SELECT k1, v2 FROM system_mv_external.ns.orders_mv ORDER BY k1",
                &rows,
                &format!("verify the full row bag through source row {latest}"),
            )?;
            conn = first;
        }
        ensure!(
            !unrelated.release()?,
            "cold refresh reached the unrelated denied table"
        );
        select_catalog_and_database(context, &mut conn, Self::CATALOG)?;
        execute(
            context,
            &mut conn,
            "create the downstream definition",
            "CREATE MATERIALIZED VIEW system_mv_external.ns.downstream_mv AS SELECT k1, v2 FROM system_mv_external.ns.orders_mv",
        )?;
        execute(
            context,
            &mut conn,
            "create a second downstream definition",
            "CREATE MATERIALIZED VIEW system_mv_external.ns.downstream_peer_mv AS SELECT k1, v2 FROM system_mv_external.ns.orders_mv",
        )?;
        execute(
            context,
            &mut conn,
            "advance the root source without updating its published MV",
            "INSERT INTO system_mv_external.ns.orders VALUES (5, 50)",
        )?;
        let upstream = load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?;
        let upstream_commits = proxy.mutation_counts("ns", &orders_storage);
        let upstream_snapshot = window_snapshot(&upstream)?;
        let root = load_metadata(context, &rest, "ns", "orders")?;
        ensure!(
            super::mv_uea7_documents::wire::Graph::from_metadata(&upstream)?
                .record_snapshot_watermarks(&window_record(&upstream)?)?
                != [Some(window_snapshot(&root)?)],
            "the root source must be ahead of the upstream publication"
        );
        let targets = ["downstream_mv", "downstream_peer_mv"];
        let storage = targets
            .map(|target| CapturedStorage::capture(context, &rest, target))
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        context.action("refresh two downstream targets independently from the same upstream P");
        let actors = targets.map(|target| {
            spawn_refresh(
                context.sql_user().to_owned(),
                context.trino_port(),
                Self::CATALOG,
                target,
                context.deadline(),
            )
        });
        for actor in &actors {
            actor.recv_timeout(context.remaining("join a downstream REFRESH")?)??;
        }
        ensure!(
            upstream == load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?,
            "downstream refresh changed the upstream publication"
        );
        ensure!(
            upstream_commits == proxy.mutation_counts("ns", &orders_storage),
            "downstream refresh sent an upstream mutation"
        );
        for (target, storage) in targets.into_iter().zip(&storage) {
            let label = format!("{target}-published-upstream");
            let current = window_metadata(context, &rest, &storage.name, &label)?;
            require_window_metadata_watermark(&current, upstream_snapshot)?;
            let summary = private_aggregate::summary(&current, window_snapshot(&current)?)?;
            let refresh =
                novarocks_cluster_harness::mv_snapshot_oracle::RefreshState::from_summary(summary)?
                    .context("downstream has no public refresh-state")?;
            ensure!(
                refresh.table_snapshot(
                    Self::CATALOG,
                    upstream["table-uuid"]
                        .as_str()
                        .context("upstream S has no UUID")?,
                    Some("main"),
                )? == Some(upstream_snapshot),
                "downstream did not record the actual named upstream scan"
            );
            storage.assert_rows(
                context,
                &row_reader,
                &current,
                &[(1, 10), (2, 20), (3, 30), (4, 40)],
                ["k1", "v2"],
                &label,
            )?;
        }
        conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
        let public_read_offset = proxy.request_observations()?.len();
        for target in targets {
            assert_rows(
                context,
                &mut conn,
                &format!("SELECT k1, v2 FROM system_mv_external.ns.{target} ORDER BY k1"),
                &[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)],
                "expand the public view through its stale upstream",
            )?;
        }
        require_read_only_catalog_requests(&proxy, public_read_offset)?;
        conn.execute("RESET SESSION novarocks_enable_materialized_view_rewrite")?;
        let healthy = load_mv_storage_metadata(context, &rest, "ns", "downstream_mv")?;
        let invalid = conn
            .execute("ALTER MATERIALIZED VIEW system_mv_external.ns.downstream_mv EXECUTE rebuild")
            .expect_err("a healthy target has no rebuild obligation");
        let _ = mv_public_error(&invalid)?;
        ensure!(
            healthy == load_mv_storage_metadata(context, &rest, "ns", "downstream_mv")?
                && upstream_commits == proxy.mutation_counts("ns", &orders_storage),
            "refusing rebuild changed the healthy target or its upstream"
        );
        let status = query(
            context,
            &mut conn,
            "SELECT target_uuid, data_eligibility FROM system.runtime.materialized_view_states WHERE catalog_name = 'system_mv_external' AND schema_name = 'ns' AND name = 'orders_mv'",
            "read the exact lake status",
        )?;
        ensure!(
            matches!(status.rows.as_slice(), [row] if matches!(row.as_slice(),
                [TrinoValue::Text(uuid), TrinoValue::Text(state)] if Some(uuid.as_str()) == upstream["table-uuid"].as_str() && state == "SERVABLE"
            )),
            "incorrect exact MV status: {status:?}"
        );
        execute(
            context,
            &mut conn,
            "explicitly refresh the upstream first",
            Self::REFRESH,
        )?;
        execute(
            context,
            &mut conn,
            "explicitly advance one downstream target",
            "REFRESH MATERIALIZED VIEW system_mv_external.ns.downstream_mv",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM system_mv_external.ns.downstream_mv ORDER BY k1",
            &[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)],
            "verify external upstream-to-downstream ordering",
        )?;
        verify_repeated_no_change(context, &mut conn, &rest, &proxy)?;
        verify_nested_rebuild(context, &mut conn, &rest, &proxy, &forwarding, &row_reader)?;
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        let (physical, _, objects) = fixture.as_ref().context("missing MV fixture")?;
        let conn = private_aggregate::verify_cold(context, conn, physical, &proxy, objects)?;
        private_aggregate_withdrawal::verify(context, conn, &rest, &proxy, &row_reader, withdrawal)
    }

    fn teardown(&self) -> Result<()> {
        let owned = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?
            .take();
        if let Some((mut rest, mut proxy, mut objects)) = owned {
            let proxy_close =
                control_plan::with_cleanup(proxy.shutdown(), objects.shutdown().map(|_| ()));
            control_plan::with_cleanup(proxy_close, rest.shutdown())
        } else {
            Ok(())
        }
    }
}

fn disable_aggregate_observation_caches(launch: &mut ScenarioLaunchConfig) {
    for key in [
        "novarocks.runtime.cache.page-cache-enable",
        "novarocks.runtime.cache.parquet-meta-cache-enable",
        "novarocks.runtime.cache.parquet-page-cache-enable",
    ] {
        launch
            .config_overlay
            .set(RoleTarget::AllBe, RoleFile::Sidecar, key, "false");
    }
}

fn require_read_only_catalog_requests(proxy: &FixtureControl, offset: usize) -> Result<()> {
    use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;

    let requests = proxy.request_observations()?;
    ensure!(
        !requests[offset..].iter().any(|request| matches!(
            &request.event,
            CatalogRequestEvent::Received { method, .. } if method != "GET" && method != "HEAD"
        )),
        "public reads sent a catalog mutation"
    );
    Ok(())
}

fn verify_nested_rebuild(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    forwarding: &FixtureControl,
    row_reader: &StorageRowOracle,
) -> Result<()> {
    use super::mv_uea7_documents::wire::Graph;

    const CATALOG: &str = MvExternallyTriggeredRefresh::CATALOG;
    const UPSTREAM: &str = "rebuild_upstream";
    const TARGET: &str = "rebuild_downstream";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.rebuild_downstream";
    for sql in [
        "CREATE TABLE system_mv_external.ns.rebuild_source (k1 INTEGER NOT NULL, v2 BIGINT, payload VARCHAR) WITH (format_version = 3)",
        "INSERT INTO system_mv_external.ns.rebuild_source SELECT -(id + 20000), -(id + 20000), to_hex(sha256(to_utf8(CAST(id + 20000 AS VARCHAR)))) FROM TABLE(sequence(1, 12288)) AS filtered(id)",
        "INSERT INTO system_mv_external.ns.rebuild_source SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))) FROM TABLE(sequence(1, 4096)) AS cold(id)",
        "INSERT INTO system_mv_external.ns.rebuild_source VALUES (1, 10, 'deleted'), (2, 20, 'kept')",
        "CREATE MATERIALIZED VIEW system_mv_external.ns.rebuild_upstream WITH (partitioning = ARRAY['truncate(k1, 512)']) AS SELECT k1, v2, payload FROM system_mv_external.ns.rebuild_source WHERE v2 > -10000",
        "REFRESH MATERIALIZED VIEW system_mv_external.ns.rebuild_upstream",
        "CREATE MATERIALIZED VIEW system_mv_external.ns.rebuild_downstream AS SELECT k1, v2 FROM system_mv_external.ns.rebuild_upstream WHERE v2 > 0",
        REFRESH,
        "DELETE FROM system_mv_external.ns.rebuild_source WHERE k1 = 1",
        "INSERT INTO system_mv_external.ns.rebuild_source VALUES (3, 30, 'published by U')",
        "REFRESH MATERIALIZED VIEW system_mv_external.ns.rebuild_upstream",
        "INSERT INTO system_mv_external.ns.rebuild_source VALUES (4, 40, 'absent from U')",
    ] {
        execute(context, conn, "prepare the independent nested rebuild", sql)?;
    }
    let root = load_metadata(context, rest, "ns", "rebuild_source")?;
    let upstream_storage = current_mv_storage_name(context, rest, "ns", UPSTREAM)?;
    let storage = CapturedStorage::capture(context, rest, TARGET)?;
    let target_storage = &storage.name;
    let upstream = load_metadata(context, rest, "ns", &upstream_storage)?;
    let upstream_commits = proxy.mutation_counts("ns", &upstream_storage);
    let old_target = storage.load(context, rest)?;
    ensure!(
        Graph::from_metadata(&upstream)?.record_snapshot_watermarks(&window_record(&upstream)?)?
            != [Some(window_snapshot(&root)?)],
        "the source must be strictly ahead of the published upstream watermark"
    );
    let explained = query(
        context,
        conn,
        "EXPLAIN REFRESH MATERIALIZED VIEW system_mv_external.ns.rebuild_downstream",
        "identify the original downstream obligation before holding publication",
    )?;
    let plan = mv_text_lines(&explained)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line == "MV refresh: ContentLocate"),
        "the test must obtain a real downstream ContentLocate obligation: {plan:?}"
    );
    let hold = proxy.retain_mv_commit("ns", target_storage, RetainedMvCommit::Publication)?;
    let original = spawn_refresh(
        context.sql_user().to_owned(),
        context.trino_port(),
        CATALOG,
        TARGET,
        context.deadline(),
    );
    wait_for_retained_mv_commit(context, &original, &hold, "hold the downstream publication")?;
    let marked = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    assert_rest_snapshot_state_unchanged(&old_target, &marked)?;
    ensure!(
        marked["properties"].as_object().is_some_and(|properties| {
            properties
                .keys()
                .any(|key| key.starts_with("novarocks.doc.v2.mark.novarocks.mv~pending~"))
        }),
        "downstream data cannot be held without the original Pending"
    );
    context.handle().kill_fe()?;
    expect_refresh_failure_after_fe_exit(context, original, "join held nested REFRESH")?;
    restart_coordinator(
        context,
        "restart with the downstream obligation still active",
    )?;
    let mut successor = connect(context)?;
    let target_commits = proxy.mutation_counts("ns", target_storage);
    let denied = forwarding.arm_next_for_table(
        PublicationAction::TableLoad.as_str(),
        PublicationFault::BeforeDispatchForbidden.as_str(),
        "ns",
        &upstream_storage,
    )?;
    let failure = successor
        .execute("ALTER MATERIALIZED VIEW system_mv_external.ns.rebuild_downstream EXECUTE rebuild")
        .expect_err("rebuild requires the available publication of its bound upstream");
    let _ = mv_public_error(&failure)?;
    ensure!(
        denied
            .finish()?
            .summary()
            .contains("forbidden-not-dispatched")
            && marked == load_mv_storage_metadata(context, rest, "ns", TARGET)?
            && upstream == load_metadata(context, rest, "ns", &upstream_storage)?
            && target_commits == proxy.mutation_counts("ns", target_storage)
            && upstream_commits == proxy.mutation_counts("ns", &upstream_storage),
        "unavailable upstream must refuse nested rebuild before either MV is changed"
    );
    execute(
        context,
        &mut successor,
        "rebuild only the downstream MV from the exact available upstream publication",
        "ALTER MATERIALIZED VIEW system_mv_external.ns.rebuild_downstream EXECUTE rebuild",
    )?;
    let rebuilt = window_metadata(context, rest, target_storage, "downstream-rebuild")?;
    let rebuilt_snapshot = window_snapshot(&rebuilt)?;
    ensure!(
        rebuilt["snapshots"]
            .as_array()
            .is_some_and(|snapshots| snapshots.iter().any(|snapshot| {
                snapshot["snapshot-id"].as_i64() == Some(rebuilt_snapshot)
                    && snapshot["summary"]["novarocks.doc.v2.record.novarocks.mv~recovery"]
                        .is_string()
            }))
            && rebuilt["properties"]
                .as_object()
                .is_some_and(|properties| properties.keys().all(|key| {
                    !key.starts_with("novarocks.doc.v2.mark.novarocks.mv~pending~")
                })),
        "nested rebuild must record recovery and clear the original Pending"
    );
    let late = hold.finish()?;
    ensure!(
        late.summary().contains("downstream-conflict"),
        "the held old downstream publication did not encounter a conditional conflict"
    );
    ensure!(
        rebuilt == load_mv_storage_metadata(context, rest, "ns", TARGET)?
            && upstream == load_metadata(context, rest, "ns", &upstream_storage)?
            && upstream_commits == proxy.mutation_counts("ns", &upstream_storage),
        "the late request changed the rebuilt D or rebuild mutated upstream U"
    );
    require_window_metadata_watermark(&rebuilt, window_snapshot(&upstream)?)?;
    storage.assert_rows(
        context,
        row_reader,
        &rebuilt,
        &[(2, 20), (3, 30)],
        ["k1", "v2"],
        "downstream-rebuild",
    )?;
    successor.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let public_read_offset = proxy.request_observations()?.len();
    assert_rows(
        context,
        &mut successor,
        "SELECT k1, v2 FROM system_mv_external.ns.rebuild_downstream ORDER BY k1",
        &[(2, 20), (3, 30), (4, 40)],
        "expand the rebuilt public view through its stale upstream",
    )?;
    require_read_only_catalog_requests(proxy, public_read_offset)
}

fn verify_repeated_no_change(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
) -> Result<()> {
    use super::mv_uea7_documents::wire::Graph;
    const TARGET: &str = "endpoint_mv";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.endpoint_mv";
    for sql in [
        "CREATE TABLE system_mv_external.ns.other_source (k1 INTEGER, v2 BIGINT) WITH (format_version = 3)",
        "INSERT INTO system_mv_external.ns.other_source VALUES (101, NULL)",
        "CREATE MATERIALIZED VIEW system_mv_external.ns.endpoint_mv AS SELECT k1, v2 FROM system_mv_external.ns.orders UNION ALL SELECT k1, v2 FROM system_mv_external.ns.orders UNION ALL SELECT k1, v2 FROM system_mv_external.ns.other_source",
        REFRESH,
    ] {
        execute(
            context,
            conn,
            "prepare repeated and distinct source occurrences",
            sql,
        )?;
    }
    let before = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    let storage = current_mv_storage_name(context, rest, "ns", TARGET)?;
    let counts = proxy.mutation_counts("ns", &storage);
    let unchanged = conn.execute(REFRESH)?;
    ensure!(
        unchanged.update_count == Some(0)
            && unchanged.rows == [vec![TrinoValue::Integer(0)]]
            && before == load_mv_storage_metadata(context, rest, "ns", TARGET)?
            && counts == proxy.mutation_counts("ns", &storage),
        "repeated identical occurrences did not yield a zero-commit refresh"
    );
    execute(
        context,
        conn,
        "advance exactly one of three source occurrences",
        "INSERT INTO system_mv_external.ns.other_source VALUES (102, NULL)",
    )?;
    let moved = conn.execute(REFRESH)?;
    let metadata = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    let graph = Graph::from_metadata(&metadata)?;
    let record = graph
        .snapshots
        .iter()
        .find(|(snapshot, _)| Some(*snapshot) == graph.current)
        .and_then(|(_, record)| record.as_ref())
        .context("missing from the exact multi-occurrence publication")?;
    let main = |table| -> Result<Option<i64>> {
        Ok(load_metadata(context, rest, "ns", table)?["current-snapshot-id"].as_i64())
    };
    let repeated = main("orders")?;
    ensure!(
        moved.update_count != Some(0)
            && metadata["current-snapshot-id"] != before["current-snapshot-id"]
            && graph.record_snapshot_watermarks(record)?
                == [repeated, repeated, main("other_source")?],
        "refresh collapsed repeated occurrences or suppressed a moved endpoint"
    );
    let rows =
        conn.execute("SELECT k1, v2 FROM system_mv_external.ns.endpoint_mv ORDER BY k1, v2")?;
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let source = conn.execute(
        "SELECT k1, v2 FROM system_mv_external.ns.orders UNION ALL SELECT k1, v2 FROM system_mv_external.ns.orders UNION ALL SELECT k1, v2 FROM system_mv_external.ns.other_source ORDER BY k1, v2",
    )?;
    ensure!(
        rows.rows == source.rows,
        "published row bag differs from its three occurrences"
    );
    Ok(())
}

#[derive(Default)]
struct MvConcurrentExternalRefresh {
    fixture: Mutex<Option<ConcurrentRefreshFixture>>,
}

struct ConcurrentRefreshFixture {
    root: PathBuf,
    rest: ManagedMvRestFixture,
    proxy: TwoStagePublicationProxy,
    objects: S3WriteFault,
}

fn finish_concurrent_object_relay(
    root: &Path,
    actor: &str,
    relay: &mut S3WriteFault,
) -> Result<()> {
    let exit = relay.shutdown()?;
    fs::write(
        root.join(format!("{actor}-s3-exit.json")),
        serde_json::to_vec_pretty(&exit)?,
    )?;
    Ok(())
}

struct TwoStagePublicationProxy {
    entry: PublicationCatalogFixture,
    forwarding: PublicationCatalogFixture,
}

impl TwoStagePublicationProxy {
    fn start(rest: &str, root: &Path, actor: &str) -> Result<Self> {
        let forwarding = PublicationCatalogFixture::start(rest.to_owned())?;
        let entry = PublicationCatalogFixture::start(forwarding.uri().to_owned())?;
        entry
            .control()?
            .begin_request_recording(&root.join(format!("{actor}-rest.jsonl")))?;
        forwarding
            .control()?
            .begin_request_recording(&root.join(format!("{actor}-rest-forwarding.jsonl")))?;
        Ok(Self { entry, forwarding })
    }

    fn shutdown(&mut self) -> Result<()> {
        control_plan::with_cleanup(self.entry.shutdown(), self.forwarding.shutdown())
    }
}

impl Scenario for MvConcurrentExternalRefresh {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.refresh")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Freeze controls for both independent refresh actors",
            ));
        declaration.owned_inputs.extend([
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/mv_recovery/private_aggregate_concurrent/partition_isolation.rs".into(),
                kind: InputKind::Member,
            },
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/mv_recovery/private_aggregate_concurrent/partition_isolation.scala".into(),
                kind: InputKind::Member,
            },
        ]);
        declaration
    }

    fn name(&self) -> &'static str {
        "mv/concurrent-external-refresh"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let proxy = TwoStagePublicationProxy::start(rest.rest_uri(), scenario_root, "actor-a")?;
        let objects = S3WriteFault::start(rest.object_store_endpoint(), Duration::from_secs(30))?;
        let mut launch = rest.static_launch_with_s3(
            &scenario_root.join("actor-a-catalog"),
            "system_mv_concurrent",
            proxy.entry.uri(),
            objects.endpoint(),
        )?;
        disable_aggregate_observation_caches(&mut launch);
        launch.rpc_trust_fixture = launch.rpc_trust_fixture.with_deployment_id("production")?;
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))? =
            Some(ConcurrentRefreshFixture {
                root: scenario_root.to_owned(),
                rest,
                proxy,
                objects,
            });
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let directory = scenario_root.join("shared-pending-cancel");
        fs::create_dir_all(&directory)?;
        let grant = control_plan::recovery(
            "shared-pending-cancel",
            "system_mv_concurrent",
            "ns",
            "shared_mv",
            "data-prepared",
            "shared-pending-cancel",
            &directory,
        )?;
        control_plan::plan(
            cluster_size,
            deadline,
            vec![
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::MvActions(vec![grant]),
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::MvActions(private_aggregate_concurrent::state_basis_test_grants(
                    scenario_root,
                )?),
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::Ordinary,
                // The final reuse-by-name check restarts actor A again.
                FeLaunchIntent::Ordinary,
            ],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        const CATALOG: &str = "system_mv_concurrent";
        const TARGET: &str = "orders_mv";
        const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.orders_mv";
        let (
            rest_uri,
            first_proxy,
            first_forwarding,
            mut peer_proxy,
            mut peer_objects,
            mut peer_launch,
            row_reader,
        ) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let ConcurrentRefreshFixture { rest, proxy, .. } =
                fixture.as_ref().context("missing MV fixture")?;
            let peer = TwoStagePublicationProxy::start(
                rest.rest_uri(),
                context.scenario_root(),
                "actor-b",
            )?;
            let objects =
                S3WriteFault::start(rest.object_store_endpoint(), Duration::from_secs(30))?;
            let mut input = rest.static_launch_with_s3(
                &context.scenario_root().join("actor-b-catalog"),
                CATALOG,
                peer.entry.uri(),
                objects.endpoint(),
            )?;
            disable_aggregate_observation_caches(&mut input);
            (
                rest.rest_uri().to_owned(),
                proxy.entry.control()?,
                proxy.forwarding.control()?,
                peer,
                objects,
                input,
                StorageRowOracle::new(rest)?,
            )
        };
        require_three_backends(context)?;
        let mut a = connect(context)?;
        require_preconfigured_catalog(&mut a, CATALOG, context.deadline())?;
        for sql in [
            "CREATE SCHEMA system_mv_concurrent.ns",
            "CREATE TABLE system_mv_concurrent.ns.orders (k1 INTEGER NOT NULL, v2 BIGINT, cold_a VARBINARY, cold_b VARBINARY) WITH (format_version = 3)",
            // Match the retained source volume in the SQL fixed-main append regression.
            "INSERT INTO system_mv_concurrent.ns.orders SELECT -n, -n, sha512(to_utf8(CAST(n AS VARCHAR))), sha512(to_utf8('second-' || CAST(n AS VARCHAR))) FROM TABLE(sequence(1, 196608)) AS cold(n)",
            "INSERT INTO system_mv_concurrent.ns.orders (k1, v2) VALUES (1, 10), (2, NULL)",
            "CREATE MATERIALIZED VIEW system_mv_concurrent.ns.orders_mv AS SELECT k1, v2 FROM system_mv_concurrent.ns.orders WHERE k1 > 0",
            REFRESH,
        ] {
            execute(
                context,
                &mut a,
                "prepare the initial exact MV publication",
                sql,
            )?;
        }
        peer_launch.rpc_trust_fixture = peer_launch
            .rpc_trust_fixture
            .with_deployment_id("production")?;
        let mut peer = context.launch_peer_cluster("actor-b", peer_launch)?;
        let result = (|| -> Result<()> {
            let deadline = context.deadline();
            let mut b = SqlSession::new(peer.sql_user(), peer.runtime().fe_trino_port, deadline)?;
            verify_late_definition_publication(
                context,
                (&mut a, &mut b),
                (&first_proxy, &peer_proxy.entry.control()?),
                &rest_uri,
                CATALOG,
            )?;
            verify_hot_named_observations(context, &mut a, &mut b, &rest_uri, &first_proxy)?;
            execute(
                context,
                &mut a,
                "append a source version for the second deployment",
                "INSERT INTO system_mv_concurrent.ns.orders (k1, v2) VALUES (3, 30)",
            )?;
            let initial_uuid =
                load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?["table-uuid"].clone();
            ensure!(
                initial_uuid.is_string(),
                "actor A did not publish an Iceberg object UUID"
            );
            b.execute(REFRESH)
                .context("refresh the same named target from actor B")?;
            let published = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;
            ensure!(
                published["table-uuid"] == initial_uuid,
                "actor B replaced the original MV object"
            );
            let observed = b.execute(
                "SELECT count(*) FROM system_mv_concurrent.ns.orders_mv WHERE k1 = 3 AND v2 = 30",
            )?;
            ensure!(
                crate::actors::sql::single_integer(&observed)? == 1,
                "actor B did not publish and read the new source row"
            );
            execute(
                context,
                &mut a,
                "append the shared source change",
                "INSERT INTO system_mv_concurrent.ns.orders (k1, v2) VALUES (4, 40), (4, 40), (5, NULL)",
            )?;
            let append_plan = mv_text_lines(
                &a.execute("EXPLAIN REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.orders_mv")?,
            )?;
            ensure!(
                append_plan
                    .iter()
                    .any(|(line,)| line == "MV refresh: AppendOnly"),
                "the same-main race requires an append-only publication: {append_plan:?}"
            );
            let before = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;
            let storage = current_mv_storage_name(context, &rest_uri, "ns", TARGET)?;
            let b_proxy = peer_proxy.entry.control()?;
            let b_counts = b_proxy.mutation_counts("ns", &storage);
            let retained =
                first_proxy.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
            let a_refresh = spawn_refresh(
                context.sql_user().to_owned(),
                context.trino_port(),
                CATALOG,
                TARGET,
                deadline,
            );
            let checks = (|| -> Result<String> {
                wait_for_retained_mv_commit(
                    context,
                    &a_refresh,
                    &retained,
                    "hold actor A's incremental publication",
                )?;
                b.execute(REFRESH)
                    .context("actor B must win the shared fixed-main publication")?;
                let receipt = retained.finish()?.summary();
                ensure!(
                    receipt.contains("downstream-conflict"),
                    "actor A's stale fixed-main publication did not receive a conflict: {receipt}"
                );
                Ok(receipt)
            })();
            let a_result =
                a_refresh.recv_timeout(context.remaining("join actor A after its held commit")?);
            let stale_dispatch = checks?;
            ensure!(
                a_result?.is_err(),
                "actor A accepted its stale fixed-main publication"
            );
            let b_after = b_proxy.mutation_counts("ns", &storage);
            require_content_commit_count(b_counts, b_after, 1)?;
            let after = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;
            ensure!(
                before["table-uuid"] == after["table-uuid"]
                    && before["current-snapshot-id"] != after["current-snapshot-id"],
                "B did not advance the original target"
            );
            ensure!(
                after["properties"]
                    .as_object()
                    .is_some_and(|props| props.keys().all(|key| !key
                        .starts_with("novarocks.doc.v2.mark.novarocks.mv~pending~")
                        && key != "novarocks.doc.v2.slot.novarocks.storage~management")),
                "positive append created a retired slot or Pending"
            );
            let target =
                a.execute("SELECT k1, v2 FROM system_mv_concurrent.ns.orders_mv ORDER BY k1, v2")?;
            b.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
            let expected = b.execute(
                "SELECT k1, v2 FROM system_mv_concurrent.ns.orders WHERE k1 > 0 ORDER BY k1, v2",
            )?;
            ensure!(
                target.rows == expected.rows && target.rows.len() == 6,
                "actor B's published bag differs from the source, including duplicate and NULL rows"
            );
            let rows = target
                .rows
                .iter()
                .map(|row| match row.as_slice() {
                    [TrinoValue::Integer(key), TrinoValue::Integer(value)] => {
                        Ok((*key, Some(*value)))
                    }
                    [TrinoValue::Integer(key), TrinoValue::Null] => Ok((*key, None)),
                    _ => anyhow::bail!("unexpected append result row: {row:?}"),
                })
                .collect::<Result<Vec<_>>>()?;
            fs::write(
                context
                    .scenario_root()
                    .join("two-writer-incremental-publication.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "append_plan": append_plan,
                    "source": window_snapshot(&load_metadata(context, &rest_uri, "ns", "orders")?)?,
                    "target_uuid": after["table-uuid"],
                    "original_main": before["current-snapshot-id"],
                    "winner_main": after["current-snapshot-id"],
                    "stale_dispatch": stale_dispatch,
                    "rows": rows,
                }))?,
            )?;
            execute(
                context,
                &mut a,
                "advance the source to X before holding the earlier full write",
                "INSERT INTO system_mv_concurrent.ns.orders (k1, v2) VALUES (6, 60)",
            )?;
            let source_x = window_snapshot(&window_metadata(
                context,
                &rest_uri,
                "orders",
                "full-source-x",
            )?)?;
            let exact_storage = CapturedStorage::capture(context, &rest_uri, TARGET)?;
            ensure!(
                exact_storage.name == storage,
                "full race changed the original S name"
            );
            let full = "SET SESSION system_mv_concurrent.incremental_refresh_enabled = false";
            b.execute(full)?;
            let held =
                first_proxy.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
            let user = context.sql_user().to_owned();
            let port = context.trino_port();
            let a_full = spawn_cancellable_sql_actor(move |cancellation| {
                let mut actor = SqlSession::new(&user, port, deadline)?;
                actor.execute(full)?;
                run_original_mv_statement(&mut actor, REFRESH, deadline, &cancellation)
            });
            let full_checks = (|| -> Result<(serde_json::Value, String, i64)> {
                wait_for_retained_mv_commit(
                    context,
                    &a_full,
                    &held,
                    "hold actor A's earlier full publication",
                )?;
                execute(
                    context,
                    &mut a,
                    "move the base to Y while actor A publishes X",
                    "INSERT INTO system_mv_concurrent.ns.orders (k1, v2) VALUES (7, 70)",
                )?;
                let source_y = window_snapshot(&window_metadata(
                    context,
                    &rest_uri,
                    "orders",
                    "full-source-y",
                )?)?;
                ensure!(source_x != source_y, "the source did not advance to Y");
                b.execute(REFRESH)
                    .context("publish Y while actor A retains X")?;
                let y = window_metadata(context, &rest_uri, &storage, "full-winner-y")?;
                let first = held.finish()?.summary();
                Ok((y, first, source_y))
            })();
            let joined =
                a_full.recv_timeout(context.remaining("join actor A after its full retry")?);
            let (y, first, source_y) = full_checks?;
            joined??;
            let x = window_metadata(context, &rest_uri, &storage, "full-rebased-x")?;
            let rebased = require_full_refresh_rebase(&x, &y)?;
            ensure!(
                first.contains("downstream-conflict"),
                "A's original full refresh did not meet the expected conflict: {first}"
            );
            require_window_metadata_watermark(&y, source_y)?;
            require_window_metadata_watermark(&x, source_x)?;
            let expected_x = [
                (1, Some(10)),
                (2, None),
                (3, Some(30)),
                (4, Some(40)),
                (4, Some(40)),
                (5, None),
                (6, Some(60)),
            ];
            let mut expected_y = expected_x.to_vec();
            expected_y.push((7, Some(70)));
            exact_storage.assert_nullable_rows(
                context,
                &row_reader,
                &x,
                &expected_x,
                ["k1", "v2"],
                "full-rebased-x",
            )?;

            const PUBLIC_READ: &str =
                "SELECT k1, v2 FROM system_mv_concurrent.ns.orders_mv ORDER BY k1, v2";
            const SOURCE_READ: &str =
                "SELECT k1, v2 FROM system_mv_concurrent.ns.orders WHERE k1 > 0 ORDER BY k1, v2";
            let wire_rows = |bag: &[(i32, Option<i64>)]| {
                bag.iter()
                    .map(|(key, value)| {
                        vec![
                            TrinoValue::Integer(i64::from(*key)),
                            value.map_or(TrinoValue::Null, TrinoValue::Integer),
                        ]
                    })
                    .collect::<Vec<_>>()
            };
            let a_read = first_proxy.request_observations()?.len();
            let b_read = b_proxy.request_observations()?.len();
            let public_while_x = a.execute(PUBLIC_READ)?;
            let source_at_x = b.execute(format!(
                "SELECT k1, v2 FROM system_mv_concurrent.ns.orders FOR VERSION AS OF {source_x} WHERE k1 > 0 ORDER BY k1, v2"
            ))?;
            let source_at_y = b.execute(SOURCE_READ)?;
            ensure!(
                source_at_x.rows == wire_rows(&expected_x)
                    && source_at_y.rows == wire_rows(&expected_y)
                    && public_while_x.rows == source_at_y.rows,
                "rebased S must retain X while public V expands to Y with the new row"
            );
            require_read_only_catalog_requests(&first_proxy, a_read)?;
            require_read_only_catalog_requests(&b_proxy, b_read)?;

            b.execute(REFRESH)
                .context("catch up to the externally requested current endpoint")?;
            let final_storage = window_metadata(context, &rest_uri, &storage, "full-explicit-y")?;
            require_window_metadata_watermark(&final_storage, source_y)?;
            ensure!(
                window_snapshot(&load_metadata(context, &rest_uri, "ns", "orders")?)? == source_y,
                "the source moved again before the explicit Y refresh check"
            );
            exact_storage.assert_nullable_rows(
                context,
                &row_reader,
                &final_storage,
                &expected_y,
                ["k1", "v2"],
                "full-explicit-y",
            )?;
            let a_read = first_proxy.request_observations()?.len();
            let final_y = a.execute(PUBLIC_READ)?;
            ensure!(
                final_y.rows == source_at_y.rows
                    && final_y.rows.len() == source_at_x.rows.len() + 1,
                "explicit follow-up refresh did not reach Y"
            );
            require_read_only_catalog_requests(&first_proxy, a_read)?;
            fs::write(
                context
                    .scenario_root()
                    .join("two-writer-full-publication.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "first_actor_dispatch": first,
                    "source_x": source_x,
                    "source_y": source_y,
                    "storage_name": storage,
                    "storage_uuid": x["table-uuid"],
                    "actor_b_publication": y["current-snapshot-id"],
                    "retried_actor_a_delete": rebased,
                    "retried_actor_a_publication": x["current-snapshot-id"],
                    "explicit_y_publication": final_storage["current-snapshot-id"],
                    "expected_x_bag": expected_x,
                    "expected_y_bag": expected_y,
                }))?,
            )?;
            b.execute("RESET SESSION system_mv_concurrent.incremental_refresh_enabled")?;
            verify_shared_pending_landing(
                context,
                &mut a,
                &mut b,
                &peer,
                &rest_uri,
                &first_proxy,
                &b_proxy,
            )?;
            verify_cold_pending_replay(context, &mut a, &rest_uri, &first_proxy)?;
            verify_distinct_pending_rebuild(
                context,
                &mut a,
                &peer,
                &rest_uri,
                (&first_proxy, &first_forwarding),
                (&b_proxy, &peer_proxy.forwarding.control()?),
            )?;
            let actor_a = private_aggregate_concurrent::Actor {
                user: context.sql_user().to_owned(),
                port: context.trino_port(),
                proxy: &first_proxy,
                object_events: &|| {
                    let fixture = self
                        .fixture
                        .lock()
                        .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
                    Ok(fixture
                        .as_ref()
                        .context("missing actor A relay")?
                        .objects
                        .events())
                },
            };
            let actor_b = private_aggregate_concurrent::Actor {
                user: peer.sql_user().to_owned(),
                port: peer.runtime().fe_trino_port,
                proxy: &b_proxy,
                object_events: &|| Ok(peer_objects.events()),
            };
            let object_exists = |location: &str| {
                let fixture = self
                    .fixture
                    .lock()
                    .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
                fixture
                    .as_ref()
                    .context("missing independent object oracle")?
                    .rest
                    .rest_fixture()
                    .object_exists(location)
            };
            private_aggregate_concurrent::verify_state_commit_races(
                context,
                &mut a,
                &mut b,
                (&rest_uri, &row_reader),
                (actor_a, &first_forwarding),
                actor_b,
                &object_exists,
            )?;
            {
                let fixture = self
                    .fixture
                    .lock()
                    .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
                let fixture = fixture.as_ref().context("missing compaction fixture")?;
                let actor_a = private_aggregate_concurrent::Actor {
                    user: context.sql_user().to_owned(),
                    port: context.trino_port(),
                    proxy: &first_proxy,
                    object_events: &|| Ok(fixture.objects.events()),
                };
                let actor_b = private_aggregate_concurrent::Actor {
                    user: peer.sql_user().to_owned(),
                    port: peer.runtime().fe_trino_port,
                    proxy: &b_proxy,
                    object_events: &|| Ok(peer_objects.events()),
                };
                private_aggregate_concurrent::verify_state_lineage_races(
                    context,
                    &mut a,
                    &mut b,
                    &fixture.rest,
                    &peer,
                    actor_a,
                    actor_b,
                )?;
            }
            restart_coordinator(
                context,
                "restart actor A with the same production environment and its original RPC key",
            )?;
            let mut restarted = connect(context)?;
            restarted
                .execute(REFRESH)
                .context("refresh the original MV by name after actor A restarts")?;
            let restarted_uuid =
                load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?["table-uuid"].clone();
            ensure!(
                restarted_uuid == initial_uuid,
                "actor A did not continue the original MV after restart"
            );
            Ok(())
        })();
        let cleanup = control_plan::with_cleanup(
            peer.shutdown(),
            control_plan::with_cleanup(
                peer_proxy.shutdown(),
                finish_concurrent_object_relay(
                    context.scenario_root(),
                    "actor-b",
                    &mut peer_objects,
                ),
            ),
        );
        control_plan::with_cleanup(result, cleanup)
    }

    fn teardown(&self) -> Result<()> {
        let owned = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?
            .take();
        if let Some(mut fixture) = owned {
            control_plan::with_cleanup(
                fixture.proxy.shutdown(),
                control_plan::with_cleanup(
                    finish_concurrent_object_relay(&fixture.root, "actor-a", &mut fixture.objects),
                    fixture.rest.shutdown(),
                ),
            )
        } else {
            Ok(())
        }
    }
}

fn verify_late_definition_publication(
    context: &mut ScenarioContext,
    (a, b): (&mut SqlSession, &mut SqlSession),
    (owner_proxy, old_refresh_proxy): (&FixtureControl, &FixtureControl),
    rest: &str,
    catalog: &str,
) -> Result<()> {
    use crate::actors::sql::{expect_update_count, single_integer};
    use novarocks_cluster_harness::mv_snapshot_oracle::RefreshState;

    let client = Client::builder()
        .no_proxy()
        .timeout(context.remaining("open version-race REST oracle")?)
        .build()?;
    let deadline = context.deadline();
    for (suffix, grace, expected_read) in [
        ("zero", "", 20),
        ("grace", " GRACE PERIOD INTERVAL '1' DAY", 36),
    ] {
        let name = format!("definition_race_{suffix}");
        let source = format!("{catalog}.ns.definition_source_{suffix}");
        let target = format!("{catalog}.ns.{name}");
        for sql in [
            format!("CREATE TABLE {source} (amount BIGINT) WITH (format_version = 3)"),
            format!("INSERT INTO {source} VALUES (10), (20), (6)"),
            format!(
                "CREATE MATERIALIZED VIEW {target} AS SELECT SUM(amount) AS total FROM {source} WHERE amount > 0"
            ),
            format!("REFRESH MATERIALIZED VIEW {target}"),
        ] {
            execute(context, a, "prepare an exact V1 publication", &sql)?;
        }
        let storage = current_mv_storage_name(context, rest, "ns", &name)?;
        let before = load_metadata(context, rest, "ns", &storage)?;
        let published_version = |metadata: &serde_json::Value| -> Result<i32> {
            let current = window_snapshot(metadata)?;
            let summary = private_aggregate::summary(metadata, current)?;
            Ok(RefreshState::from_summary(summary)?
                .context("S has no standard publication record")?
                .view_version_id)
        };
        let read_v_version = || -> Result<i32> {
            let url = format!(
                "{}/v1/namespaces/ns/views/{name}",
                rest.trim_end_matches('/')
            );
            let output: serde_json::Value = client.get(url).send()?.error_for_status()?.json()?;
            Ok(i32::try_from(
                output["metadata"]["current-version-id"]
                    .as_i64()
                    .context("V has no current version")?,
            )?)
        };
        let v1 = published_version(&before)?;
        ensure!(
            v1 == read_v_version()?,
            "first publication used a different V"
        );

        let hold = owner_proxy.arm_wire_target(
            named_view_target(CatalogWireAction::ReplaceView, "ns", &name),
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit,
        )?;
        let replacement_sql = format!(
            "CREATE OR REPLACE MATERIALIZED VIEW {target}{grace} AS SELECT SUM(amount) AS total FROM {source} WHERE amount > 10"
        );
        let mut replacing = a.clone();
        let replacement = spawn_cancellable_sql_actor(move |cancel| {
            run_original_mv_statement(&mut replacing, &replacement_sql, deadline, &cancel)
        });
        let replacement_hold = hold;
        wait_for_retained_mv_commit(
            context,
            &replacement,
            &replacement_hold,
            "stop publication of V2 after resetting S",
        )?;
        let reset = load_metadata(context, rest, "ns", &storage)?;
        let reset_head = window_snapshot(&reset)?;
        ensure!(
            read_v_version()? == v1
                && reset["table-uuid"] == before["table-uuid"]
                && reset_head != window_snapshot(&before)?
                && private_aggregate::summary(&reset, reset_head)?
                    [super::mv_uea7_documents::wire::RECORD]
                    .is_null(),
            "the V2 request was not captured between the S reset and public V2",
        );

        let hold =
            old_refresh_proxy.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
        let mut refreshing = b.clone();
        let old_refresh_sql = format!("REFRESH MATERIALIZED VIEW {target}");
        let old_refresh = spawn_cancellable_sql_actor(move |cancel| {
            run_original_mv_statement(&mut refreshing, &old_refresh_sql, deadline, &cancel)
        });
        let refresh_hold = hold;
        wait_for_retained_mv_commit(
            context,
            &old_refresh,
            &refresh_hold,
            "hold a refresh that used V1 and the newly reset S",
        )?;
        replacement_hold.finish()?;
        replacement.recv_timeout(context.remaining("join original V2 replacement")?)??;
        let v2 = read_v_version()?;
        ensure!(v2 != v1, "the replacement did not publish a new V version");
        ensure!(
            load_metadata(context, rest, "ns", &storage)? == reset,
            "the old refresh changed S while its publication was still held",
        );
        refresh_hold.finish()?;
        old_refresh.recv_timeout(context.remaining("join held V1 refresh")?)??;
        let stale = load_metadata(context, rest, "ns", &storage)?;
        ensure!(
            published_version(&stale)? == v1,
            "late refresh retroactively claimed V2"
        );
        ensure!(
            single_integer(&a.execute(format!("SELECT total FROM {target}"))?)? == expected_read,
            "named MV read did not honor the new V's grace policy for a late V1 publication",
        );
        let base_query = format!("SELECT SUM(amount) AS total FROM {source} WHERE amount > 10");
        let plan = mv_text_lines(&a.execute(format!("EXPLAIN {base_query}"))?)?;
        ensure!(
            plan.iter()
                .all(|(line,)| !line.contains(&format!("rewritten with mv: {name}"))),
            "transparent rewrite used the late publication of an older V",
        );
        ensure!(single_integer(&a.execute(base_query)?)? == 20);

        let settled = if suffix == "grace" {
            replay_replaced_aggregate_after_state_commit(
                context,
                a,
                owner_proxy,
                rest,
                (&name, &storage, &stale),
                (catalog, v2),
            )?
        } else {
            a.execute(format!("REFRESH MATERIALIZED VIEW {target}"))?
        };
        ensure!(
            settled.update_type.as_deref() == Some("REFRESH MATERIALIZED VIEW"),
            "expected the replacement V's REFRESH completion: {settled:?}"
        );
        expect_update_count(&settled, 1)?;
        let final_s = load_metadata(context, rest, "ns", &storage)?;
        ensure!(
            published_version(&final_s)? == v2
                && single_integer(&a.execute(format!("SELECT total FROM {target}"))?)? == 20,
            "refresh did not publish the actual V2 result",
        );
        fs::write(
            context
                .scenario_root()
                .join(format!("late-definition-{suffix}.json")),
            serde_json::to_vec_pretty(&serde_json::json!({
                "template_version": v1,
                "replacement_version": v2,
                "reset_snapshot": reset_head,
                "late_snapshot": window_snapshot(&stale)?,
                "settled_snapshot": window_snapshot(&final_s)?,
                "late_named_rows_total": expected_read,
            }))?,
        )?;
        execute(
            context,
            a,
            "remove the version race MV",
            &format!("DROP MATERIALIZED VIEW {target}"),
        )?;
        execute(
            context,
            a,
            "remove the independent version race source",
            &format!("DROP TABLE {source}"),
        )?;
    }
    Ok(())
}

fn replay_replaced_aggregate_after_state_commit(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    proxy: &FixtureControl,
    rest: &str,
    (name, storage, old_result): (&str, &str, &serde_json::Value),
    (catalog, new_version): (&str, i32),
) -> Result<StatementResult> {
    use super::mv_uea7_documents::wire::{AGGREGATE_STATE_RECORD, aggregate_state_evidence};
    use novarocks_cluster_harness::mv_snapshot_oracle::RefreshState;

    let (state, state_uuid) = private_aggregate::state_binding(old_result)?;
    let old_state = load_metadata(context, rest, "ns", &state)?;
    let source = load_metadata(context, rest, "ns", "definition_source_grace")?;
    let source_uuid = source["table-uuid"]
        .as_str()
        .context("source has no UUID")?;
    let endpoint = window_snapshot(&source)?;
    let original_t = window_snapshot(&old_state)?;
    let before = private_aggregate::summary(old_result, window_snapshot(old_result)?)?;
    let old_version = RefreshState::from_summary(before)?
        .context("the old public S has no refresh-state")?
        .view_version_id;
    ensure!(old_version != new_version);
    ensure!(private_aggregate::publication_points(before)? == (original_t, endpoint));

    let held = proxy.fault_mv_commit(
        "ns",
        &state,
        RetainedMvCommit::AggregateState,
        PublicationFault::AfterCommitHoldForCoordinatorKill,
    )?;
    let original = spawn_refresh(
        context.sql_user().to_owned(),
        context.trino_port(),
        catalog,
        name,
        context.deadline(),
    );
    let action = "hold V2 after the private state commit and before any public result write";
    context.action(action);
    while !original.observe_required_marker(|| {
        Ok(held.trace().as_array().is_some_and(|events| {
            events
                .iter()
                .any(|event| event["event"] == "response-held-after-downstream-success")
        }))
    })? {
        context.remaining(action)?;
        thread::sleep(POLL_INTERVAL);
    }
    let completed_t = load_metadata(context, rest, "ns", &state)?;
    let new_state = window_snapshot(&completed_t)?;
    let t_summary = private_aggregate::summary(&completed_t, new_state)?;
    let computed = aggregate_state_evidence(
        t_summary[AGGREGATE_STATE_RECORD]
            .as_str()
            .context("completed private T lacks its state record")?,
        &[(0, source_uuid.as_bytes())],
    )?;
    ensure!(
        new_state != original_t
            && completed_t["table-uuid"].as_str() == Some(state_uuid.as_str())
            && computed.update == 2
            && computed.view_version_id == new_version
            && computed.to == [endpoint]
            && RefreshState::from_summary(t_summary)?.is_none(),
        "the actual T commit did not complete a V2 full computation at the original source endpoint"
    );
    ensure!(load_metadata(context, rest, "ns", storage)? == *old_result);

    let deadline = context.deadline();
    let exit = context.handle().kill_fe_until(deadline)?;
    ensure!(
        exit.signal == Some(9)
            && exit.group_exit_observed
            && exit.cleanup_complete
            && !exit.owner_lost
            && !exit.lifetime_expired
            && exit.errors.is_empty(),
        "the FE that wrote V2 T did not have a confirmed SIGKILL exit: {exit:?}"
    );
    expect_refresh_failure_after_fe_exit(context, original, "reap the FE that wrote V2 T")?;
    let held = held.finish()?;
    ensure!(load_metadata(context, rest, "ns", storage)? == *old_result);
    ensure!(load_metadata(context, rest, "ns", &state)? == completed_t);
    let t_commits = proxy.mutation_counts("ns", &state).table_commit_forwarded;
    restart_coordinator(
        context,
        "start the successor after the V2 private state commit",
    )?;
    *conn = connect(context)?;
    select_catalog_and_database(context, conn, catalog)?;
    let terminal = conn.execute(format!("REFRESH MATERIALIZED VIEW {catalog}.ns.{name}"))?;
    let published = load_metadata(context, rest, "ns", storage)?;
    let new_summary = private_aggregate::summary(&published, window_snapshot(&published)?)?;
    ensure!(private_aggregate::publication_points(new_summary)? == (new_state, endpoint));
    ensure!(
        RefreshState::from_summary(new_summary)?
            .context("replay did not publish standard refresh-state")?
            .view_version_id
            == new_version
            && load_metadata(context, rest, "ns", &state)? == completed_t
            && proxy.mutation_counts("ns", &state).table_commit_forwarded == t_commits,
        "the successor must publish V2 S from the completed T without attempting a T write"
    );
    fs::write(
        context
            .scenario_root()
            .join("late-definition-v2-cold-replay.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "v1": old_version,
            "v2": new_version,
            "original_coordinator_exit": {
                "pid": exit.pid,
                "status_raw": exit.status_raw,
                "signal": exit.signal,
                "group_exit_observed": exit.group_exit_observed,
                "cleanup_complete": exit.cleanup_complete,
            },
            "source_snapshot": endpoint,
            "s_at_fe_exit": old_result,
            "t_at_fe_exit": completed_t,
            "s_after_replay": published,
            "t_commit_requests_before_and_after_replay": t_commits,
            "original_t_commit_trace": held.trace(),
        }))?,
    )?;
    Ok(terminal)
}

fn verify_hot_named_observations(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
) -> Result<()> {
    use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;
    const CATALOG: &str = "system_mv_concurrent";
    const STATES: &str = "SELECT name, target_uuid, data_eligibility, unsettled_effects \
        FROM system.runtime.materialized_view_states";
    for schema in ["hot_refresh", "hot_point", "hot_list"] {
        let full = format!("{CATALOG}.{schema}");
        for sql in [
            format!("CREATE SCHEMA {full}"),
            format!("USE {full}"),
            format!("CREATE TABLE {full}.source (k INTEGER) WITH (format_version = 3)"),
            format!("INSERT INTO {full}.source VALUES (17)"),
            format!("CREATE MATERIALIZED VIEW {full}.new_mv AS SELECT k FROM {full}.source"),
        ] {
            execute(context, b, "create an MV after actor A started", &sql)?;
        }
    }
    let offset = proxy.request_observations()?.len();
    execute(
        context,
        a,
        "refresh an MV created after actor A started",
        "REFRESH MATERIALIZED VIEW system_mv_concurrent.hot_refresh.new_mv",
    )?;
    let select_start = proxy.request_observations()?.len();
    let refreshed = a.execute("SELECT k FROM system_mv_concurrent.hot_refresh.new_mv")?;
    let select_end = proxy.request_observations()?.len();
    ensure!(
        refreshed.rows == [vec![TrinoValue::Integer(17)]],
        "actor A did not see the new MV's published data"
    );
    let point = query(
        context,
        a,
        &format!(
            "{STATES} WHERE catalog_name = '{CATALOG}' AND schema_name = 'hot_point' AND name = 'new_mv'"
        ),
        "point-read a different MV with no prior access",
    )?;
    let producer_point = b.execute(format!(
        "{STATES} WHERE catalog_name = '{CATALOG}' AND schema_name = 'hot_point' AND name = 'new_mv'"
    ))?;
    let point_storage = current_mv_storage_name(context, rest, "hot_point", "new_mv")?;
    let refresh_storage = current_mv_storage_name(context, rest, "hot_refresh", "new_mv")?;
    let metadata = load_metadata(context, rest, "hot_point", &point_storage)?;
    ensure!(
        matches!(point.rows.as_slice(), [row] if matches!(row.as_slice(),
            [TrinoValue::Text(name), TrinoValue::Text(uuid), TrinoValue::Text(state), TrinoValue::Null]
            if name == "new_mv" && Some(uuid.as_str()) == metadata["table-uuid"].as_str()
                && state == "NEVER_PUBLISHED"
        )) && matches!(producer_point.rows.as_slice(), [row] if row.len() == 4
            && row[..3] == point.rows[0][..3] && row[3] == TrinoValue::Integer(0)),
        "the same UUID did not retain common lake facts and independent local effects: {point:?}, {producer_point:?}"
    );
    let after = proxy.request_observations()?;
    let refresh_view = "/namespaces/hot_refresh/views/new_mv";
    let point_view = "/namespaces/hot_point/views/new_mv";
    let refresh_storage = format!("/namespaces/hot_refresh/tables/{refresh_storage}");
    let point_storage = format!("/namespaces/hot_point/tables/{point_storage}");
    let allowed = [
        refresh_view,
        point_view,
        "/namespaces/hot_refresh/tables/source",
        refresh_storage.as_str(),
        point_storage.as_str(),
    ];
    let mut loaded_refresh = false;
    let mut loaded_point = false;
    for (index, event) in after.iter().enumerate().skip(offset) {
        if let CatalogRequestEvent::Received { method, path, .. } = &event.event
            && path.contains("/namespaces")
        {
            // An untyped SELECT first looks for a table at the exact relation name.
            let select_table_probe = (select_start..select_end).contains(&index)
                && method == "GET"
                && path.ends_with("/namespaces/hot_refresh/tables/new_mv");
            ensure!(
                select_table_probe || allowed.iter().any(|suffix| path.ends_with(*suffix)),
                "point operations accessed unrelated catalog path {path}"
            );
            loaded_refresh |= method == "GET" && path.ends_with(refresh_view);
            loaded_point |= method == "GET" && path.ends_with(point_view);
        }
    }
    ensure!(loaded_refresh && loaded_point, "missing exact point loads");

    execute(
        context,
        b,
        "add a second MV in the explicitly listed scope",
        "CREATE MATERIALIZED VIEW system_mv_concurrent.hot_list.hidden_mv AS SELECT k FROM system_mv_concurrent.hot_list.source",
    )?;
    let forbidden = proxy.arm_wire_target(
        named_view_target(CatalogWireAction::LoadView, "hot_list", "hidden_mv"),
        PublicationFault::BeforeDispatchForbidden,
    )?;
    let offset = after.len();
    let listing = query(
        context,
        a,
        &format!(
            "{STATES} WHERE catalog_name = '{CATALOG}' AND schema_name = 'hot_list' ORDER BY name"
        ),
        "list the authorized scope without a local MV index",
    )?;
    let evidence = forbidden.finish()?;
    fs::write(
        context.scenario_root().join("hot-list-denial.txt"),
        evidence.summary(),
    )?;
    let requests = proxy.request_observations()?;
    ensure!(
        requests[offset..].iter().any(|event| matches!(&event.event,
            CatalogRequestEvent::Received { method, path, .. }
            if method == "GET" && path.ends_with("/namespaces/hot_list/views")
        )),
        "explicit inventory did not perform the authorized View LIST"
    );
    let listed_point = a.execute(format!(
        "{STATES} WHERE catalog_name = '{CATALOG}' AND schema_name = 'hot_list' AND name = 'new_mv'"
    ))?;
    let metadata = load_mv_storage_metadata(context, rest, "hot_list", "new_mv")?;
    ensure!(
        listing.rows == listed_point.rows
            && matches!(listing.rows.as_slice(), [row] if matches!(row.as_slice(),
                [TrinoValue::Text(name), TrinoValue::Text(uuid), TrinoValue::Text(state), TrinoValue::Null]
                if name == "new_mv" && Some(uuid.as_str()) == metadata["table-uuid"].as_str()
                    && state == "NEVER_PUBLISHED"
            )),
        "authorized listing leaked a denied MV or disagreed with the exact lake point result"
    );
    Ok(())
}

fn verify_distinct_pending_rebuild(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    peer: &novarocks_cluster_harness::CrossProcessCluster,
    rest: &str,
    first: (&FixtureControl, &FixtureControl),
    second: (&FixtureControl, &FixtureControl),
) -> Result<()> {
    use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;
    use std::collections::BTreeSet;

    const CATALOG: &str = "system_mv_concurrent";
    const TARGET: &str = "distinct_mv";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.distinct_mv";
    const PENDING: &str = "novarocks.doc.v2.mark.novarocks.mv~pending~";
    let pending_keys = |metadata: &serde_json::Value| -> Result<BTreeSet<String>> {
        Ok(metadata["properties"]
            .as_object()
            .context("missing S properties")?
            .keys()
            .filter(|key| key.starts_with(PENDING))
            .cloned()
            .collect())
    };
    select_catalog_and_database(context, a, CATALOG)?;
    for sql in [
        "CREATE TABLE system_mv_concurrent.ns.distinct_source (k1 INTEGER, v2 BIGINT, payload VARCHAR) WITH (format_version = 3)",
        "INSERT INTO system_mv_concurrent.ns.distinct_source SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))) FROM TABLE(sequence(1, 4096)) AS cold(id)",
        "INSERT INTO system_mv_concurrent.ns.distinct_source VALUES (1, 10, 'delete'), (2, 20, 'keep')",
        "CREATE MATERIALIZED VIEW system_mv_concurrent.ns.distinct_mv AS SELECT k1, v2 FROM system_mv_concurrent.ns.distinct_source WHERE v2 > 0",
        REFRESH,
        "DELETE FROM system_mv_concurrent.ns.distinct_source WHERE k1 = 1",
        "INSERT INTO system_mv_concurrent.ns.distinct_source VALUES (3, 30, 'append')",
    ] {
        execute(context, a, "prepare the two-Pending same-main race", sql)?;
    }
    let before = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    let storage = current_mv_storage_name(context, rest, "ns", TARGET)?;
    let offsets = [
        first.0.request_observations()?.len(),
        second.0.request_observations()?.len(),
    ];
    let a_request;
    let b_request;
    let a_marker = first
        .0
        .retain_mv_commit("ns", &storage, RetainedMvCommit::PendingMarker)?;
    let b_marker = second
        .0
        .retain_mv_commit("ns", &storage, RetainedMvCommit::PendingMarker)?;
    let deadline = context.deadline();
    a_request = spawn_refresh(
        context.sql_user().to_owned(),
        context.trino_port(),
        CATALOG,
        TARGET,
        deadline,
    );
    b_request = spawn_refresh(
        peer.sql_user().to_owned(),
        peer.runtime().fe_trino_port,
        CATALOG,
        TARGET,
        deadline,
    );
    let a_data = first
        .1
        .retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
    let b_data = second
        .1
        .retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
    wait_for_retained_mv_commit(context, &a_request, &a_marker, "hold actor A's own Pending")?;
    wait_for_retained_mv_commit(context, &b_request, &b_marker, "hold actor B's own Pending")?;
    let base_uuid = before["table-uuid"].as_str().context("missing S UUID")?;
    let base_snapshot = before["current-snapshot-id"].as_i64();
    let mut expected = BTreeSet::new();
    for (offset, proxy) in offsets.into_iter().zip([first.0, second.0]) {
        let requests = proxy.request_observations()?;
        let observed = requests[offset..]
            .iter()
            .filter_map(|event| match &event.event {
                CatalogRequestEvent::Received {
                    path,
                    mv_commit: Some(commit),
                    ..
                } if path.ends_with(&format!("/namespaces/ns/tables/{storage}"))
                    && commit.kinds.contains(&RetainedMvCommit::PendingMarker) =>
                {
                    Some(commit)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        ensure!(
            matches!(observed.as_slice(), [commit] if
                commit.expected_table_uuid.as_deref() == Some(base_uuid)
                    && commit.expected_main_snapshot == base_snapshot
                    && commit.set_marker_keys.len() == 1
                    && commit.removed_marker_keys.is_empty()),
            "marker request did not carry original same-main requirements: {observed:?}"
        );
        expected.insert(observed[0].set_marker_keys[0].clone());
    }
    ensure!(expected.len() == 2, "actors reused a Pending identity");
    ensure!(
        pending_keys(&load_mv_storage_metadata(context, rest, "ns", TARGET)?)?.is_empty(),
        "a marker appeared before both actors passed their original preparation"
    );
    for marker in [a_marker, b_marker] {
        let evidence = marker.finish()?;
        ensure!(
            evidence.summary().contains("downstream-success"),
            "a fenced Pending did not commit: {}",
            evidence.summary()
        );
    }
    wait_for_retained_mv_commit(context, &a_request, &a_data, "hold actor A's own data")?;
    wait_for_retained_mv_commit(context, &b_request, &b_data, "hold actor B's own data")?;
    let marked = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    assert_rest_snapshot_state_unchanged(&before, &marked)?;
    ensure!(
        pending_keys(&marked)? == expected,
        "both Pending keys must remain active"
    );

    context.action("force-stop the original actor A with both data requests retained");
    context.handle().kill_fe()?;
    ensure!(
        a_request
            .recv_timeout_after_original_coordinator_exit(
                context.remaining("observe original actor A after the kill")?
            )?
            .is_err(),
        "the original actor A returned success before publishing"
    );
    restart_coordinator(
        context,
        "restart actor A with ordinary catalog configuration",
    )?;
    let mut successor = connect(context)?;
    let failure = successor
        .execute(REFRESH)
        .expect_err("two Pending markers require rebuild");
    ensure!(
        mv_public_error(&failure)?
            .message
            .contains("multiple unresolved Pending markers"),
        "ordinary REFRESH did not report the exact two-Pending condition"
    );
    ensure!(
        load_mv_storage_metadata(context, rest, "ns", TARGET)? == marked,
        "ordinary REFRESH changed the two original obligations"
    );
    let rebuilt = query(
        context,
        &mut successor,
        "ALTER MATERIALIZED VIEW system_mv_concurrent.ns.distinct_mv EXECUTE rebuild",
        "rebuild exactly the target with both original Pending markers",
    )?;
    ensure!(
        rebuilt.update_type.as_deref() == Some("ALTER MATERIALIZED VIEW EXECUTE")
            && rebuilt.update_count.is_none()
            && rebuilt.columns.len() == 2
            && rebuilt.columns[0].name == "metric_name"
            && rebuilt.columns[0].type_signature.raw_type == "varchar"
            && rebuilt.columns[1].name == "metric_value"
            && rebuilt.columns[1].type_signature.raw_type == "bigint"
            && rebuilt.rows.is_empty()
            && rebuilt.pages >= 2,
        "unexpected explicit rebuild completion: {rebuilt:?}"
    );
    let after = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
    let after_head = after["current-snapshot-id"]
        .as_i64()
        .context("missing rebuilt S")?;
    let record = after["snapshots"]
        .as_array()
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|s| s["snapshot-id"].as_i64() == Some(after_head))
        })
        .and_then(|s| s["summary"]["novarocks.doc.v2.record.novarocks.mv~recovery"].as_str());
    ensure!(
        Some(after_head) != base_snapshot && pending_keys(&after)?.is_empty() && record.is_some(),
        "rebuild did not publish a recovery record and atomically remove the watched markers"
    );
    let mut displaced = Vec::new();
    for held in [a_data, b_data] {
        let trace = held.finish()?.summary();
        ensure!(
            trace.contains("downstream-conflict"),
            "an original fixed-main data request did not meet the rebuild's conflict: {trace}"
        );
        displaced.push(trace);
    }
    ensure!(
        b_request
            .recv_timeout(context.remaining("join the displaced actor B")?)?
            .is_err(),
        "actor B reported success against a replaced main"
    );
    ensure!(
        load_mv_storage_metadata(context, rest, "ns", TARGET)? == after,
        "an original late request changed the rebuild's exact publication"
    );
    assert_rows(
        context,
        &mut successor,
        "SELECT k1, v2 FROM system_mv_concurrent.ns.distinct_mv ORDER BY k1, v2",
        &[(2, 20), (3, 30)],
        "verify the resulting row bag after two pending operations and rebuild",
    )?;
    fs::write(
        context
            .scenario_root()
            .join("two-distinct-pending-rebuild.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "object": base_uuid,
            "original_main": base_snapshot,
            "pending_keys": expected,
            "rebuilt_main": after_head,
            "recovery_record": record,
            "displaced_dispatches": displaced,
        }))?,
    )?;
    *a = successor;
    Ok(())
}

fn verify_shared_pending_landing(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    peer: &novarocks_cluster_harness::CrossProcessCluster,
    rest: &str,
    first: &FixtureControl,
    second: &FixtureControl,
) -> Result<()> {
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.shared_mv";
    const SELECT: &str = "SELECT k1, v2 FROM system_mv_concurrent.ns.shared_mv ORDER BY k1, v2";
    const PENDING: &str = "novarocks.doc.v2.mark.novarocks.mv~pending~";
    for sql in [
        "CREATE TABLE system_mv_concurrent.ns.shared_source (k1 INTEGER, v2 BIGINT, payload VARCHAR) WITH (format_version = 3)",
        "INSERT INTO system_mv_concurrent.ns.shared_source SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))) FROM TABLE(sequence(1, 4096)) AS cold(id)",
        "INSERT INTO system_mv_concurrent.ns.shared_source VALUES (1, 10, 'first'), (2, 20, 'retained')",
        "CREATE MATERIALIZED VIEW system_mv_concurrent.ns.shared_mv AS SELECT k1, v2 FROM system_mv_concurrent.ns.shared_source WHERE v2 > 0",
        REFRESH,
    ] {
        execute(context, a, "prepare the shared ContentLocate fixture", sql)?;
    }
    let deadline = context.deadline();
    let peer_user = peer.sql_user().to_owned();
    let peer_port = peer.runtime().fe_trino_port;
    for (delete, insert, name, expected) in [
        (1, 3, "b-won", [(2, 20), (3, 30)]),
        (2, 4, "a-won", [(3, 30), (4, 40)]),
        (3, 5, "b-read-refused", [(4, 40), (5, 50)]),
        (4, 6, "b-write-refused", [(5, 50), (6, 60)]),
        (5, 7, "a-cancelled-before-data-dispatch", [(6, 60), (7, 70)]),
    ] {
        execute(
            context,
            a,
            "retract exactly one visible occurrence",
            &format!("DELETE FROM system_mv_concurrent.ns.shared_source WHERE k1 = {delete}"),
        )?;
        execute(
            context,
            a,
            "append a replacement visible occurrence",
            &format!(
                "INSERT INTO system_mv_concurrent.ns.shared_source VALUES ({insert}, {}, 'next')",
                insert * 10
            ),
        )?;
        let storage = current_mv_storage_name(context, rest, "ns", "shared_mv")?;
        let initial = load_metadata(context, rest, "ns", &storage)?;
        let actor_a;
        let cancel_a = name == "a-cancelled-before-data-dispatch";
        let mut prepare_hold = if cancel_a {
            Some(FileTrigger::create(
                &context
                    .scenario_root()
                    .join("shared-pending-cancel/mv-refresh-at-data-prepared.trigger"),
                "token=shared-pending-cancel\n",
            )?)
        } else {
            None
        };
        let held_a = if cancel_a {
            None
        } else {
            Some(first.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?)
        };
        actor_a = spawn_refresh(
            context.sql_user().to_owned(),
            context.trino_port(),
            "system_mv_concurrent",
            "shared_mv",
            deadline,
        );
        if let Some(held) = &held_a {
            wait_for_retained_mv_commit(context, &actor_a, held, "hold the original Pending data")?;
        } else {
            wait_for_fe_marker(
                context,
                &actor_a,
                &format!(
                    "{} phase=data-prepared token=shared-pending-cancel",
                    novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE,
                ),
                "wait for actor A before it can dispatch the original data",
            )?;
        }
        let marked = load_mv_storage_metadata(context, rest, "ns", "shared_mv")?;
        assert_rest_snapshot_state_unchanged(&initial, &marked)?;
        let original: Vec<_> = marked["properties"]
            .as_object()
            .context("MV lost its table properties")?
            .keys()
            .filter(|key| key.starts_with(PENDING))
            .cloned()
            .collect();
        ensure!(
            original.len() == 1,
            "actor A must publish exactly one original Pending"
        );
        let first_before = first.mutation_counts("ns", &storage);
        let second_before = second.mutation_counts("ns", &storage);
        if cancel_a {
            let actor_b;
            let held_b = second.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
            actor_b = spawn_refresh(
                peer_user.clone(),
                peer_port,
                "system_mv_concurrent",
                "shared_mv",
                deadline,
            );
            wait_for_retained_mv_commit(
                context,
                &actor_b,
                &held_b,
                "hold actor B's recovery data",
            )?;
            actor_a.cancel_original()?;
            prepare_hold.take().expect("original data hold").remove()?;
            ensure!(
                actor_a
                    .recv_timeout(context.remaining("join actor A after original cancellation")?)?
                    .is_err(),
                "the cancelled original actor completed its data publication",
            );
            require_content_commit_count(first_before, first.mutation_counts("ns", &storage), 0)?;
            ensure!(
                load_mv_storage_metadata(context, rest, "ns", "shared_mv")? == marked,
                "the cancelled original changed the shared Pending before B landed",
            );
            held_b.finish()?;
            actor_b.recv_timeout(context.remaining("join actor B after A cancelled")?)??;
            require_content_commit_count(second_before, second.mutation_counts("ns", &storage), 1)?;
        } else if matches!(name, "b-read-refused" | "b-write-refused") {
            let fault = if name == "b-read-refused" {
                second.arm_next_for_table(
                    PublicationAction::TableLoad.as_str(),
                    PublicationFault::BeforeDispatchForbidden.as_str(),
                    "ns",
                    "shared_source",
                )?
            } else {
                second.fault_mv_commit(
                    "ns",
                    &storage,
                    RetainedMvCommit::Publication,
                    PublicationFault::BeforeDispatchForbidden,
                )?
            };
            let rejection = b
                .execute(REFRESH)
                .expect_err("actor B must expose its original refusal");
            mv_public_error(&rejection)?;
            let evidence = fault.finish()?;
            ensure!(evidence.summary().contains("forbidden-not-dispatched"));
            require_content_commit_count(second_before, second.mutation_counts("ns", &storage), 0)?;
            ensure!(
                load_mv_storage_metadata(context, rest, "ns", "shared_mv")? == marked,
                "B's refusal changed the original actor's Pending",
            );
            held_a.expect("original publication held").finish()?;
            actor_a.recv_timeout(context.remaining("join actor A after B was refused")?)??;
            require_content_commit_count(first_before, first.mutation_counts("ns", &storage), 1)?;
        } else if name == "a-won" {
            let held_b = second.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
            let b_request = spawn_refresh(
                peer_user.clone(),
                peer_port,
                "system_mv_concurrent",
                "shared_mv",
                deadline,
            );
            wait_for_retained_mv_commit(
                context,
                &b_request,
                &held_b,
                "hold actor B's recovery data",
            )?;
            held_a.expect("original publication held").finish()?;
            actor_a.recv_timeout(context.remaining("join the winning original refresh")?)??;
            held_b.finish()?;
            ensure!(
                b_request
                    .recv_timeout(context.remaining("join the losing live recovery")?)?
                    .is_err(),
                "the second executor published after actor A consumed their common Pending"
            );
            require_content_commit_count(first_before, first.mutation_counts("ns", &storage), 1)?;
        } else {
            b.execute(REFRESH)
                .context("actor B must replay the original live Pending")?;
            held_a.expect("original publication held").finish()?;
            ensure!(
                actor_a
                    .recv_timeout(context.remaining("join the losing original refresh")?)?
                    .is_err(),
                "the first executor published after B consumed their common Pending"
            );
            require_content_commit_count(second_before, second.mutation_counts("ns", &storage), 1)?;
        }
        let final_metadata = load_mv_storage_metadata(context, rest, "ns", "shared_mv")?;
        let new = final_metadata["current-snapshot-id"]
            .as_i64()
            .context("winning replay omitted S")?;
        let head = final_metadata["snapshots"]
            .as_array()
            .and_then(|snapshots| {
                snapshots
                    .iter()
                    .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(new))
            })
            .context("winning replay omitted the final snapshot")?;
        ensure!(
            head["parent-snapshot-id"] == initial["current-snapshot-id"]
                && final_metadata["properties"].get(&original[0]).is_none()
                && final_metadata["properties"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .all(|key| !key.starts_with(PENDING)
                        && !key
                            .starts_with("novarocks.doc.v2.mark.novarocks.mv~pending-released~")),
            "shared replay must publish exactly one replacement for its original main and Pending"
        );
        assert_rows(
            context,
            a,
            SELECT,
            &expected,
            "compare the shared recovery's complete row bag",
        )?;
        let state = a.execute(
            "SELECT data_eligibility FROM system.runtime.materialized_view_states \
             WHERE catalog_name = 'system_mv_concurrent' AND schema_name = 'ns' AND name = 'shared_mv'",
        )?;
        ensure!(
            state.rows == [vec![TrinoValue::Text("SERVABLE".into())]],
            "shared replay did not restore the target's serving eligibility: {:?}",
            state.rows
        );
        fs::write(
            context
                .scenario_root()
                .join(format!("live-pending-{name}.json")),
            serde_json::to_vec_pretty(&serde_json::json!({
                "original_pending": original[0], "parent": initial["current-snapshot-id"], "publication": new,
            }))?,
        )?;
    }
    Ok(())
}

fn verify_cold_pending_replay(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
) -> Result<()> {
    use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;
    const CATALOG: &str = "system_mv_concurrent";
    const TARGET: &str = "shared_mv";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.shared_mv";
    const PENDING: &str = "novarocks.doc.v2.mark.novarocks.mv~pending~";
    for (empty_store, remove, add, expected) in [
        (false, 6, 8, [(7, 70), (8, 80)]),
        (true, 7, 9, [(8, 80), (9, 90)]),
    ] {
        a.execute(format!(
            "DELETE FROM {CATALOG}.ns.shared_source WHERE k1 = {remove}"
        ))?;
        a.execute(format!(
            "INSERT INTO {CATALOG}.ns.shared_source VALUES ({add}, {}, 'cold replay')",
            add * 10,
        ))?;
        let before = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
        let storage = current_mv_storage_name(context, rest, "ns", TARGET)?;
        let (original, hold) = {
            let hold = proxy.retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
            let original = spawn_refresh(
                context.sql_user().to_owned(),
                context.trino_port(),
                CATALOG,
                TARGET,
                context.deadline(),
            );
            (original, hold)
        };
        wait_for_retained_mv_commit(
            context,
            &original,
            &hold,
            "hold data before the cold restart",
        )?;
        let pending = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
        assert_rest_snapshot_state_unchanged(&before, &pending)?;
        let keys = pending["properties"]
            .as_object()
            .context("missing original MV properties")?
            .keys()
            .filter(|key| key.starts_with(PENDING))
            .collect::<Vec<_>>();
        ensure!(keys.len() == 1, "expected one exact Pending before FE exit");
        context.handle().kill_fe()?;
        ensure!(
            original
                .recv_timeout_after_original_coordinator_exit(
                    context.remaining("confirm the original Pending owner exited")?,
                )?
                .is_err(),
            "the original FE returned success while its data request was still held",
        );
        let files = context.handle().stopped_fe_state_store_files()?;
        ensure!(
            files.main_bytes.is_some(),
            "the stopped FE had no original Store"
        );
        if empty_store {
            context.handle().remove_stopped_fe_state_store()?;
        }
        let offset = proxy.request_observations()?.len();
        let deadline = context.deadline();
        context.handle().restart_fe_until(deadline)?;
        let mut successor = connect(context)?;
        execute(
            context,
            &mut successor,
            "replay the original Pending on the first business statement",
            REFRESH,
        )?;
        let requests = proxy.request_observations()?;
        ensure!(
            requests[offset..]
                .iter()
                .all(|observation| match &observation.event {
                    CatalogRequestEvent::Received { path, .. } if path.contains("/namespaces") =>
                        path.ends_with("/namespaces/ns/views/shared_mv")
                            || path.ends_with(&format!("/namespaces/ns/tables/{storage}"))
                            || path.ends_with("/namespaces/ns/tables/shared_source"),
                    _ => true,
                }),
            "cold strict replay discovered an unrelated catalog target"
        );
        let after = load_mv_storage_metadata(context, rest, "ns", TARGET)?;
        let (snapshot, record) = current_content_publication(&after)?;
        ensure!(
            after["table-uuid"] == pending["table-uuid"]
                && after["current-snapshot-id"] != pending["current-snapshot-id"]
                && after["properties"].get(keys[0].as_str()).is_none(),
            "the replacement FE failed to consume its original Pending and publish on the same object"
        );
        let receipt = hold.finish()?;
        ensure!(
            !receipt.summary().contains("downstream-success"),
            "the late original data request changed the strictly replayed output"
        );
        assert_rows(
            context,
            &mut successor,
            "SELECT k1, v2 FROM system_mv_concurrent.ns.shared_mv ORDER BY k1, v2",
            &expected,
            "compare the retained or empty Store replay's full bag",
        )?;
        fs::write(
            context.scenario_root().join(if empty_store {
                "pending-cold-empty-store.json"
            } else {
                "pending-cold-retained-store.json"
            }),
            serde_json::to_vec_pretty(&serde_json::json!({
                "target_uuid": after["table-uuid"],
                "original_pending": keys[0],
                "original_snapshot": pending["current-snapshot-id"],
                "replayed_snapshot": snapshot,
                "publication": record.frame,
                "first_statement_requests": &requests[offset..],
                "late_request": receipt.trace(),
            }))?,
        )?;
        *a = successor;
    }
    Ok(())
}

#[derive(Default)]
struct MvNameGraceRestart {
    fixture: Mutex<Option<(ManagedMvRestFixture, PublicationCatalogFixture)>>,
}

impl Scenario for MvNameGraceRestart {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
    }

    fn name(&self) -> &'static str {
        "mv/name-grace-restart"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let proxy = PublicationCatalogFixture::start(rest.rest_uri().to_owned())?;
        let launch = rest.static_launch(scenario_root, "system_mv_name_grace", proxy.uri())?;
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        ensure!(slot.is_none(), "managed MV fixture was initialized twice");
        *slot = Some((rest, proxy));
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        const CATALOG: &str = "system_mv_name_grace";
        const TARGET: &str = "orders_mv";
        const CREATE: &str = "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders";
        const READ: &str = "SELECT k1, v2 FROM orders_mv ORDER BY k1";
        require_three_backends(context)?;
        let (rest_uri, proxy) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let (rest, proxy) = fixture
                .as_ref()
                .context("managed MV fixture is missing after cluster launch")?;
            (rest.rest_uri().to_owned(), proxy.control()?)
        };
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, CATALOG, true)?;
        execute(
            context,
            &mut conn,
            "create the original MV generation",
            CREATE,
        )?;
        refresh(context, &mut conn, TARGET)?;
        let dropped = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;
        let dropped_response = proxy.arm_wire_target(
            named_view_target(CatalogWireAction::DropView, "ns", TARGET),
            PublicationFault::AfterCommitBeforeResponse,
        )?;
        let outcome = conn.execute("DROP MATERIALIZED VIEW orders_mv");
        let evidence = dropped_response.finish()?;
        ensure!(
            evidence
                .summary()
                .contains("response-dropped-after-downstream-success")
                && outcome.is_err(),
            "the applied DROP did not expose its lost response: {outcome:?}; {}",
            evidence.summary(),
        );
        execute(
            context,
            &mut conn,
            "reuse the name immediately after the applied DROP lost its response",
            CREATE,
        )?;
        let reissued = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;
        ensure!(
            dropped["table-uuid"] != reissued["table-uuid"],
            "the immediate successor retained the dropped object's UUID",
        );
        let reissued_storage = current_mv_storage_name(context, &rest_uri, "ns", TARGET)?;
        let counts = proxy.mutation_counts("ns", &reissued_storage);
        let first_status = status(context, &mut conn, CATALOG, TARGET)?;
        let second_status = status(context, &mut conn, CATALOG, TARGET)?;
        ensure!(
            first_status == second_status
                && property(&first_status, "UnsettledEffects")? == "0"
                && counts == proxy.mutation_counts("ns", &reissued_storage)
                && reissued == load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?,
            "status confused the removed object's effect with its successor or wrote to the lake",
        );
        refresh(context, &mut conn, TARGET)?;
        let original = load_mv_storage_metadata(context, &rest_uri, "ns", TARGET)?;

        let fault = proxy.arm_wire_target(
            named_view_target(CatalogWireAction::DropView, "ns", TARGET),
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit,
        )?;
        let user = context.sql_user().to_owned();
        let port = context.trino_port();
        let deadline = context.deadline();
        let original_drop = spawn_cancellable_sql_actor(move |cancellation| {
            let mut session = SqlSession::new(&user, port, deadline)?;
            session.execute(format!("USE {CATALOG}.ns"))?;
            run_original_mv_statement(
                &mut session,
                "DROP MATERIALIZED VIEW orders_mv",
                deadline,
                &cancellation,
            )
        });
        fault.wait_until_retained(deadline)?;
        context
            .handle()
            .kill_fe()
            .context("kill the FE while the proxy owns its original DROP")?;
        expect_refresh_failure_after_fe_exit(
            context,
            original_drop,
            "join the original DROP client after FE exit",
        )?;
        drop(conn);
        restart_coordinator(
            context,
            "restart FE while the original DROP remains retained",
        )?;

        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, CATALOG)?;
        execute(
            context,
            &mut conn,
            "create an unrelated name while the previous DROP is retained",
            "CREATE MATERIALIZED VIEW independent_mv AS SELECT k1, v2 FROM orders",
        )?;
        execute(
            context,
            &mut conn,
            "drop the unrelated name without a startup declaration",
            "DROP MATERIALIZED VIEW independent_mv",
        )?;
        assert_rows(
            context,
            &mut conn,
            READ,
            &[(1, 10), (2, 20)],
            "read the original object",
        )?;
        externally_drop_rest_view(context, &rest_uri, "ns", TARGET)?;
        execute(
            context,
            &mut conn,
            "create a successor under the old public name",
            CREATE,
        )?;
        refresh(context, &mut conn, TARGET)?;
        let successor_storage = current_mv_storage_name(context, &rest_uri, "ns", TARGET)?;
        let successor = load_metadata(context, &rest_uri, "ns", &successor_storage)?;
        ensure!(
            original["table-uuid"] != successor["table-uuid"],
            "recreated object reused the old UUID"
        );

        let evidence = fault.finish()?;
        ensure!(
            evidence.summary().contains("downstream-success"),
            "retained old DROP did not succeed at the catalog: {}",
            evidence.summary()
        );
        let loaded = Client::builder()
            .no_proxy()
            .timeout(context.remaining("confirm the old DROP landed at REST")?)
            .build()?
            .get(format!(
                "{}/v1/namespaces/ns/views/{TARGET}",
                rest_uri.trim_end_matches('/')
            ))
            .send()?;
        ensure!(
            loaded.status() == reqwest::StatusCode::NOT_FOUND,
            "first arrival of the original named DROP did not remove the successor View"
        );
        ensure!(
            successor == load_metadata(context, &rest_uri, "ns", &successor_storage)?,
            "the retained View DROP changed the successor's separately owned storage"
        );

        comment_carry::verify_comment_carry_cold_exit(
            context, &mut conn, &proxy, &rest_uri, CATALOG,
        )
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?
            .take();
        if let Some((mut rest, mut proxy)) = fixture {
            control_plan::with_cleanup(proxy.shutdown(), rest.shutdown())
        } else {
            Ok(())
        }
    }
}

mod storage_oracle;
use storage_oracle::{CapturedStorage, StorageRowOracle};

struct MvContentEffect {
    owner: MvNameGraceRestart,
    kind: RetainedMvCommit,
    unknown: bool,
    initial_fault: super::sql_execution_controls::SqlIntentOwner,
}

impl MvContentEffect {
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW orders_mv";

    fn new(kind: RetainedMvCommit) -> Self {
        Self {
            owner: MvNameGraceRestart::default(),
            kind,
            unknown: false,
            initial_fault: Default::default(),
        }
    }

    fn unknown(kind: RetainedMvCommit) -> Self {
        Self {
            unknown: true,
            ..Self::new(kind)
        }
    }

    fn run_refresh_with_missing_insert(
        &self,
        context: &mut ScenarioContext,
        conn: &mut SqlSession,
    ) -> Result<()> {
        let selected = self.initial_fault.take(0)?;
        let pending = conn.submit(Self::REFRESH)?;
        let (pending, observation) = selected.arm_pending(context, pending, Self::REFRESH)?;
        let cancel = pending.cancel_handle();
        let updated = conn.run_pending(pending);
        let hits = (|| {
            let mut hits = 0;
            for &(index, kind) in &selected.faults {
                hits += usize::from(context.handle().selected_query_lifecycle_fault_hit(
                    index,
                    kind,
                    &selected.token,
                )?);
            }
            ensure!(
                hits == 1,
                "the original one-row content insertion had {hits} fault hits"
            );
            Ok(())
        })();
        let mut cleanup = if mv_response_needs_cancel(&updated) {
            cancel
                .delete(selected.deadline)
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        for &(index, kind) in &selected.faults {
            let ended =
                context
                    .handle()
                    .end_selected_query_lifecycle_fault(index, kind, &selected.token);
            cleanup = control_plan::with_cleanup(cleanup, ended);
        }
        cleanup = control_plan::with_cleanup(
            cleanup,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, selected.deadline),
        );
        mv_response_with_cleanup(updated, control_plan::with_cleanup(hits, cleanup))??;
        Ok(())
    }
}

impl Scenario for MvContentEffect {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.refresh")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS);
        if self.kind == RetainedMvCommit::Retirement {
            declaration
                .with_fixture(ScenarioFixture::PrivateRestWithSpark)
                .with_observation(ScenarioObservation::Prelaunch(
                    "Authorize retirement-only content apply and its original successor",
                ))
        } else {
            declaration
        }
    }

    fn name(&self) -> &'static str {
        match (self.unknown, self.kind) {
            (false, RetainedMvCommit::Publication) => "mv/content-late-landing",
            (false, RetainedMvCommit::Retirement) => "mv/content-late-retirement",
            (false, RetainedMvCommit::PendingMarker) => "mv/content-late-pending-marker",
            (true, RetainedMvCommit::Publication) => "mv/content-unknown-publication",
            (true, RetainedMvCommit::Retirement) => "mv/content-unknown-retirement",
            (true, RetainedMvCommit::PendingMarker) => "mv/content-unknown-pending-marker",
            (
                _,
                RetainedMvCommit::PendingReleased
                | RetainedMvCommit::ManagementSlot
                | RetainedMvCommit::AggregateState,
            ) => {
                unreachable!("these effects have separate scenarios")
            }
        }
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        self.owner.launch_config_until(scenario_root, deadline)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        if self.kind != RetainedMvCommit::Retirement {
            return Ok(None);
        }
        let fault = novarocks_failpoint::QueryLifecycleFaultKind::MvContentApplyDropInsert.as_str();
        let mut plan = self.initial_fault.freeze(
            vec![super::sql_execution_controls::StatementSpec {
                sql: Self::REFRESH.into(),
                faults: (0..cluster_size).map(|index| (index, fault)).collect(),
                observations: vec![],
            }],
            &[],
            cluster_size,
            deadline,
        )?;
        if !self.unknown {
            let successor = plan.reserve_launch(RoleSlot::Coordinator)?;
            plan.authorize_ordinary_launch(&successor)?;
        }
        plan.validate_selected_intents(cluster_size)?;
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        const CATALOG: &str = "system_mv_name_grace";
        const TARGET: &str = "orders_mv";
        const READ: &str = "SELECT k1, v2 FROM orders_mv ORDER BY k1";
        require_three_backends(context)?;
        let (rest_uri, proxy, row_reader) = {
            let fixture = self
                .owner
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let (rest, proxy) = fixture.as_ref().context("managed MV fixture is missing")?;
            (
                rest.rest_uri().to_owned(),
                proxy.control()?,
                (self.kind == RetainedMvCommit::Retirement)
                    .then(|| StorageRowOracle::new(rest))
                    .transpose()?,
            )
        };

        let mut conn = connect(context)?;
        prepare_content_effect_source(context, &mut conn, CATALOG)?;

        let storage = CapturedStorage::capture(context, &rest_uri, TARGET)?;
        if let Some(row_reader) = row_reader.as_ref() {
            self.run_refresh_with_missing_insert(context, &mut conn)?;
            let partial = storage.load(context, &rest_uri)?;
            storage.assert_rows(
                context,
                row_reader,
                &partial,
                &[(2, 20)],
                ["k1", "v2"],
                "injected-insert-missing",
            )?;
            execute(
                context,
                &mut conn,
                "disable rewrite for the independent source bag",
                "SET SESSION novarocks_enable_materialized_view_rewrite = false",
            )?;
            assert_rows(
                context,
                &mut conn,
                "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1",
                &[(2, 20), (3, 30)],
                "read the source row missing from the published result",
            )?;
            execute(
                context,
                &mut conn,
                "retract the missing source occurrence",
                "DELETE FROM orders WHERE k1 = 3",
            )?;
            assert_content_refresh_explain(context, &mut conn, "ContentLocate")?;
        }

        let original = storage.load(context, &rest_uri)?;
        if self.unknown {
            return observe_unknown_content_effect(
                context, &mut conn, &rest_uri, &proxy, self.kind, &storage, &original,
            );
        }
        let original_snapshot = original["current-snapshot-id"]
            .as_i64()
            .context("the original visible MV has no Current snapshot")?;
        let fault = proxy.retain_mv_commit("ns", &storage.name, self.kind)?;
        let deadline = context.deadline();
        let old_refresh = spawn_refresh(
            context.sql_user().to_owned(),
            context.trino_port(),
            CATALOG,
            TARGET,
            deadline,
        );
        fault.wait_until_retained(deadline)?;
        context
            .handle()
            .kill_fe()
            .context("kill the FE while the proxy owns its original main-advancing publication")?;
        expect_refresh_failure_after_fe_exit(
            context,
            old_refresh,
            "join the old refresh after the FE exits",
        )?;
        drop(conn);
        restart_coordinator(context, "replace FE while the stale request remains held")?;

        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, CATALOG)?;
        require_nonaggregate_management_after_restart(context, &mut conn, CATALOG, TARGET)?;
        let strategy = if self.kind == RetainedMvCommit::PendingMarker {
            "ContentLocate"
        } else {
            "StrictRecovery"
        };
        assert_content_refresh_explain(context, &mut conn, strategy)?;
        if self.kind == RetainedMvCommit::Retirement {
            let retirement = conn
                .execute(Self::REFRESH)
                .expect_err("the successor must report the genuine delete deficit");
            ensure!(
                mv_public_error(&retirement)?
                    .message
                    .contains("requires an explicit rebuild"),
                "the replacement FE did not retire the original insufficient target"
            );
        } else {
            refresh(context, &mut conn, TARGET)?;
            assert_rows(
                context,
                &mut conn,
                READ,
                &[(2, 20), (3, 30)],
                "read the successor publication",
            )?;
        }
        let successor = storage.load(context, &rest_uri)?;
        let successor_snapshot = successor["current-snapshot-id"]
            .as_i64()
            .context("the replacement FE produced no Current snapshot")?;
        ensure!(
            successor_snapshot != original_snapshot,
            "the replacement FE did not advance main before releasing the old request"
        );
        if self.kind == RetainedMvCommit::Retirement {
            let selected = successor["snapshots"]
                .as_array()
                .and_then(|snapshots| {
                    snapshots.iter().find(|snapshot| {
                        snapshot["snapshot-id"].as_i64() == Some(successor_snapshot)
                    })
                })
                .context("REST did not retain the replacement FE's Current retirement snapshot")?;
            ensure!(
                selected["summary"]
                    .get("novarocks.doc.v2.record.novarocks.mv~retirement")
                    .is_some()
                    && selected["summary"]
                        .get("novarocks.doc.v2.record.novarocks.mv~publication")
                        .is_none(),
                "the replacement FE's Current snapshot does not prove retirement"
            );
        }

        let evidence = fault.finish()?;
        let trace = evidence.summary();
        fs::write(
            context.scenario_root().join("retained-mv-request.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "original_snapshot":original_snapshot,
                "successor_snapshot":successor_snapshot,
                "effect":self.kind,
                "events":evidence.trace(),
            }))?,
        )?;
        ensure!(
            trace.contains("downstream-conflict")
                && trace.matches("request-forwarded").count() == 1,
            "old publication did not encounter one actual conditional conflict: {trace}"
        );
        let after_release = storage.load(context, &rest_uri)?;
        assert_rest_snapshot_state_unchanged(&successor, &after_release)?;
        if self.kind == RetainedMvCommit::PendingMarker {
            let marker_properties = |metadata: &serde_json::Value| {
                metadata["properties"]
                    .as_object()
                    .into_iter()
                    .flat_map(|props| {
                        props
                            .iter()
                            .filter(|(key, _)| {
                                key.starts_with("novarocks.doc.v2.mark.novarocks.mv~pending~")
                            })
                            .map(|(key, value)| (key.clone(), value.clone()))
                    })
                    .collect::<std::collections::BTreeMap<_, _>>()
            };
            ensure!(
                marker_properties(&successor) == marker_properties(&after_release),
                "the old Pending marker entered the successor's metadata"
            );
        }
        let status = status(context, &mut conn, CATALOG, TARGET)?;
        ensure!(
            property(&status, "UnsettledEffects")? == "0",
            "the stale effect created an MV management barrier"
        );
        if self.kind == RetainedMvCommit::Retirement {
            execute(
                context,
                &mut conn,
                "make the base bag distinct from retired storage",
                "INSERT INTO orders VALUES (4, 40, 'new')",
            )?;
            execute(
                context,
                &mut conn,
                "allow ordinary rewrite selection",
                "SET SESSION novarocks_enable_materialized_view_rewrite = true",
            )?;
            assert_rows(
                context,
                &mut conn,
                "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1",
                &[(2, 20), (4, 40)],
                "prove a rewritten reader does not use the retired target",
            )?;
            assert_rows(
                context,
                &mut conn,
                READ,
                &[(2, 20), (4, 40)],
                "public V expands to the latest source bag after retirement",
            )
        } else {
            assert_rows(
                context,
                &mut conn,
                READ,
                &[(2, 20), (3, 30)],
                "prove the old request did not alter the reader's bag",
            )
        }
    }

    fn teardown(&self) -> Result<()> {
        self.owner.teardown()
    }
}
fn prepare_content_effect_source(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
) -> Result<()> {
    setup_orders_fixture_rest(context, conn, catalog, false)?;
    execute(
        context,
        conn,
        "keep separate cold and visible input files",
        "ALTER TABLE orders ADD COLUMN payload VARCHAR",
    )?;
    execute(
        context,
        conn,
        "write the filtered source file",
        "INSERT INTO orders SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))) FROM TABLE(sequence(1, 4096)) AS cold(id)",
    )?;
    execute(
        context,
        conn,
        "seed visible rows",
        "INSERT INTO orders VALUES (1, 10, 'first'), (2, 20, 'retained')",
    )?;
    execute(
        context,
        conn,
        "create a visible projection MV",
        "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders WHERE v2 > 0",
    )?;
    refresh(context, conn, "orders_mv")?;
    execute(
        context,
        conn,
        "remove a source occurrence",
        "DELETE FROM orders WHERE k1 = 1",
    )?;
    execute(
        context,
        conn,
        "add the next source occurrence",
        "INSERT INTO orders VALUES (3, 30, 'next')",
    )?;
    assert_content_refresh_explain(context, conn, "ContentLocate")
}

fn require_local_content_effect_count(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    expected: &str,
) -> Result<()> {
    const ACTION: &str = "observe local effects on the original target without changing them";
    context.action(ACTION);
    loop {
        let state = status(context, conn, "system_mv_name_grace", "orders_mv")?;
        let count = property(&state, "UnsettledEffects")?;
        // A CommitUnknown response can precede retirement of its original writer.
        // A read-only status observation leaves the effect available for reconciliation.
        let awaiting_unknown = expected == "1" && count == "0";
        ensure!(
            property(&state, "Phase")? == "MANAGEABLE" && (count == expected || awaiting_unknown),
            "unexpected local unsettled effect count or lake manageability: {state:?}"
        );
        if !awaiting_unknown {
            return Ok(());
        }
        let remaining = context.remaining(ACTION).with_context(|| {
            format!("expected {expected} unsettled effect, last state: {state:?}")
        })?;
        thread::sleep(POLL_INTERVAL.min(remaining));
    }
}

fn observe_unknown_content_effect(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest_uri: &str,
    proxy: &FixtureControl,
    kind: RetainedMvCommit,
    storage: &CapturedStorage,
    original: &serde_json::Value,
) -> Result<()> {
    const TARGET: &str = "orders_mv";
    const READ: &str = "SELECT k1, v2 FROM orders_mv ORDER BY k1";
    const SOURCE: &str = "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1";
    const PUBLICATION: &str = "novarocks.doc.v2.record.novarocks.mv~publication";
    const RETIREMENT: &str = "novarocks.doc.v2.record.novarocks.mv~retirement";
    const PENDING: &str = "novarocks.doc.v2.mark.novarocks.mv~pending~";
    const INVALID: &str = "novarocks.doc.v2.mark.novarocks.mv~invalid~";
    let original_snapshot = original["current-snapshot-id"]
        .as_i64()
        .context("the original MV has no Current snapshot")?;
    execute(
        context,
        conn,
        "disable MV rewrite for the independent source bag",
        "SET SESSION novarocks_enable_materialized_view_rewrite = false",
    )?;
    let response_fault = if kind == RetainedMvCommit::Publication {
        PublicationFault::AfterCommitBeforeResponseHideTableLoad
    } else {
        PublicationFault::AfterCommitBeforeResponse
    };
    let fault = proxy.fault_mv_commit("ns", &storage.name, kind, response_fault)?;
    context.action("drop the original MV response after its exact REST effect commits");
    let response = conn.execute(MvContentEffect::REFRESH);
    let evidence = fault.finish()?;
    let committed = storage.load(context, rest_uri)?;
    let committed_snapshot = committed["current-snapshot-id"]
        .as_i64()
        .context("REST did not retain the current MV snapshot")?;
    fs::write(
        context.scenario_root().join("unknown-content-effect.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "effect": kind,
            "original_snapshot": original_snapshot,
            "committed_snapshot": committed_snapshot,
            "response": response.as_ref().err().map(ToString::to_string),
            "events": evidence.trace(),
        }))?,
    )?;
    let trace = evidence.summary();
    ensure!(
        trace.contains("response-dropped-after-downstream-success")
            && trace.matches("request-forwarded").count() == 1,
        "the selected effect did not lose one actual successful response: {trace}"
    );
    let failure = response.expect_err("refresh must report the original response loss");
    let failure = mv_public_error(&failure)?;
    require_local_content_effect_count(
        context,
        conn,
        if kind == RetainedMvCommit::PendingMarker {
            "0"
        } else {
            "1"
        },
    )?;
    if kind == RetainedMvCommit::PendingMarker {
        // A proved committed Pending may receive the original NotStarted
        // release. The failed statement cannot publish target rows.
        assert_rest_snapshot_state_unchanged(original, &committed)?;
        let old = original["properties"]
            .as_object()
            .context("missing original MV properties")?;
        let properties = committed["properties"]
            .as_object()
            .context("missing committed MV properties")?;
        let newly_pending = properties
            .keys()
            .filter(|key| key.starts_with(PENDING) && !old.contains_key(*key))
            .collect::<Vec<_>>();
        let [key] = newly_pending.as_slice() else {
            bail!(
                "the lost response did not produce exactly one Pending marker: {newly_pending:?}"
            );
        };
        let release = key.replacen("~pending~", "~pending-released~", 1);
        let strategy = if properties.contains_key(&release) {
            "ContentLocate"
        } else {
            "StrictRecovery"
        };
        assert_content_refresh_explain(context, conn, strategy)?;
        refresh(context, conn, TARGET)?;
        let expected = [(2, 20), (3, 30)];
        assert_rows(
            context,
            conn,
            READ,
            &expected,
            "publish the same original source window",
        )?;
        require_local_content_effect_count(context, conn, "0")?;
        return assert_rows(
            context,
            conn,
            SOURCE,
            &expected,
            "compare recovery with the independent source bag",
        );
    }
    ensure!(
        committed_snapshot != original_snapshot,
        "the selected REST effect did not advance main"
    );
    let snapshot = committed["snapshots"]
        .as_array()
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(committed_snapshot))
        })
        .context("REST did not retain the committed content snapshot")?;
    if kind == RetainedMvCommit::Retirement {
        ensure!(
            snapshot["summary"].get(RETIREMENT).is_some()
                && snapshot["summary"].get(PUBLICATION).is_none()
                && committed["properties"]
                    .as_object()
                    .is_some_and(|properties| {
                        properties.keys().any(|key| key.starts_with(INVALID))
                    }),
            "the lost retirement response has no durable retirement and Invalid evidence"
        );
        let next = conn
            .execute(MvContentEffect::REFRESH)
            .expect_err("the next refresh must still respect Invalid");
        ensure!(
            mv_public_error(&next)?
                .message
                .contains("requires an explicit rebuild"),
            "the next refresh did not confirm the original retirement: {next}"
        );
        let after = storage.load(context, rest_uri)?;
        assert_rest_snapshot_state_unchanged(&committed, &after)?;
        require_local_content_effect_count(context, conn, "0")?;
        execute(
            context,
            conn,
            "make the source bag distinct from the durably retired result",
            "INSERT INTO orders VALUES (4, 40, 'new')",
        )?;
        assert_rows(
            context,
            conn,
            READ,
            &[(2, 20), (4, 40)],
            "read the current source through V after the durable retirement",
        )?;
        return assert_rest_snapshot_state_unchanged(&after, &storage.load(context, rest_uri)?);
    }
    ensure!(
        kind == RetainedMvCommit::Publication
            && failure.error_name == "ICEBERG_COMMIT_ERROR"
            && failure.error_type == "EXTERNAL"
            && failure.message.contains("[CommitUnknown]")
            && snapshot["summary"].get(PUBLICATION).is_some()
            && snapshot["summary"].get(RETIREMENT).is_none(),
        "the lost data publication response did not preserve its typed outcome and durable record: {failure:?}"
    );
    assert_rows(
        context,
        conn,
        READ,
        &[(2, 20), (3, 30)],
        "read the already committed publication",
    )?;
    execute(
        context,
        conn,
        "retract a new source occurrence",
        "DELETE FROM orders WHERE k1 = 2",
    )?;
    execute(
        context,
        conn,
        "add a new source occurrence",
        "INSERT INTO orders VALUES (4, 40, 'successor')",
    )?;
    refresh(context, conn, TARGET)?;
    let expected = [(3, 30), (4, 40)];
    assert_rows(
        context,
        conn,
        READ,
        &expected,
        "refresh from the already committed watermark",
    )?;
    require_local_content_effect_count(context, conn, "0")?;
    assert_rows(
        context,
        conn,
        SOURCE,
        &expected,
        "compare the successor with the independent source bag",
    )
}

#[derive(Default)]
struct MvContentPendingRecovery {
    fixture: Mutex<Option<ContentRecoveryFixture>>,
    mode: ContentRecoveryMode,
}

struct ContentRecoveryFixture {
    rest: ManagedMvRestFixture,
    proxy: Option<PublicationCatalogFixture>,
}

struct CommittedContentWindow {
    phase: &'static str,
    token: &'static str,
    retract: &'static str,
    append: &'static str,
    expected: [(i32, i64); 2],
}

const COMMITTED_CONTENT_WINDOWS: [CommittedContentWindow; 2] = [
    CommittedContentWindow {
        phase: "write-committed",
        token: "content-write-committed",
        retract: "DELETE FROM orders WHERE k1 = 2",
        append: "INSERT INTO orders VALUES (4, 40, 'next-write')",
        expected: [(3, 30), (4, 40)],
    },
    CommittedContentWindow {
        phase: "publication-committed",
        token: "content-publication-committed",
        retract: "DELETE FROM orders WHERE k1 = 3",
        append: "INSERT INTO orders VALUES (5, 50, 'next-publication')",
        expected: [(4, 40), (5, 50)],
    },
];

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum ContentRecoveryMode {
    #[default]
    Restart,
    SlotChange,
    Budget,
}

impl MvContentPendingRecovery {
    const CATALOG: &str = "system_mv_content_pending";
    const TARGET: &str = "orders_mv";
    const CLOSE_TOKEN: &str = "content-pending-exact-enumeration-close";
    const REPLAY_OBSERVATION_TOKEN: &str = "content-strict-replay";
    const REFRESH: &str = "REFRESH MATERIALIZED VIEW orders_mv";
    const MV_READ: &str = "SELECT k1, v2 FROM orders_mv ORDER BY k1";
    const SOURCE_READ: &str = "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1";
}

impl Scenario for MvContentPendingRecovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(if self.mode == ContentRecoveryMode::Budget {
                ScenarioFixture::PrivateRest
            } else {
                ScenarioFixture::PrivateRestWithSpark
            })
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the selected pending recovery phase and its successor",
            ))
    }

    fn name(&self) -> &'static str {
        match self.mode {
            ContentRecoveryMode::Restart => "mv/content-strict-recovery-restart",
            ContentRecoveryMode::SlotChange => "mv/content-pending-slot-change",
            ContentRecoveryMode::Budget => "mv/content-deployment-budget",
        }
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fixture = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let proxy = PublicationCatalogFixture::start(fixture.rest_uri().to_owned())?;
        let mut launch = fixture.static_launch(scenario_root, Self::CATALOG, proxy.uri())?;
        if self.mode == ContentRecoveryMode::Budget {
            launch.config_overlay.set(
                RoleTarget::Fe,
                RoleFile::Sidecar,
                "novarocks.runtime.optimizer-query-mem-limit-bytes",
                "1",
            );
        }
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        ensure!(slot.is_none(), "managed MV fixture was initialized twice");
        *slot = Some(ContentRecoveryFixture {
            rest: fixture,
            proxy: Some(proxy),
        });
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        if self.mode == ContentRecoveryMode::Budget {
            return Ok(None);
        }
        let mut launches = vec![FeLaunchIntent::MvActions(vec![
            control_plan::close_content_target(
                Self::CATALOG,
                "ns",
                Self::TARGET,
                Self::CLOSE_TOKEN,
            ),
        ])];
        if self.mode == ContentRecoveryMode::Restart {
            for (ordinal, window) in COMMITTED_CONTENT_WINDOWS.iter().enumerate() {
                let actions = vec![control_plan::recovery(
                    window.token,
                    Self::CATALOG,
                    "ns",
                    Self::TARGET,
                    window.phase,
                    window.token,
                    &scenario_root.join("content-committed-faults"),
                )?];
                let launch = if ordinal == 0 {
                    FeLaunchIntent::ObservedMvWriter {
                        actions,
                        token: Self::REPLAY_OBSERVATION_TOKEN,
                    }
                } else {
                    FeLaunchIntent::MvActions(actions)
                };
                launches.push(launch);
            }
        }
        launches.push(FeLaunchIntent::Ordinary);
        control_plan::plan(cluster_size, deadline, launches).map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (rest_uri, proxy, row_reader) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let fixture = fixture
                .as_ref()
                .context("managed MV fixture is missing after cluster launch")?;
            (
                fixture.rest.rest_uri().to_owned(),
                fixture
                    .proxy
                    .as_ref()
                    .map(|proxy| proxy.control())
                    .transpose()?,
                (self.mode != ContentRecoveryMode::Budget)
                    .then(|| StorageRowOracle::new(&fixture.rest))
                    .transpose()?,
            )
        };
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, Self::CATALOG, false)?;
        execute(
            context,
            &mut conn,
            "widen the original source files",
            "ALTER TABLE orders ADD COLUMN payload VARCHAR",
        )?;
        execute(
            context,
            &mut conn,
            "write a separate filtered source file",
            "INSERT INTO orders SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))) FROM TABLE(sequence(1, 4096)) AS cold(id)",
        )?;
        execute(
            context,
            &mut conn,
            "seed the visible source rows",
            "INSERT INTO orders VALUES (1, 10, 'first'), (2, 20, 'retained')",
        )?;
        execute(
            context,
            &mut conn,
            "create a projection MV",
            "CREATE MATERIALIZED VIEW orders_mv WITH (partitioning = ARRAY['k1']) AS SELECT k1, v2 FROM orders WHERE v2 > 0",
        )?;
        refresh(context, &mut conn, Self::TARGET)?;
        execute(
            context,
            &mut conn,
            "retract a visible source row",
            "DELETE FROM orders WHERE k1 = 1",
        )?;
        execute(
            context,
            &mut conn,
            "append the next visible source row",
            "INSERT INTO orders VALUES (3, 30, 'next')",
        )?;
        if self.mode == ContentRecoveryMode::Budget {
            let proxy = proxy
                .as_ref()
                .context("budget scenario has no REST recorder")?;
            let storage = current_mv_storage_name(context, &rest_uri, "ns", Self::TARGET)?;
            let before = proxy.mutation_counts("ns", &storage);
            let status_before = status(context, &mut conn, Self::CATALOG, Self::TARGET)?;
            let plan = query(
                context,
                &mut conn,
                "EXPLAIN REFRESH MATERIALIZED VIEW orders_mv",
                "prove the original deployment budget rejects the content candidate",
            )?;
            let lines = mv_text_lines(&plan)?;
            ensure!(
                lines
                    .iter()
                    .any(|(line,)| line == "MV refresh: FullReplace")
                    && lines.iter().any(|(line,)| {
                        line.starts_with("ContentLocate unavailable: MV content location estimate")
                            && line.contains("exceeds its deployment budget 1 bytes")
                    }),
                "a low deployment budget did not select its admitted complete fallback: {lines:?}"
            );
            let after_explain = proxy.mutation_counts("ns", &storage);
            refresh(context, &mut conn, Self::TARGET)?;
            require_no_change_refresh(context, &mut conn, Self::REFRESH)?;
            let after_refresh = proxy.mutation_counts("ns", &storage);
            let status_after = status(context, &mut conn, Self::CATALOG, Self::TARGET)?;
            fs::write(
                context
                    .scenario_root()
                    .join("content-budget-target-commits.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "target": Self::TARGET,
                    "before": before.table_commit_forwarded,
                    "after_explain": after_explain.table_commit_forwarded,
                    "after_refresh": after_refresh.table_commit_forwarded,
                    "status_before": status_before,
                    "status_after": status_after,
                }))?,
            )?;
            require_content_commit_count(before, after_explain, 0)?;
            require_content_commit_count(before, after_refresh, 1)?;
            for name in ["Phase", "UnsettledEffects"] {
                ensure!(
                    property(&status_before, name)? == property(&status_after, name)?,
                    "budget refusal changed the target management status {name}"
                );
            }
            assert_rows(
                context,
                &mut conn,
                "SELECT k1, v2 FROM orders_mv ORDER BY k1",
                &[(2, 20), (3, 30)],
                "validate the independent source bag after the admitted FullReplace",
            )?;
            execute(
                context,
                &mut conn,
                "disable MV rewrite for the full source check",
                "SET SESSION novarocks_enable_materialized_view_rewrite = false",
            )?;
            return assert_rows(
                context,
                &mut conn,
                "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1",
                &[(2, 20), (3, 30)],
                "read the complete original source after admission rejects ContentLocate",
            );
        }
        assert_content_refresh_explain(context, &mut conn, "ContentLocate")?;
        let storage = CapturedStorage::capture(context, &rest_uri, Self::TARGET)?;
        let row_reader = row_reader.context("missing physical storage projection reader")?;

        let before_enumeration = proxy
            .as_ref()
            .map(|proxy| content_catalog_observation(context, &rest_uri, proxy, &storage))
            .transpose()?;
        context.action("close the exact content target scan before its original end");
        let failed = conn
            .execute("REFRESH MATERIALIZED VIEW orders_mv")
            .expect_err("incomplete target enumeration must fail the refresh");
        let failure = mv_public_error(&failed)
            .context("incomplete target enumeration must report a public statement error")?;
        ensure!(
            failure
                .message
                .contains("complete scan enumeration and delivery"),
            "refresh did not report its missing enumeration proof: {failure:?}"
        );
        let log = context.handle().fe_server_info_log()?;
        ensure!(
            log.lines().any(|line| line.contains(
                novarocks_failpoint::observation_marker::MV_CONTENT_TARGET_ENUMERATION_CLOSED
            ) && line.contains(Self::CLOSE_TOKEN)),
            "the exact content-target control did not consume its grant"
        );
        let unchanged = storage.load(context, &rest_uri)?;
        storage.assert_rows(
            context,
            &row_reader,
            &unchanged,
            &[(1, 10), (2, 20)],
            ["k1", "v2"],
            "no-publication-after-incomplete-target-scan",
        )?;
        assert_rows(
            context,
            &mut conn,
            Self::MV_READ,
            &[(2, 20), (3, 30)],
            "public V expands to the current source while S is Pending",
        )?;
        assert_content_refresh_explain(context, &mut conn, "StrictRecovery")?;
        let original_pending =
            if let Some((proxy, (before, counts))) = proxy.as_ref().zip(before_enumeration) {
                let (after, after_counts) =
                    content_catalog_observation(context, &rest_uri, proxy, &storage)?;
                assert_rest_snapshot_state_unchanged(&before, &after)?;
                require_content_commit_count(counts, after_counts, 1)?;
                let properties = after["properties"]
                    .as_object()
                    .context("the Pending MV has no table properties")?;
                let mut added_pending = properties.iter().filter(|(key, _)| {
                    key.starts_with("novarocks.doc.v2.mark.novarocks.mv~pending~")
                        && before["properties"].get(key.as_str()).is_none()
                });
                let (key, value) = added_pending
                    .next()
                    .context("the original Pending is absent")?;
                ensure!(
                    added_pending.next().is_none(),
                    "the unlanded ContentLocate wrote more than one Pending"
                );
                Some((key.clone(), value.clone()))
            } else {
                None
            };
        if self.mode == ContentRecoveryMode::SlotChange {
            execute(
                context,
                &mut conn,
                "change a storage property while the original content window is Pending",
                "ALTER MATERIALIZED VIEW orders_mv SET PROPERTIES gc_enabled = false",
            )?;
            let changed = storage.load(context, &rest_uri)?;
            let (key, value) = original_pending
                .as_ref()
                .context("original Pending marker")?;
            ensure!(
                changed["properties"].get(key) == Some(value),
                "storage SET changed the original Pending"
            );
            assert_content_refresh_explain(context, &mut conn, "StrictRecovery")?;
        }

        drop(conn);
        restart_coordinator(
            context,
            "replace the FE while the original content window is Pending",
        )?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, Self::CATALOG)?;
        require_nonaggregate_management_after_restart(
            context,
            &mut conn,
            Self::CATALOG,
            Self::TARGET,
        )?;
        conn.execute("SET SESSION system_mv_content_pending.incremental_refresh_enabled = false")?;
        assert_content_refresh_explain(context, &mut conn, "StrictRecovery")?;
        // This interval contains only the explicitly submitted strict replay.
        let before_replay = proxy
            .as_ref()
            .map(|proxy| content_catalog_observation(context, &rest_uri, proxy, &storage))
            .transpose()?;
        let before_pruning = context.handle().fe_server_info_log()?;
        let refreshed = if self.mode == ContentRecoveryMode::Restart {
            Self::observe_strict_replay(context, &mut conn)
        } else {
            refresh(context, &mut conn, Self::TARGET)
        };
        let pruning = record_content_recovery_pruning(context, &before_pruning);
        refreshed?;
        conn.execute("RESET SESSION system_mv_content_pending.incremental_refresh_enabled")?;
        if let Some(((proxy, (before, counts)), (key, value))) =
            proxy.as_ref().zip(before_replay).zip(original_pending)
        {
            let (after, after_counts) =
                content_catalog_observation(context, &rest_uri, proxy, &storage)?;
            let (snapshot, record) = current_content_publication(&after)?;
            ensure!(
                before["properties"].get(key.as_str()) == Some(&value)
                    && after["properties"].get(key.as_str()).is_none()
                    && current_content_publication(&before)?.1 != record,
                "strict replay did not atomically consume the original Pending and publish a new P"
            );
            require_content_commit_count(counts, after_counts, 1)?;
            fs::write(
                context.scenario_root().join("content-strict-replay.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "replayed_pending_key": key,
                    "baseline_snapshot_after_readmission": before["current-snapshot-id"],
                    "committed_snapshot": snapshot,
                    "publication": record.frame,
                    "forwarded_commits": after_counts.table_commit_forwarded - counts.table_commit_forwarded,
                    "successful_commits": after_counts.table_commit_succeeded - counts.table_commit_succeeded,
                }))?,
            )?;
        }
        let metadata = storage.load(context, &rest_uri)?;
        if self.mode == ContentRecoveryMode::SlotChange {
            ensure!(
                metadata["properties"]["gc.enabled"] == "false",
                "strict recovery did not retain the storage property change"
            );
        }
        storage.assert_rows(
            context,
            &row_reader,
            &metadata,
            &[(2, 20), (3, 30)],
            ["k1", "v2"],
            "strict-replay-publication",
        )?;
        assert_rows(
            context,
            &mut conn,
            Self::MV_READ,
            &[(2, 20), (3, 30)],
            "compare the recovered MV with the independently derived source rows",
        )?;
        execute(
            context,
            &mut conn,
            "disable MV rewrite for the full source check",
            "SET SESSION novarocks_enable_materialized_view_rewrite = false",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders WHERE v2 > 0 ORDER BY k1",
            &[(2, 20), (3, 30)],
            "verify the full source result for the recovered window",
        )?;
        pruning?;
        if self.mode == ContentRecoveryMode::Restart
            && let Some(proxy) = proxy
        {
            for window in &COMMITTED_CONTENT_WINDOWS {
                conn = Self::restart_at_content_commit(
                    context,
                    conn,
                    &rest_uri,
                    &proxy,
                    &storage,
                    &row_reader,
                    window,
                )?;
            }
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?
            .take();
        match fixture {
            Some(ContentRecoveryFixture {
                mut rest,
                proxy: Some(mut proxy),
            }) => control_plan::with_cleanup(proxy.shutdown(), rest.shutdown()),
            Some(ContentRecoveryFixture {
                mut rest,
                proxy: None,
            }) => rest.shutdown(),
            None => Ok(()),
        }
    }
}

impl MvContentPendingRecovery {
    fn observe_strict_replay(context: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
        context.action("submit the original strict replay with its finite Execution observation");
        let deadline = context.deadline();
        let selected = SelectedStatement {
            sql: Self::REFRESH.into(),
            token: Self::REPLAY_OBSERVATION_TOKEN.into(),
            faults: Vec::new(),
            deadline,
        };
        let pending = conn.submit(Self::REFRESH)?;
        let client_query_id = pending.query_id.clone();
        let cancel = pending.cancel_handle();
        let (pending, observation) = selected.arm_pending(context, pending, Self::REFRESH)?;
        let response = conn.run_pending(pending);
        let cancellation = if mv_response_needs_cancel(&response) {
            cancel.delete(deadline).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let recorded = (|| {
            mv_response_with_cleanup(response, cancellation)??;
            let root = context
                .handle()
                .await_statement_root_installed(&observation, deadline)?;
            let (session_key, statement_generation) = context
                .handle()
                .query_lifecycle_statement_token(&observation, deadline)?;
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
            let execution = root.root.query_execution_id();
            let execution_id = format!(
                "{}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
            ensure!(
                terminal.execution_id.as_deref() == Some(execution_id.as_str())
                    && terminal.failure_fact.is_none()
                    && terminal.worker_participations_converged,
                "strict replay did not converge its exact original Worker participations: {terminal:?}"
            );
            let action_exit = wait_for_strict_replay_action_exit(
                context,
                &client_query_id,
                &execution_id,
                session_key,
                statement_generation,
                root,
            )?;
            let summary_evidence = strict_replay_summary_evidence(context, &selected, root.root)?;
            fs::write(
                context
                    .scenario_root()
                    .join("strict-replay-original-action.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "client_query_id": client_query_id,
                    "session_key": session_key,
                    "statement_generation": statement_generation,
                    "execution_id": execution_id,
                    "root": root.root.to_string(),
                    "installed_status_version": root.status_version.get(),
                    "worker_participations_converged": terminal.worker_participations_converged,
                    "action_actual_exit": action_exit,
                    "original_root_summary_events": summary_evidence,
                }))?,
            )?;
            Ok(())
        })();
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        control_plan::with_cleanup(recorded, drained)
    }

    fn restart_at_content_commit(
        context: &mut ScenarioContext,
        mut conn: SqlSession,
        rest_uri: &str,
        proxy: &FixtureControl,
        storage: &CapturedStorage,
        row_reader: &StorageRowOracle,
        window: &CommittedContentWindow,
    ) -> Result<SqlSession> {
        execute(
            context,
            &mut conn,
            "change the content window",
            window.retract,
        )?;
        execute(context, &mut conn, "add the replacement row", window.append)?;
        assert_content_refresh_explain(context, &mut conn, "ContentLocate")?;
        let (baseline, counts_before) =
            content_catalog_observation(context, rest_uri, proxy, storage)?;
        let trigger = FileTrigger::create(
            &context
                .scenario_root()
                .join("content-committed-faults")
                .join(format!("mv-refresh-at-{}.trigger", window.phase)),
            &format!("token={}\n", window.token),
        )?;
        let producer = spawn_refresh(
            context.sql_user().to_owned(),
            context.trino_port(),
            Self::CATALOG,
            Self::TARGET,
            context.deadline(),
        );
        wait_for_fe_marker(
            context,
            &producer,
            &format!(
                "{} phase={} token={}",
                novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE,
                window.phase,
                window.token,
            ),
            "observe the ContentLocate Action holding its actual commit",
        )?;

        let (committed, counts_held) =
            content_catalog_observation(context, rest_uri, proxy, storage)?;
        let (snapshot, record) = current_content_publication(&committed)?;
        let (_, baseline_publication) = current_content_publication(&baseline)?;
        let committed_snapshot = committed["snapshots"]
            .as_array()
            .context("the committed MV has no snapshot list")?
            .iter()
            .find(|entry| entry["snapshot-id"].as_i64() == Some(snapshot))
            .context("the committed MV lacks its Current snapshot")?;
        let summary = &committed_snapshot["summary"];
        fs::write(
            context
                .scenario_root()
                .join(format!("held-content-{}.json", window.phase)),
            serde_json::to_vec_pretty(&serde_json::json!({
                "baseline_snapshot": baseline["current-snapshot-id"],
                "committed_snapshot": committed_snapshot,
                "committed_main": committed["refs"]["main"]["snapshot-id"],
                "publication_changed": record != baseline_publication,
                "catalog_before": format!("{counts_before:?}"),
                "catalog_held": format!("{counts_held:?}"),
            }))?,
        )?;
        let positional = summary["added-position-deletes"]
            .as_str()
            .map(str::parse::<u64>)
            .transpose()?
            .unwrap_or_default();
        let removed = summary["deleted-records"]
            .as_str()
            .map(str::parse::<u64>)
            .transpose()?
            .unwrap_or_default();
        ensure!(
            record != baseline_publication
                && committed_snapshot["parent-snapshot-id"] == baseline["current-snapshot-id"]
                && committed["refs"]["main"]["snapshot-id"].as_i64() == Some(snapshot)
                && summary["added-records"].as_str() == Some("1")
                && positional.checked_add(removed) == Some(1),
            "{} did not publish a new ContentLocate record and its one-insert row delta under the original main",
            window.phase,
        );
        require_content_commit_count(counts_before, counts_held, 2).with_context(|| {
            format!(
                "{} must commit one Pending and one publication",
                window.phase
            )
        })?;

        context.action(format!(
            "kill FE at the original ContentLocate {}",
            window.phase
        ));
        context.handle().kill_fe()?;
        trigger.remove()?;
        expect_refresh_failure_after_fe_exit(
            context,
            producer,
            "join the original ContentLocate client after FE exit",
        )?;
        drop(conn);
        restart_coordinator(context, "restart after the committed ContentLocate Action")?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, Self::CATALOG)?;
        assert_rows(
            context,
            &mut conn,
            Self::MV_READ,
            &window.expected,
            "read the committed ContentLocate rows after FE replacement",
        )?;
        require_nonaggregate_management_after_restart(
            context,
            &mut conn,
            Self::CATALOG,
            Self::TARGET,
        )?;
        let observed = storage.load(context, rest_uri)?;
        let (_, observed_record) = current_content_publication(&observed)?;
        ensure!(
            observed_record == record,
            "the replacement FE did not observe the exact committed ContentLocate publication"
        );
        storage.assert_rows(
            context,
            row_reader,
            &observed,
            &window.expected,
            ["k1", "v2"],
            window.phase,
        )?;
        let before_no_change = proxy.mutation_counts("ns", &storage.name);
        let completion = require_no_change_refresh(context, &mut conn, Self::REFRESH)?;
        ensure!(
            storage.load(context, rest_uri)? == observed,
            "an exact post-restart refresh changed the original publication"
        );
        require_content_commit_count(
            before_no_change,
            proxy.mutation_counts("ns", &storage.name),
            0,
        )?;
        assert_rows(
            context,
            &mut conn,
            Self::MV_READ,
            &window.expected,
            "validate data after the exact no-change successor",
        )?;

        execute(
            context,
            &mut conn,
            "disable MV rewrite for the full source check",
            "SET SESSION novarocks_enable_materialized_view_rewrite = false",
        )?;
        assert_rows(
            context,
            &mut conn,
            Self::SOURCE_READ,
            &window.expected,
            "read the full original source at the committed window",
        )?;
        fs::write(
            context
                .scenario_root()
                .join(format!("content-{}.json", window.phase)),
            serde_json::to_vec_pretty(&serde_json::json!({
                "phase": window.phase,
                "baseline_snapshot": baseline["current-snapshot-id"],
                "committed_snapshot": snapshot,
                "observed_snapshot": observed["current-snapshot-id"],
                "publication": record.frame,
                "no_change": {"update_count": completion.update_count, "pages": completion.pages},
                "added_records": summary["added-records"],
                "added_position_deletes": positional,
                "deleted_records": removed,
                "forwarded_commits": counts_held.table_commit_forwarded - counts_before.table_commit_forwarded,
                "successful_commits": counts_held.table_commit_succeeded - counts_before.table_commit_succeeded,
                "pending_catalog_requests_at_hold": counts_held.table_commit_pending,
            }))?,
        )?;
        Ok(conn)
    }
}

fn current_content_publication(
    metadata: &serde_json::Value,
) -> Result<(i64, super::mv_uea7_documents::wire::Record)> {
    let graph = super::mv_uea7_documents::wire::Graph::from_metadata(metadata)?;
    let snapshot = graph.current.context("the MV has no Current snapshot")?;
    let record = graph
        .snapshots
        .into_iter()
        .find(|(id, _)| *id == snapshot)
        .and_then(|(_, record)| record)
        .context("the MV has no Current publication record")?;
    Ok((snapshot, record))
}

fn content_catalog_observation(
    context: &ScenarioContext,
    rest_uri: &str,
    proxy: &FixtureControl,
    storage: &CapturedStorage,
) -> Result<(serde_json::Value, MutationCounts)> {
    Ok((
        storage.load(context, rest_uri)?,
        proxy.mutation_counts("ns", &storage.name),
    ))
}

fn require_no_change_refresh(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    sql: &str,
) -> Result<StatementResult> {
    let result = query(context, conn, sql, "refresh an identical source endpoint")?;
    ensure!(
        result.update_type.as_deref() == Some("REFRESH MATERIALIZED VIEW")
            && result.update_count == Some(0)
            && result.columns.len() == 1
            && result.columns[0].name == "rows"
            && result.columns[0].type_signature.raw_type == "bigint"
            && result.rows == [vec![TrinoValue::Integer(0)]]
            && result.pages >= 2,
        "unexpected NoChange completion: {result:?}"
    );
    Ok(result)
}

fn require_content_commit_count(
    before: MutationCounts,
    after: MutationCounts,
    count: usize,
) -> Result<()> {
    ensure!(
        after
            .table_commit_forwarded
            .checked_sub(before.table_commit_forwarded)
            == Some(count)
            && after
                .table_commit_succeeded
                .checked_sub(before.table_commit_succeeded)
                == Some(count)
            && after.table_commit_pending == 0,
        "expected {count} successful target commits with no pending request, observed {before:?} to {after:?}"
    );
    Ok(())
}

fn wait_for_strict_replay_action_exit(
    context: &mut ScenarioContext,
    client_query_id: &str,
    execution_id: &str,
    session_key: u64,
    statement_generation: u64,
    root: novarocks_cluster_harness::InstalledStatementRoot,
) -> Result<String> {
    loop {
        let log = context.handle().fe_log_contents()?;
        let mut exits = log.lines().filter(|line| {
            line.starts_with(MV_ACTION_ACTUAL_EXIT)
                && strict_replay_marker_field(line, "client_query_id") == Some(client_query_id)
        });
        if let Some(exit) = exits.next() {
            let identity = root.root;
            ensure!(
                exits.next().is_none()
                    && strict_replay_marker_field(exit, "execution_id") == Some(execution_id)
                    && strict_replay_marker_field(exit, "session_key").and_then(|n| n.parse().ok())
                        == Some(session_key)
                    && strict_replay_marker_field(exit, "statement_generation")
                        .and_then(|n| n.parse().ok())
                        == Some(statement_generation)
                    && strict_replay_marker_field(exit, "backend")
                        == Some(identity.worker_process_id().to_string().as_str())
                    && strict_replay_marker_field(exit, "stage").and_then(|n| n.parse().ok())
                        == Some(identity.stage_id().get())
                    && strict_replay_marker_field(exit, "task").and_then(|n| n.parse().ok())
                        == Some(identity.task_id().get())
                    && strict_replay_marker_field(exit, "status_version")
                        .and_then(|n| n.parse::<u64>().ok())
                        .is_some_and(|observed| observed >= root.status_version.get())
                    && strict_replay_marker_field(exit, "external_effect")
                        == Some("known_committed"),
                "strict replay did not retain its original Root, committed effect and actual Action exit: {exit}"
            );
            return Ok(exit.to_owned());
        }
        let remaining = context.remaining("observe the original strict-replay Action exit")?;
        thread::sleep(POLL_INTERVAL.min(remaining));
    }
}

fn strict_replay_summary_evidence(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    root: novarocks_execution_types::TaskIdentity,
) -> Result<Vec<String>> {
    use novarocks_result_types::SummaryKind;

    let handle = context.handle();
    let action = ObservationAction::ExchangeSnapshot.as_str();
    let mut root_index = None;
    for index in 0..handle.be_count() {
        let Some(binding) =
            handle.selected_execution_observation_binding(index, action, &selected.token, None)?
        else {
            continue;
        };
        ensure!(
            binding.execution()? == root.query_execution_id(),
            "writer observation attached a foreign Execution"
        );
        if binding.process()? == root.worker_process_id() {
            ensure!(
                root_index.replace(index).is_none(),
                "the strict-replay Root matched multiple writer observers"
            );
        }
    }
    let index = root_index.context("no authenticated writer observer for the installed Root")?;
    let log = handle.be_log_contents(index)?;
    let root_task = root.to_string();
    let events = log
        .lines()
        .filter(|line| {
            line.starts_with(WRITER_DIAGNOSTIC)
                && strict_replay_marker_field(line, "task") == Some(root_task.as_str())
                && matches!(
                    strict_replay_marker_field(line, "event"),
                    Some("summary_input_handoff" | "summary_input_consumed")
                )
        })
        .collect::<Vec<_>>();
    for kind in SummaryKind::ALL {
        let kind_name = kind.to_string();
        let value_prefix = match kind {
            SummaryKind::WriteCounts => "WriteCounts(",
            SummaryKind::DeleteVerification => "DeleteVerification(",
        };
        let mut end = events.iter().enumerate().filter(|(_, line)| {
            strict_replay_marker_field(line, "event") == Some("summary_input_consumed")
                && strict_replay_marker_field(line, "kind") == Some(kind_name.as_str())
        });
        let (end_index, _) = end
            .next()
            .with_context(|| format!("missing original Root {kind} EOS"))?;
        ensure!(end.next().is_none(), "duplicate original Root {kind} EOS");
        ensure!(
            events[..end_index].iter().any(|line| {
                strict_replay_marker_field(line, "event") == Some("summary_input_handoff")
                    && strict_replay_marker_field(line, "value")
                        .is_some_and(|value| value.starts_with(value_prefix))
            }),
            "the original Root observed {kind} EOS without its typed input handoff"
        );
    }
    Ok(events.into_iter().map(str::to_owned).collect())
}

fn strict_replay_marker_field<'a>(line: &'a str, field: &str) -> Option<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|token| token.split_once('='))
        .find_map(|(name, value)| (name == field).then_some(value))
}

fn record_content_recovery_pruning(context: &mut ScenarioContext, before: &str) -> Result<()> {
    let after = context.handle().fe_server_info_log()?;
    let appended = after
        .strip_prefix(before)
        .context("the recovery FE log was replaced or truncated during the refresh")?;
    let markers = appended
        .split_inclusive('\n')
        .filter(|line| {
            line.contains(MV_SCAN_PRUNING_COVERAGE) || line.contains(RF_SPLIT_INITIAL_WAIT_RESOLVED)
        })
        .collect::<Vec<_>>();
    let artifact = context
        .scenario_root()
        .join("strict-recovery-scan-pruning.log");
    fs::write(&artifact, markers.concat())
        .with_context(|| format!("write strict recovery scan evidence {}", artifact.display()))?;

    let coverage_marker = format!(r#"marker="{MV_SCAN_PRUNING_COVERAGE}""#);
    let pruned = markers.iter().any(|line| {
        line.contains(&coverage_marker)
            && line.contains(" identity_digest=[")
            && line
                .split_whitespace()
                .any(|field| field == "basis=DynamicFilter")
            && line.split_whitespace().any(|field| {
                field
                    .strip_prefix("files=")
                    .and_then(|count| count.parse::<u64>().ok())
                    .is_some_and(|count| count != 0)
            })
    });
    // Maintenance installs demand feedback only on its content target. A
    // retried refresh must use its latest target wait for the fail-open case.
    let target_wait = markers
        .iter()
        .rev()
        .find_map(|line| content_recovery_wait_outcome(line));
    ensure!(
        pruned || target_wait == Some("\"deadline_elapsed\""),
        "strict recovery needs a positive DynamicFilter ledger or its target wait deadline: {}",
        artifact.display()
    );
    Ok(())
}

fn content_recovery_wait_outcome(line: &str) -> Option<&str> {
    let (_, details) = line.trim_end().split_once(RF_SPLIT_INITIAL_WAIT_RESOLVED)?;
    let (execution, scan) = details
        .strip_prefix(" execution_id=")?
        .split_once(" scan=fragment ")?;
    let (query_high, query) = execution.split_once(':')?;
    let (query_low, attempt) = query.split_once(':')?;
    let query_high = query_high.parse::<i64>().ok()?;
    let query_low = query_low.parse::<i64>().ok()?;
    if query_high == 0 && query_low == 0 {
        return None;
    }
    attempt.parse::<std::num::NonZeroU64>().ok()?;
    let (fragment, node) = scan.split_once(" node ")?;
    let (node, outcome) = node.split_once(" outcome=")?;
    fragment.parse::<i32>().ok()?;
    node.parse::<i32>().ok()?;
    Some(outcome)
}

fn assert_content_refresh_explain(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    strategy: &str,
) -> Result<()> {
    let explain = query(
        context,
        conn,
        "EXPLAIN REFRESH MATERIALIZED VIEW orders_mv",
        "inspect the chosen content refresh strategy",
    )?;
    let expected = format!("MV refresh: {strategy}");
    let lines = mv_text_lines(&explain)?;
    ensure!(
        lines.iter().any(|(line,)| line == &expected),
        "missing {expected:?} in refresh plan: {lines:?}"
    );
    Ok(())
}

#[derive(Default)]
struct MvStateStoreRestart {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvStateStoreRestart {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the restart and state-store verification phases",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/state-store-restart"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) =
            ManagedMvRestFixture::start(scenario_root, "system_mv_restart", deadline)?;

        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![FeLaunchIntent::Ordinary, FeLaunchIntent::Ordinary],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let catalog = "system_mv_restart";
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, true)?;

        execute(
            context,
            &mut conn,
            "create StateStore-backed materialized view",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders",
        )?;
        refresh(context, &mut conn, "orders_mv")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read first MV publication before FE restart",
        )?;
        drop(conn);

        restart_coordinator(context, "restart FE with the persisted StateStore")?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, catalog)?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read existing MV after FE restart",
        )?;
        require_nonaggregate_management_after_restart(context, &mut conn, catalog, "orders_mv")?;
        refresh(context, &mut conn, "orders_mv")?;
        execute(
            context,
            &mut conn,
            "create a second MV after StateStore recovery",
            "CREATE MATERIALIZED VIEW orders_mv_2 AS SELECT k1, v2 FROM orders",
        )?;
        let views = query(
            context,
            &mut conn,
            &format!(
                "SELECT name FROM system.runtime.materialized_view_states WHERE catalog_name = '{}' AND schema_name = 'ns' ORDER BY name",
                catalog.replace('\'', "''")
            ),
            "list MV definitions after FE restart",
        )?;
        let names = mv_state_names(&views)?;
        if names != ["orders_mv", "orders_mv_2"] {
            bail!(
                "MV definitions did not survive StateStore restart: names={names:?}; {}",
                context.diagnostics()
            );
        }
        context
            .action("StateStore-backed MV definitions and visible publication survived FE restart");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

#[derive(Default)]
struct MvRewriteBindingBarrier {
    fixture: Mutex<Option<RewriteBindingFixture>>,
    selective_projection: bool,
}

struct RewriteBindingFixture {
    reader_proxy: Option<PublicationCatalogFixture>,
    rest: ManagedMvRestFixture,
}

impl MvRewriteBindingBarrier {
    fn query_sql(&self) -> &'static str {
        if self.selective_projection {
            "SELECT k1, v2 FROM orders WHERE k1 > 1 ORDER BY k1, v2"
        } else {
            control_plan::REWRITE_SQL
        }
    }

    fn run_projection_race(&self, context: &mut ScenarioContext) -> Result<()> {
        const CATALOG: &str = "system_mv_rewrite_binding";
        const TARGET: &str = "orders_projected_mv";
        const REFRESH: &str =
            "REFRESH MATERIALIZED VIEW system_mv_rewrite_binding.ns.orders_projected_mv";
        const FULL: &str =
            "SET SESSION system_mv_rewrite_binding.incremental_refresh_enabled = false";
        let root = context.scenario_root().to_owned();
        let (rest, mut reader_proxy, mut proxy, mut launch, storage_reader) = {
            let mut slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
            let fixture = slot.as_mut().context("missing MV rewrite fixture")?;
            let rest = fixture.rest.rest_uri().to_owned();
            let proxy = PublicationCatalogFixture::start(rest.clone())?;
            let input = fixture.rest.static_launch_at(
                &root.join("rewrite-peer-catalog"),
                CATALOG,
                proxy.uri(),
            )?;
            let reader_proxy = fixture
                .reader_proxy
                .take()
                .context("missing MV rewrite reader proxy")?;
            let storage_reader = StorageRowOracle::new(&fixture.rest)?;
            (rest, reader_proxy, proxy, input, storage_reader)
        };
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, CATALOG, false)?;
        for sql in [
            "INSERT INTO orders SELECT CASE WHEN number % 100 = 0 THEN 2 ELSE 0 END, CAST(number AS BIGINT) FROM TABLE(sequence(1, 12000)) t(number)",
            "CREATE MATERIALIZED VIEW orders_projected_mv AS SELECT k1, v2 FROM orders WHERE k1 > 1",
            REFRESH,
            "INSERT INTO orders VALUES (4, 77)",
        ] {
            execute(
                context,
                &mut conn,
                "prepare the projected MV and its first publication",
                sql,
            )?;
        }
        launch.rpc_trust_fixture = launch
            .rpc_trust_fixture
            .with_deployment_id("mv_rewrite_earlier_writer")?;
        let mut peer = context.launch_peer_cluster("rewrite-peer", launch)?;
        let result = (|| -> Result<()> {
            let deadline = context.deadline();
            let user = peer.sql_user().to_owned();
            let port = peer.runtime().fe_trino_port;
            let proxy = proxy.control()?;
            proxy.begin_request_recording(&root.join("rewrite-earlier-rest.jsonl"))?;
            let older_source = load_metadata(context, &rest, "ns", "orders")?;
            let storage = CapturedStorage::capture(context, &rest, TARGET)?;
            let read = self.query_sql();
            conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
            let earlier_rows: Vec<(i32, i64)> = mv_rows(&conn.execute(read)?)?;
            let (actor, earlier_write) = {
                let hold =
                    proxy.retain_mv_commit("ns", &storage.name, RetainedMvCommit::Publication)?;
                let actor = spawn_cancellable_sql_actor(move |cancellation| {
                    let mut session = SqlSession::new(&user, port, deadline)?;
                    session.execute(FULL)?;
                    run_original_mv_statement(&mut session, REFRESH, deadline, &cancellation)
                });
                (actor, hold)
            };
            wait_for_retained_mv_commit(
                context,
                &actor,
                &earlier_write,
                "hold the earlier full publication before it reaches REST",
            )?;
            execute(
                context,
                &mut conn,
                "advance the base while the peer holds an earlier full replacement",
                "INSERT INTO orders VALUES (3, 99)",
            )?;
            conn.execute(FULL)?;
            refresh(context, &mut conn, TARGET)?;
            let fresh = load_mv_storage_metadata(context, &rest, "ns", TARGET)?;
            let newer_source = load_metadata(context, &rest, "ns", "orders")?;
            conn.execute(
                "SET SESSION novarocks_disable_optimizer_rules = 'PushDownPredicateScan'",
            )?;
            conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
            let explain = mv_text_lines(&conn.execute(format!("EXPLAIN {read}"))?)?;
            ensure!(
                explain
                    .iter()
                    .any(|(line,)| line.contains("rewritten with mv: orders_projected_mv")),
                "the original base endpoint did not choose the fresh MV: {explain:?}"
            );
            conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
            let expected = mv_rows(&conn.execute(read)?)?;
            let barrier = root.join("mv-rewrite-barrier");
            let completed_hold =
                FileTrigger::create(&barrier.join("mvx4-rewrite-hold.trigger"), "hold\n")?;
            let mut candidate_hold = Some(FileTrigger::create(
                &barrier.join("mv-rewrite-candidate-hold.trigger"),
                "hold\n",
            )?);
            let reader = control_plan::ObservedQuery::start_for(
                context,
                CATALOG,
                "ns",
                read,
                control_plan::REWRITE_BINDING_TOKEN,
                true,
            )?;
            let mut replacement = None;
            let phase = (|| -> Result<()> {
                wait_for_file_or_query(
                    context,
                    &barrier.join("mv-rewrite-candidate-frozen.marker"),
                    &reader,
                    "wait for the fresh MV UUID and snapshot to be validated",
                )?;
                let receipt = earlier_write.finish()?;
                actor
                    .recv_timeout(context.remaining("join the peer earlier full replacement")?)??;
                let current = load_mv_storage_metadata(context, &rest, "ns", TARGET)?;
                require_full_refresh_rebase(&current, &fresh)?;
                ensure!(
                    receipt.summary().contains("downstream-conflict")
                        && older_source["current-snapshot-id"]
                            != newer_source["current-snapshot-id"],
                    "the peer did not replace the same MV with an earlier endpoint",
                );
                require_window_watermark(
                    context,
                    &rest,
                    TARGET,
                    window_snapshot(&older_source)?,
                    "rewrite-rebased-earlier-endpoint",
                )?;
                replacement = Some((current, receipt.summary()));
                candidate_hold
                    .take()
                    .expect("candidate hold exists")
                    .remove()?;
                wait_for_file_or_query(
                    context,
                    &barrier.join("mvx4-completed-mv-target-frozen.marker"),
                    &reader,
                    "verify the completed execution chose a rewritten scan",
                )
            })();
            let released = control_plan::with_cleanup(
                candidate_hold.take().map_or(Ok(()), FileTrigger::remove),
                completed_hold.remove(),
            );
            let rows = reader.finish_after_release(
                context,
                phase,
                released,
                "join the query bound to the old MV snapshot",
            )?;
            ensure!(
                rows == expected,
                "rewritten read did not use its frozen fresh MV snapshot"
            );
            let (current, receipt) = replacement.context("missing earlier publication witness")?;
            ensure!(
                earlier_rows.len() + 1 == expected.len() && earlier_rows != expected,
                "the current S bag cannot distinguish the frozen read from an accidental current scan"
            );
            storage.assert_rows(
                context,
                &storage_reader,
                &current,
                &earlier_rows,
                ["k1", "v2"],
                "rewrite-rebased-earlier-snapshot",
            )?;
            fs::write(
                root.join("rewrite-snapshot-evidence.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "uuid": fresh["table-uuid"],
                    "bound_snapshot": fresh["current-snapshot-id"],
                    "replacement_snapshot": current["current-snapshot-id"],
                    "original_source_snapshot": newer_source["current-snapshot-id"],
                    "replacement_source_snapshot": older_source["current-snapshot-id"],
                    "first_peer_dispatch": receipt,
                    "matched_rows": rows.len(),
                }))?,
            )?;

            refresh(context, &mut conn, TARGET)?;
            conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
            let selected = mv_text_lines(&conn.execute(format!("EXPLAIN {read}"))?)?;
            ensure!(
                selected
                    .iter()
                    .any(|(line,)| line.contains("rewritten with mv: orders_projected_mv"))
            );
            let reader_control = reader_proxy.control()?;
            let denied = reader_control.arm_next_for_table(
                PublicationAction::TableLoad.as_str(),
                PublicationFault::BeforeDispatchForbidden.as_str(),
                "ns",
                &storage.name,
            )?;
            let fallback = mv_rows(&conn.execute(read)?)?;
            let denied = denied.finish()?;
            ensure!(
                fallback == expected,
                "an unavailable rewrite target changed the base query's result"
            );

            externally_drop_rest_view(context, &rest, "ns", TARGET)?;
            conn.execute("CREATE TABLE orders_projected_mv (k1 INTEGER, v2 BIGINT) WITH (format_version = 3)")?;
            conn.execute("INSERT INTO orders_projected_mv VALUES (901, 1)")?;
            let replacement = load_metadata(context, &rest, "ns", TARGET)?;
            ensure!(replacement["table-uuid"] != fresh["table-uuid"]);
            let plan = mv_text_lines(&conn.execute(format!("EXPLAIN {read}"))?)?;
            ensure!(
                plan.iter()
                    .all(|(line,)| !line.contains("rewritten with mv:"))
                    && mv_rows(&conn.execute(read)?)? == expected,
                "the old rewrite candidate selected the replacement UUID or changed the base bag"
            );
            fs::write(
                root.join("rewrite-fallback-evidence.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "denied_candidate": denied.trace(),
                    "replaced_uuid": replacement["table-uuid"],
                    "original_uuid": fresh["table-uuid"],
                    "base_plan": plan,
                    "matched_rows": fallback.len(),
                }))?,
            )?;
            Ok(())
        })();
        let cleanup = control_plan::with_cleanup(
            peer.shutdown(),
            control_plan::with_cleanup(reader_proxy.shutdown(), proxy.shutdown()),
        );
        control_plan::with_cleanup(result, cleanup)
    }
}

impl Scenario for MvRewriteBindingBarrier {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.rewrite")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the selected rewrite binding barrier and observations",
            ))
    }

    fn name(&self) -> &'static str {
        if self.selective_projection {
            "mv/rewrite-pinned-projection"
        } else {
            "mv/rewrite-final-target-binding"
        }
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let barrier_dir = scenario_root.join("mv-rewrite-barrier");
        fs::create_dir_all(&barrier_dir).with_context(|| {
            format!(
                "create MV rewrite barrier directory {}",
                barrier_dir.display()
            )
        })?;
        let rest = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let reader_proxy = self
            .selective_projection
            .then(|| PublicationCatalogFixture::start(rest.rest_uri().to_owned()))
            .transpose()?;
        let endpoint = reader_proxy
            .as_ref()
            .map_or(rest.rest_uri(), PublicationCatalogFixture::uri);
        let launch = rest.static_launch(scenario_root, "system_mv_rewrite_binding", endpoint)?;
        let fixture = RewriteBindingFixture { reader_proxy, rest };
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let completed = control_plan::rewrite_for(
            "final-target-rewrite",
            "system_mv_rewrite_binding",
            "ns",
            self.query_sql(),
            control_plan::REWRITE_BINDING_TOKEN,
            &scenario_root.join("mv-rewrite-barrier"),
        );
        let mut actions = vec![completed.clone()];
        if self.selective_projection {
            let mut earlier = completed;
            earlier.grant_id = "verified-candidate".into();
            earlier.parameters["phase"] = serde_json::json!("verified-candidate");
            actions.push(earlier);
        }
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![FeLaunchIntent::ObservedMvActions(actions)],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        if self.selective_projection {
            return self.run_projection_race(context);
        }
        let catalog = "system_mv_rewrite_binding";
        let barrier_dir = context.scenario_root().join("mv-rewrite-barrier");
        let hold_trigger = barrier_dir.join("mvx4-rewrite-hold.trigger");
        let frozen_marker = barrier_dir.join("mvx4-completed-mv-target-frozen.marker");
        if frozen_marker.exists() {
            fs::remove_file(&frozen_marker).context("remove stale completed MV target marker")?;
        }
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, false)?;
        let name = "orders_agg_mv";
        execute(
            context,
            &mut conn,
            "seed MV rewrite cost fixture",
            "INSERT INTO orders SELECT number % 3, CAST(number % 10 AS BIGINT) FROM TABLE(sequence(1, 1200)) t(number)",
        )?;
        execute(
            context,
            &mut conn,
            "create the candidate for strict target binding",
            "CREATE MATERIALIZED VIEW orders_agg_mv AS SELECT k1, SUM(v2) AS total_v2 FROM orders GROUP BY k1",
        )?;
        refresh(context, &mut conn, name)?;
        let read = self.query_sql();

        let rewritten: Vec<(String,)> = mv_text_lines(&query(
            context,
            &mut conn,
            &format!("EXPLAIN {read}"),
            "confirm the query selects the fresh MV target",
        )?)?;
        if !rewritten
            .iter()
            .any(|(line,)| line.contains(&format!("rewritten with mv: {name}")))
        {
            bail!(
                "MV rewrite was not selected before the binding barrier; {}",
                context.diagnostics()
            );
        }
        context.action("confirmed query selection uses the M1 MV publication");
        conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
        let original_rows = mv_rows(&conn.execute(read)?)?;

        let hold = FileTrigger::create(&hold_trigger, "hold\n")?;
        let query = match control_plan::ObservedQuery::start_for(
            context,
            catalog,
            "ns",
            read,
            control_plan::REWRITE_BINDING_TOKEN,
            false,
        ) {
            Ok(query) => query,
            Err(error) => return control_plan::with_cleanup(Err(error), hold.remove()),
        };
        let phase = (|| -> Result<()> {
            wait_for_file_or_query(
                context,
                &frozen_marker,
                &query,
                "wait for the original M1 candidate to freeze",
            )?;
            execute(
                context,
                &mut conn,
                "advance source to S102 while query is held after M1 target freeze",
                "INSERT INTO orders VALUES (3, 99)",
            )?;
            refresh(context, &mut conn, name)?;
            Ok(())
        })();
        let released = hold.remove();
        context.action("release rewritten query after M2 publication or failed barrier phase");
        let rows = query.finish_after_release(
            context,
            phase,
            released,
            "wait for rewritten query frozen against M1",
        )?;
        if rows != original_rows {
            bail!(
                "rewritten query did not consume its frozen M1 target: rows={rows:?}; {}",
                context.diagnostics()
            );
        }
        context.action("verified 1FE+3BE query consumed M1 after concurrent S102/M2 publication");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        if let Some(reader_proxy) = fixture.reader_proxy.as_mut() {
            reader_proxy.shutdown()?;
        }
        fixture.rest.shutdown()
    }
}

#[derive(Default)]
struct MvCurrentDependencyRecheck {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

fn source_window_interleavings(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    rest: &str,
    row_reader: &StorageRowOracle,
) -> Result<()> {
    for (label, mode, phase) in [
        ("first", "first", "source-pinned"),
        ("full", "full", "source-prepared"),
        ("delta", "delta", "source-prepared"),
    ] {
        let source = format!("window_{label}_source");
        let mv = format!("window_{label}_mv");
        create_window_fixture(context, conn, &source, &mv)?;
        let storage = CapturedStorage::capture(context, rest, &mv)?;
        let expected = if mode == "first" {
            vec![(1, 10), (2, 20)]
        } else {
            refresh(context, conn, &mv)?;
            execute(
                context,
                conn,
                "advance source before the held window",
                &format!("INSERT INTO {source} VALUES (3,30)"),
            )?;
            vec![(1, 10), (2, 20), (3, 30)]
        };
        let before = window_metadata(context, rest, &source, &format!("{label}-source-before"))?;
        let old_to = window_snapshot(&before)?;
        let next = if mode == "first" { 3 } else { 4 };
        let (trigger, held) = hold_source_refresh(context, catalog, &mv, phase, mode == "full")?;
        let phase_result = (|| {
            wait_for_fe_marker(
                context,
                &held,
                &format!(
                    "{} phase={phase} token=source-window-{mv}",
                    novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE
                ),
                "wait for exact original source window boundary",
            )?;
            execute(
                context,
                conn,
                "append after the original source boundary",
                &format!("INSERT INTO {source} VALUES ({next},{})", next * 10),
            )?;
            Ok(())
        })();
        finish_source_hold(context, trigger, held, phase_result)??;
        let after = window_metadata(context, rest, &source, &format!("{label}-source-after"))?;
        ensure!(
            before["table-uuid"] == after["table-uuid"] && old_to != window_snapshot(&after)?,
            "append did not advance the same original source object"
        );
        let held_release = window_metadata(
            context,
            rest,
            &storage.name,
            &format!("{label}-published-old-to"),
        )?;
        storage.assert_rows(
            context,
            row_reader,
            &held_release,
            &expected,
            ["k1", "v2"],
            &format!("{label}-original-to-rows"),
        )?;
        require_window_metadata_watermark(&held_release, old_to)?;
        let mut all = expected;
        all.push((next, next as i64 * 10));
        assert_rows(
            context,
            conn,
            &format!("SELECT k1,v2 FROM {mv} ORDER BY k1"),
            &all,
            "public V expands to include the late append before the next refresh",
        )?;
        refresh(context, conn, &mv)?;
        let next_publication = window_metadata(
            context,
            rest,
            &storage.name,
            &format!("{label}-published-next-to"),
        )?;
        storage.assert_rows(
            context,
            row_reader,
            &next_publication,
            &all,
            ["k1", "v2"],
            &format!("{label}-next-to-rows"),
        )?;
        assert_rows(
            context,
            conn,
            &format!("SELECT k1,v2 FROM {mv} ORDER BY k1"),
            &all,
            "read the refreshed V including the late append",
        )?;
        require_window_metadata_watermark(&next_publication, window_snapshot(&after)?)?;
    }
    for label in ["uuid", "endpoint"] {
        let source = format!("window_{label}_source");
        let mv = format!("window_{label}_mv");
        create_window_fixture(context, conn, &source, &mv)?;
        let storage = CapturedStorage::capture(context, rest, &mv)?;
        refresh(context, conn, &mv)?;
        let target_before = window_metadata(
            context,
            rest,
            &storage.name,
            &format!("{label}-target-before"),
        )?;
        execute(
            context,
            conn,
            "advance source before negative prepared window",
            &format!("INSERT INTO {source} VALUES (3,30)"),
        )?;
        let selected =
            window_metadata(context, rest, &source, &format!("{label}-selected-source"))?;
        let selected_to = window_snapshot(&selected)?;
        let replacement_location = if label == "uuid" {
            execute(
                context,
                conn,
                "create independently owned replacement source",
                "CREATE TABLE window_uuid_replacement (k1 INT,v2 BIGINT) WITH (format_version = 3)",
            )?;
            execute(
                context,
                conn,
                "seed replacement source",
                "INSERT INTO window_uuid_replacement VALUES (9,90)",
            )?;
            Some(window_metadata_location(
                context,
                rest,
                "window_uuid_replacement",
            )?)
        } else {
            None
        };
        let (trigger, held) = hold_source_refresh(context, catalog, &mv, "source-prepared", false)?;
        let phase_result = (|| {
            wait_for_fe_marker(
                context,
                &held,
                &format!(
                    "{} phase=source-prepared token=source-window-{mv}",
                    novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE
                ),
                "wait for negative exact prepared-source boundary",
            )?;
            if let Some(location) = &replacement_location {
                externally_drop_rest_table(context, rest, "ns", &source)?;
                // The original fixture's formal REST register author avoids a
                // same-name FE CREATE/cache/protection dependency entirely.
                register_window_source(context, rest, &source, location)?;
                let replacement = window_metadata(context, rest, &source, "uuid-replaced-source")?;
                ensure!(
                    replacement["table-uuid"] != selected["table-uuid"],
                    "external replacement did not change the actual UUID"
                );
            } else {
                execute(
                    context,
                    conn,
                    "move main off the selected endpoint before expiry",
                    &format!("INSERT INTO {source} VALUES (4,40)"),
                )?;
                let head = window_metadata(context, rest, &source, "endpoint-new-head")?;
                ensure!(
                    window_snapshot(&head)? != selected_to,
                    "expiry target is still main"
                );
                let expired = super::mv_uea7_documents::commit_updates(
                    context,
                    rest,
                    "ns",
                    &source,
                    &head,
                    vec![
                        serde_json::json!({"action":"remove-snapshots","snapshot-ids":[selected_to]}),
                    ],
                    "expire-held-source-endpoint",
                )?;
                ensure!(
                    expired["table-uuid"] == selected["table-uuid"]
                        && !expired["snapshots"]
                            .as_array()
                            .context("expired source has no snapshots")?
                            .iter()
                            .any(|v| v["snapshot-id"].as_i64() == Some(selected_to)),
                    "selected To was not actually removed from the same object"
                );
            }
            Ok(())
        })();
        let outcome = finish_source_hold(context, trigger, held, phase_result)?;
        require_window_failure(outcome, if label == "uuid" { 20 } else { 2 })?;
        let target_after = window_metadata(
            context,
            rest,
            &storage.name,
            &format!("{label}-target-after-failure"),
        )?;
        require_window_publication_unchanged(&target_before, &target_after)?;
        wait_window_target_cleanup(context, rest, &storage.name, &target_before, label)?;
        storage.assert_rows(
            context,
            row_reader,
            &target_after,
            &[(1, 10), (2, 20)],
            ["k1", "v2"],
            &format!("{label}-previous-publication-preserved"),
        )?;
        let current_source = if label == "uuid" {
            &[(9, 90)][..]
        } else {
            &[(1, 10), (2, 20), (3, 30), (4, 40)][..]
        };
        assert_rows(
            context,
            conn,
            &format!("SELECT k1,v2 FROM {mv} ORDER BY k1"),
            current_source,
            "public V expands to the exact current source after the prepared refresh fails",
        )?;
    }
    Ok(())
}
fn create_window_fixture(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    source: &str,
    mv: &str,
) -> Result<()> {
    execute(
        context,
        conn,
        "create isolated source-window table",
        &format!("CREATE TABLE {source} (k1 INT,v2 BIGINT) WITH (format_version = 3)"),
    )?;
    execute(
        context,
        conn,
        "seed isolated source-window table",
        &format!("INSERT INTO {source} VALUES (1,10),(2,20)"),
    )?;
    execute(
        context,
        conn,
        "create isolated source-window MV",
        &format!("CREATE MATERIALIZED VIEW {mv} AS SELECT k1,v2 FROM {source}"),
    )
}
fn hold_source_refresh(
    context: &ScenarioContext,
    catalog: &str,
    mv: &str,
    phase: &str,
    full: bool,
) -> Result<(FileTrigger, JoinedSqlResult)> {
    let trigger = FileTrigger::create(
        &context
            .scenario_root()
            .join("mv-recovery-faults")
            .join(format!("mv-refresh-at-{phase}.trigger")),
        &format!("token=source-window-{mv}\n"),
    )?;
    let user = context.sql_user().to_string();
    let port = context.trino_port();
    let deadline = context.deadline();
    let catalog = catalog.to_string();
    let sql = format!("REFRESH MATERIALIZED VIEW {mv}");
    let held = spawn_cancellable_sql_actor(move |cancellation| {
        let mut conn = SqlSession::new(&user, port, deadline)?;

        conn.execute(format!("USE {catalog}.ns"))?;
        if full {
            let qualified = format!(
                "\"{}\".incremental_refresh_enabled",
                catalog.replace('"', "\"\"")
            );
            conn.execute(format!("SET SESSION {qualified} = false"))?;
        }
        run_original_mv_statement(&mut conn, &sql, deadline, &cancellation)?;
        Ok(())
    });
    Ok((trigger, held))
}
fn finish_source_hold(
    context: &ScenarioContext,
    trigger: FileTrigger,
    held: JoinedSqlResult,
    phase: Result<()>,
) -> Result<Result<()>> {
    // Release before join even when marker/mutation/receive already failed.
    // The same original actor retains its work deadline; joining is not a
    // fresh producer allowance and the post-join drain never waits.
    let released = trigger.remove();
    let (mut sql, mut received) = match context.remaining("receive original held source refresh") {
        Ok(remaining) => match held.result.recv_timeout(remaining) {
            Ok(outcome) => (Some(outcome), Ok(())),
            Err(error) => (None, Err(error).context("receive original MV SQL result")),
        },
        Err(error) => (None, Err(error)),
    };
    let joined = held.join();
    if sql.is_none() {
        match held.result.try_recv() {
            Ok(outcome) => sql = Some(outcome),
            Err(error) => {
                received = Err(match received {
                    Ok(()) => {
                        anyhow::anyhow!(error).context("original MV SQL result absent after join")
                    }
                    Err(primary) => primary.context(format!("post-join SQL result: {error}")),
                });
            }
        }
    }
    source_hold_outcomes(sql, phase, received, joined, released)
}

/// A SQL refusal is an expected nested outcome only when every original
/// marker/receive/join/release obligation succeeded. Keep its typed cause as
/// primary when infrastructure also failed, without declaring an expected pass.
fn source_hold_outcomes(
    sql: Option<Result<()>>,
    phase: Result<()>,
    received: Result<()>,
    joined: Result<()>,
    released: Result<()>,
) -> Result<Result<()>> {
    let infrastructure = [
        ("source-window phase", phase),
        ("original SQL receive/deadline", received),
        ("original SQL join", joined),
        ("original source-hold release", released),
    ];
    if infrastructure.iter().all(|(_, value)| value.is_ok()) {
        return sql.context("original MV SQL result missing after join");
    }
    // Flatten before combining cleanup: Some(Err(sql)) is not an outer success.
    let mut primary = sql.and_then(Result::err);
    for (label, outcome) in infrastructure {
        if let Err(error) = outcome {
            primary = Some(match primary {
                Some(original) => original.context(format!("{label}: {error:#}")),
                None => error.context(label),
            });
        }
    }
    Err(primary.expect("one failed original infrastructure obligation"))
}

fn window_metadata(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    label: &str,
) -> Result<serde_json::Value> {
    let value = super::mv_uea7_documents::load_metadata(context, rest, "ns", table)?;
    let dir = context.scenario_root().join("source-window-evidence");
    fs::create_dir_all(&dir)?;
    fs::write(
        dir.join(format!("{label}.json")),
        serde_json::to_vec_pretty(&value)?,
    )?;
    Ok(value)
}
fn window_snapshot(metadata: &serde_json::Value) -> Result<i64> {
    metadata["current-snapshot-id"]
        .as_i64()
        .filter(|id| *id >= 0)
        .context("source window has no actual snapshot")
}

fn require_full_refresh_rebase(
    current: &serde_json::Value,
    previous: &serde_json::Value,
) -> Result<i64> {
    let current_id = window_snapshot(current)?;
    let previous_id = window_snapshot(previous)?;
    let snapshots = current["snapshots"]
        .as_array()
        .context("rebased history is missing")?;
    let find = |id| {
        snapshots
            .iter()
            .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
    };
    let append = find(current_id).context("rebased append is missing")?;
    let delete_id = append["parent-snapshot-id"]
        .as_i64()
        .context("rebased append has no delete parent")?;
    let delete = find(delete_id).context("rebased delete is missing")?;
    ensure!(
        current["table-uuid"] == previous["table-uuid"]
            && append["summary"]["operation"] == "append"
            && delete["summary"]["operation"] == "delete"
            && delete["summary"]["novarocks.mv.full-refresh-stage.v1"].is_string()
            && delete["parent-snapshot-id"].as_i64() == Some(previous_id),
        "full refresh must attach the new delete/append pair to the actual previous main"
    );
    Ok(delete_id)
}

fn window_record(metadata: &serde_json::Value) -> Result<super::mv_uea7_documents::wire::Record> {
    let current = window_snapshot(metadata)?;
    let snapshot = metadata["snapshots"]
        .as_array()
        .context("window target has no snapshots")?
        .iter()
        .find(|v| v["snapshot-id"].as_i64() == Some(current))
        .context("window target main is absent")?;
    let frame = snapshot["summary"][super::mv_uea7_documents::wire::RECORD]
        .as_str()
        .context("window target main has no publication")?;
    super::mv_uea7_documents::wire::record(frame)
}
fn require_window_watermark(
    context: &ScenarioContext,
    rest: &str,
    mv: &str,
    expected: i64,
    label: &str,
) -> Result<()> {
    let storage = current_mv_storage_name(context, rest, "ns", mv)?;
    let metadata = window_metadata(context, rest, &storage, label)?;
    require_window_metadata_watermark(&metadata, expected)
}

fn require_window_metadata_watermark(metadata: &serde_json::Value, expected: i64) -> Result<()> {
    let graph = super::mv_uea7_documents::wire::Graph::from_metadata(metadata)?;
    let record = window_record(metadata)?;
    ensure!(
        graph.record_snapshot_watermarks(&record)? == [Some(expected)],
        "MV publication did not retain its exact original Source To watermark"
    );
    Ok(())
}
fn require_window_publication_unchanged(
    before: &serde_json::Value,
    after: &serde_json::Value,
) -> Result<()> {
    ensure!(
        before["table-uuid"] == after["table-uuid"]
            && before["current-snapshot-id"] == after["current-snapshot-id"]
            && window_record(before)? == window_record(after)?,
        "failed source refresh changed target main or exact P"
    );
    let before_graph = super::mv_uea7_documents::wire::Graph::from_metadata(before)?;
    let after_graph = super::mv_uea7_documents::wire::Graph::from_metadata(after)?;
    ensure!(
        before_graph.roots == after_graph.roots,
        "failed source refresh changed original target document roots"
    );
    Ok(())
}
fn wait_window_target_cleanup(
    context: &ScenarioContext,
    rest: &str,
    storage: &str,
    before: &serde_json::Value,
    label: &str,
) -> Result<()> {
    let expected = before["refs"]
        .as_object()
        .context("target has no original ref inventory")?;
    let mut observation = 0usize;
    loop {
        context.remaining("observe actual failed-write target ref cleanup")?;
        let after = window_metadata(
            context,
            rest,
            storage,
            &format!("{label}-cleanup-{observation}"),
        )?;
        require_window_publication_unchanged(before, &after)?;
        let actual = after["refs"]
            .as_object()
            .context("target has no cleanup ref inventory")?;
        if actual.keys().all(|name| expected.contains_key(name)) {
            // Prior housekeeping refs may disappear independently. Only refs
            // introduced by this failed refresh must settle here; main/P are
            // checked separately and never inferred from this inventory.
            return Ok(());
        }
        observation = observation
            .checked_add(1)
            .context("target cleanup observation ordinal overflow")?;
        // Poll an actual catalog fact under the original deadline; this does
        // not declare backend or Source exit, which the original teardown owns.
        thread::sleep(POLL_INTERVAL);
    }
}

fn require_window_failure(outcome: Result<()>, reason: u16) -> Result<()> {
    let Err(failure) = outcome else {
        bail!("source identity/endpoint drift succeeded");
    };
    let original = failure
        .chain()
        .find_map(|value| value.downcast_ref::<StatementFailure>())
        .context("source drift did not retain an original typed SQL error")?;
    let server = mv_public_error(original)?;
    ensure!(
        server.error_code == 65542
            && server.error_name == "REMOTE_TASK_ERROR"
            && server.error_type == "INTERNAL_ERROR"
            && server.message.starts_with("[query.execution.dependency]")
            && server.message.contains(&format!("(reason 4:{reason})")),
        "wrong original public Source failure: {server:?}; {failure:#}"
    );
    Ok(())
}
fn window_metadata_location(context: &ScenarioContext, rest: &str, table: &str) -> Result<String> {
    let loaded: serde_json::Value = Client::builder()
        .no_proxy()
        .timeout(context.remaining("read original replacement metadata pointer")?)
        .build()?
        .get(format!(
            "{}/v1/namespaces/ns/tables/{table}",
            rest.trim_end_matches('/')
        ))
        .send()?
        .error_for_status()?
        .json()?;
    loaded["metadata-location"]
        .as_str()
        .map(str::to_owned)
        .context("replacement source has no actual metadata-location")
}
fn register_window_source(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    metadata_location: &str,
) -> Result<()> {
    // Same formal register request used by catalog_publication::register_source.
    let response = Client::builder()
        .no_proxy()
        .timeout(context.remaining("register exact replacement source")?)
        .build()?
        .post(format!(
            "{}/v1/namespaces/ns/register",
            rest.trim_end_matches('/')
        ))
        .json(&serde_json::json!({"name":table,"metadata-location":metadata_location}))
        .send()?;
    ensure!(
        response.status().is_success(),
        "external source registration failed: {}",
        response.status()
    );
    Ok(())
}

impl Scenario for MvCurrentDependencyRecheck {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.publication")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the dependency replacement and recheck phases",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/current-dependency-recheck"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fault_dir = scenario_root.join("mv-recovery-faults");
        fs::create_dir_all(&fault_dir)?;
        let (fixture, launch) =
            ManagedMvRestFixture::start(scenario_root, "system_mv_dependency_recheck", deadline)?;
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut grants = vec![control_plan::recovery(
            "dependency-data-prepared",
            "system_mv_dependency_recheck",
            "ns",
            "orders_mv",
            "data-prepared",
            "before-current-dependency-recheck",
            &scenario_root.join("mv-recovery-faults"),
        )?];
        for (mv, phase) in [
            ("window_first_mv", "source-pinned"),
            ("window_full_mv", "source-prepared"),
            ("window_delta_mv", "source-prepared"),
            ("window_uuid_mv", "source-prepared"),
            ("window_endpoint_mv", "source-prepared"),
        ] {
            grants.push(control_plan::recovery(
                &format!("source-window-{mv}"),
                "system_mv_dependency_recheck",
                "ns",
                mv,
                phase,
                &format!("source-window-{mv}"),
                &scenario_root.join("mv-recovery-faults"),
            )?);
        }
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![FeLaunchIntent::MvActions(grants)],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use super::mv_uea7_documents::{commit_updates, wire::Graph};

        require_three_backends(context)?;
        let catalog = "system_mv_dependency_recheck";
        let (rest_uri, row_reader) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
            let fixture = fixture
                .as_ref()
                .context("managed MV fixture is missing after cluster launch")?;
            (
                fixture.rest_uri().to_owned(),
                StorageRowOracle::new(fixture)?,
            )
        };
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, true)?;
        source_window_interleavings(context, &mut conn, catalog, &rest_uri, &row_reader)?;
        execute(
            context,
            &mut conn,
            "create MV for Current dependency recheck",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders",
        )?;
        refresh(context, &mut conn, "orders_mv")?;
        execute(
            context,
            &mut conn,
            "advance the source before the held refresh",
            "INSERT INTO orders VALUES (3, 30)",
        )?;

        let fault_dir = context.scenario_root().join("mv-recovery-faults");
        let prepared = FileTrigger::create(
            &fault_dir.join("mv-refresh-at-data-prepared.trigger"),
            "token=before-current-dependency-recheck\n",
        )?;
        let held_refresh = spawn_refresh(
            context.sql_user().to_string(),
            context.trino_port(),
            catalog,
            "orders_mv",
            context.deadline(),
        );
        wait_for_fe_marker(
            context,
            &held_refresh,
            &format!(
                "{} phase=data-prepared token=before-current-dependency-recheck",
                novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE
            ),
            "wait for BE computation before Current recheck",
        )?;
        let storage = current_mv_storage_name(context, &rest_uri, "ns", "orders_mv")?;
        let before_injection = load_metadata(context, &rest_uri, "ns", &storage)?;
        let graph = Graph::from_metadata(&before_injection)?;
        let missing_key = format!("novarocks.doc.v2.rev.{}", graph.interpretation);
        context.action(format!(
            "remove current interpretation version {missing_key} without changing main"
        ));
        // This external metadata-only write leaves snapshot OCC satisfied so
        // the held refresh must reobserve its Current documents before commit.
        let after_injection = commit_updates(
            context,
            &rest_uri,
            "ns",
            &storage,
            &before_injection,
            vec![serde_json::json!({"action":"remove-properties","removals":[&missing_key]})],
            "remove-current-interpretation",
        )?;
        assert_rest_snapshot_state_unchanged(&before_injection, &after_injection)
            .context("external interpretation removal changed the MV snapshot state")?;
        prepared.remove()?;
        context.action("verify an externally changed L stops the old refresh before commit");
        match held_refresh.recv_timeout(context.remaining("receive stale MV refresh")?) {
            Ok(Err(error))
                if format!("{error:#}")
                    .to_ascii_lowercase()
                    .contains("corrupt")
                    && format!("{error:#}").contains(&missing_key) => {}
            Ok(Err(error)) => {
                return Err(error).context("stale MV refresh failed for another reason");
            }
            Ok(Ok(())) => bail!("stale MV refresh published after L changed"),
            Err(error) => bail!("stale MV refresh did not finish: {error}"),
        }
        let after_rejection = load_mv_storage_metadata(context, &rest_uri, "ns", "orders_mv")?;
        assert_rest_snapshot_state_unchanged(&before_injection, &after_rejection)
            .context("rejected stale refresh changed the MV snapshot state")?;
        context
            .action("Current interpretation drift rejected with the MV snapshot state unchanged");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

#[derive(Default)]
struct MvStagedPublishedRecovery {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvStagedPublishedRecovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the staged publication recovery phase",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/staged-published-recovery"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fault_dir = scenario_root.join("mv-recovery-faults");
        fs::create_dir_all(&fault_dir).with_context(|| {
            format!("create MV recovery fault directory {}", fault_dir.display())
        })?;
        let (fixture, launch) =
            ManagedMvRestFixture::start(scenario_root, "system_mv_recovery", deadline)?;

        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![
                FeLaunchIntent::MvActions(vec![control_plan::recovery(
                    "staged-write-committed",
                    "system_mv_recovery",
                    "ns",
                    "orders_mv",
                    "write-committed",
                    "staged-before-publication",
                    &scenario_root.join("mv-recovery-faults"),
                )?]),
                FeLaunchIntent::MvActions(vec![control_plan::recovery(
                    "published-before-cleanup",
                    "system_mv_recovery",
                    "ns",
                    "orders_mv",
                    "publication-committed",
                    "published-before-cleanup",
                    &scenario_root.join("mv-recovery-faults"),
                )?]),
                FeLaunchIntent::Ordinary,
            ],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fault_dir = context.scenario_root().join("mv-recovery-faults");
        let catalog = "system_mv_recovery";
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, true)?;
        execute(
            context,
            &mut conn,
            "create MV for staged and published recovery",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders",
        )?;

        // A canonical publication is one commit: the rows and the publication
        // document land together, so there is no staged-but-unpublished state
        // to crash into. What this window still proves is that a crash between
        // that commit and the coordinator's own record of it leaves the committed
        // publication visible and re-refreshable.
        let staged = FileTrigger::create(
            &fault_dir.join("mv-refresh-at-write-committed.trigger"),
            "token=staged-before-publication\n",
        )?;
        context.action("armed committed-before-record crash barrier");
        let staged_refresh = spawn_refresh(
            context.sql_user().to_string(),
            context.trino_port(),
            catalog,
            "orders_mv",
            context.deadline(),
        );
        wait_for_fe_marker(
            context,
            &staged_refresh,
            &format!(
                "{} phase=write-committed token=staged-before-publication",
                novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE
            ),
            "wait for committed-before-record barrier",
        )?;
        context.action("kill FE between the publication commit and its record");
        context
            .handle()
            .kill_fe()
            .context("kill FE at staged recovery barrier")?;
        staged.remove()?;
        expect_refresh_failure_after_fe_exit(
            context,
            staged_refresh,
            "staged refresh client after FE termination",
        )?;
        restart_coordinator(context, "restart FE after committed-before-record crash")?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, catalog)?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "verify the committed publication survived the unrecorded crash",
        )?;
        refresh_nonaggregate_after_restart(context, &mut conn, catalog, "orders_mv")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "verify recovery re-refreshes onto the same published rows",
        )?;
        execute(
            context,
            &mut conn,
            "add source row before publication-committed crash",
            "INSERT INTO orders VALUES (3, 30)",
        )?;

        let published = FileTrigger::create(
            &fault_dir.join("mv-refresh-at-publication-committed.trigger"),
            "token=published-before-cleanup\n",
        )?;
        context.action("armed publication-committed crash barrier");
        let published_refresh = spawn_refresh(
            context.sql_user().to_string(),
            context.trino_port(),
            catalog,
            "orders_mv",
            context.deadline(),
        );
        wait_for_fe_marker(
            context,
            &published_refresh,
            &format!(
                "{} phase=publication-committed token=published-before-cleanup",
                novarocks_failpoint::observation_marker::MV_RECOVERY_PHASE
            ),
            "wait for publication recovery barrier",
        )?;
        context.action("kill FE after MV main publication and before cleanup");
        context
            .handle()
            .kill_fe()
            .context("kill FE at publication recovery barrier")?;
        published.remove()?;
        expect_refresh_failure_after_fe_exit(
            context,
            published_refresh,
            "publication refresh client after FE termination",
        )?;
        restart_coordinator(context, "restart FE after publication-committed crash")?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, catalog)?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20), (3, 30)],
            "verify published snapshot remains visible after recovery",
        )?;
        refresh_nonaggregate_after_restart(context, &mut conn, catalog, "orders_mv")?;
        context.action("staged and published crash windows converged through public MV behavior");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

#[derive(Default)]
struct MvFirstRefreshStaging {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvFirstRefreshStaging {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.publication")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the first refresh staging phase",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/first-refresh-staging"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) =
            ManagedMvRestFixture::start(scenario_root, "system_mv_staging", deadline)?;
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::first_refresh_plan(cluster_size, original_deadline).map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let catalog = "system_mv_staging";
        let (rest_uri, row_reader) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
            let fixture = fixture
                .as_ref()
                .context("managed MV fixture is missing after cluster launch")?;
            (
                fixture.rest_uri().to_owned(),
                StorageRowOracle::new(fixture)?,
            )
        };
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, true)?;

        execute(
            context,
            &mut conn,
            "create first-refresh projection MV",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders",
        )?;
        let storage = CapturedStorage::capture(context, &rest_uri, "orders_mv")?;
        refresh(context, &mut conn, "orders_mv")?;
        let publication = storage.load(context, &rest_uri)?;
        storage.assert_rows(
            context,
            &row_reader,
            &publication,
            &[(1, 10), (2, 20)],
            ["k1", "v2"],
            "staged-projection-first-refresh",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "verify staged projection first refresh publishes only completed main snapshot",
        )?;

        execute(
            context,
            &mut conn,
            "create first-refresh aggregate MV",
            "CREATE MATERIALIZED VIEW orders_agg_mv AS SELECT k1, SUM(v2) AS total_v2 FROM orders GROUP BY k1",
        )?;
        let storage = CapturedStorage::capture(context, &rest_uri, "orders_agg_mv")?;
        refresh(context, &mut conn, "orders_agg_mv")?;
        let publication = storage.load(context, &rest_uri)?;
        storage.assert_rows(
            context,
            &row_reader,
            &publication,
            &[(1, 10), (2, 20)],
            ["k1", "total_v2"],
            "staged-aggregate-first-refresh",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total_v2 FROM orders_agg_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "verify staged aggregate first refresh",
        )?;

        execute(
            context,
            &mut conn,
            "create MV used to prove failed first refresh is not published",
            "CREATE MATERIALIZED VIEW orders_start_fault_mv AS SELECT k1, v2 FROM orders",
        )?;
        let storage = CapturedStorage::capture(context, &rest_uri, "orders_start_fault_mv")?;
        let before = storage.load(context, &rest_uri)?;
        storage.require_unpublished(context, &before, "before-first-refresh")?;
        // The refresh has to fail from inside a task that was really admitted
        // and really started, because that is what leaves a staged main
        // snapshot behind for the publication rule to discard. A refused
        // admission would prove nothing about staging. The fault fires on the
        // backend it is armed for; the MV's base table is a connector scan, so
        // its scan fragment is placed on every live backend and that backend
        // does get a task.
        let injected_baseline = total_be_marker_count(context, TASK_EXECUTION_FAILURE_MARKER)?;
        let deadline = context.deadline();
        // The actual connection is idle after catalog/database setup. Arm the
        // exact outer REFRESH bytes before its real statement admission.
        let pending = conn.submit(control_plan::FIRST_REFRESH_SQL)?;
        let cancel = pending.cancel_handle();
        let observation = match context
            .handle()
            .arm_selected_statement_observation_for_client_query(
                control_plan::FIRST_REFRESH_TOKEN,
                &pending.query_id,
                control_plan::FIRST_REFRESH_SQL,
                deadline,
            ) {
            Ok(observation) => observation,
            Err(primary) => {
                return control_plan::with_cleanup(
                    Err(primary),
                    cancel.delete(deadline).map_err(Into::into),
                );
            }
        };
        let armed = context.handle().arm_selected_query_lifecycle_fault(
            0,
            TASK_EXECUTION_FAILURE,
            control_plan::FIRST_REFRESH_TOKEN,
        );
        if let Err(error) = armed {
            let drained = context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, deadline);
            return control_plan::with_cleanup(
                Err(error),
                control_plan::with_cleanup(drained, cancel.delete(deadline).map_err(Into::into)),
            );
        }
        context.action("armed an injected task execution failure for MV first refresh");
        let refresh_result = conn.run_pending(pending);
        let cancelled = if mv_response_needs_cancel(&refresh_result) {
            cancel.delete(deadline).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let cleanup_result = context
            .handle()
            .clear_query_lifecycle_faults()
            .context("clear injected task execution failure");
        // The original pending returned its actual response before observation drain.
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let refresh_result = mv_response_with_cleanup(
            refresh_result,
            control_plan::with_cleanup(
                cancelled,
                control_plan::with_cleanup(cleanup_result, drained),
            ),
        )?;
        let error = refresh_result
            .expect_err("an injected task execution failure must fail the MV first refresh");
        mv_public_error(&error)?;
        if error.to_string().is_empty() {
            bail!("injected task execution failure returned an empty MV refresh error");
        }
        // Without this the remaining assertions would also hold for a refresh
        // that failed for an unrelated reason, or for one that never ran a
        // distributed task at all.
        let injected = total_be_marker_count(context, TASK_EXECUTION_FAILURE_MARKER)?;
        if injected <= injected_baseline {
            bail!(
                "MV first refresh failed without the injected task execution failure firing; \
                 expected a new {TASK_EXECUTION_FAILURE_MARKER} across the BE logs, \
                 count stayed at {injected_baseline}"
            );
        }
        let after = storage.load(context, &rest_uri)?;
        storage.require_unpublished(context, &after, "after-failed-first-refresh")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_start_fault_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "public V expands to the source after its first refresh fails",
        )?;
        context.action("validated first-refresh staging publishes no partial main snapshot");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

#[derive(Default)]
struct MvBaseIdentityReplacement {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvBaseIdentityReplacement {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the base identity replacement phase",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/base-identity-replacement"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) =
            ManagedMvRestFixture::start(scenario_root, "system_mv_base_identity", deadline)?;

        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![FeLaunchIntent::Ordinary, FeLaunchIntent::Ordinary],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let catalog = "system_mv_base_identity";
        let rest_uri = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .as_ref()
            .context("managed MV fixture is missing after cluster launch")?
            .rest_uri()
            .to_owned();
        let mut conn = connect(context)?;
        setup_orders_fixture_rest(context, &mut conn, catalog, true)?;
        execute(
            context,
            &mut conn,
            "create MV with a durable base-object binding",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders",
        )?;
        refresh(context, &mut conn, "orders_mv")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read publication before replacing its base table",
        )?;

        use super::mv_uea7_documents::wire::{Graph, MANAGEMENT};
        let old_source = load_metadata(context, &rest_uri, "ns", "orders")?;
        let old_target = Graph::from_metadata(&load_mv_storage_metadata(
            context,
            &rest_uri,
            "ns",
            "orders_mv",
        )?)?;
        drop(conn);

        let replace = |context: &mut ScenarioContext, rows: &str| -> Result<SqlSession> {
            externally_drop_rest_table(context, &rest_uri, "ns", "orders")?;
            let mut conn = connect(context)?;
            select_catalog_and_database(context, &mut conn, catalog)?;
            execute(
                context,
                &mut conn,
                "recreate base table under the same logical name",
                "CREATE TABLE orders (k1 INT, v2 BIGINT) WITH (format_version = 3)",
            )?;
            execute(context, &mut conn, "seed replacement base table", rows)?;
            Ok(conn)
        };
        let mut conn = replace(context, "INSERT INTO orders VALUES (9, 90)")?;
        execute(
            context,
            &mut conn,
            "use the unrewritten source query as the replacement oracle",
            "SET SESSION novarocks_enable_materialized_view_rewrite = false",
        )?;
        refresh(context, &mut conn, "orders_mv")?;
        for sql in [
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            "SELECT k1, v2 FROM orders ORDER BY k1",
        ] {
            assert_rows(
                context,
                &mut conn,
                sql,
                &[(9, 90)],
                "validate the replacement bag",
            )?;
        }
        let source = load_metadata(context, &rest_uri, "ns", "orders")?;
        let published_target = load_mv_storage_metadata(context, &rest_uri, "ns", "orders_mv")?;
        let target = Graph::from_metadata(&published_target)?;
        let record = target
            .snapshots
            .iter()
            .find_map(|(id, record)| {
                (Some(*id) == target.current)
                    .then_some(record.as_ref())
                    .flatten()
            })
            .context("replacement refresh has no Current publication")?;
        let snapshot = source["current-snapshot-id"]
            .as_i64()
            .context("replacement lacks Current")?;
        let source_uuid = source["table-uuid"]
            .as_str()
            .context("replacement source lacks its table UUID")?;
        ensure!(
            source["table-uuid"] != old_source["table-uuid"]
                && target.record_iceberg_source_uuids(record)? == [source_uuid]
                && target.definition != old_target.definition
                && target.binding != old_target.binding
                && target.record_snapshot_watermarks(record)? == [Some(snapshot)],
            "replacement P does not retain the new binding and its exact source watermark"
        );
        drop(conn);
        // Leave the replacement source unpublished when the next incarnation starts.
        drop(replace(context, "INSERT INTO orders VALUES (10, 100)")?);
        let unpublished_source = load_metadata(context, &rest_uri, "ns", "orders")?;
        ensure!(
            unpublished_source["table-uuid"]
                .as_str()
                .is_some_and(|uuid| uuid != source_uuid),
            "the restart fixture did not create a distinct unpublished source identity"
        );

        restart_coordinator(context, "restart FE after same-name base replacement")?;
        let mut conn = connect(context)?;
        select_catalog_and_database(context, &mut conn, catalog)?;
        execute(
            context,
            &mut conn,
            "enable rewriting before observing the replacement source",
            "SET SESSION novarocks_enable_materialized_view_rewrite = true",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders ORDER BY k1",
            &[(10, 100)],
            "read the replacement source without serving the old MV publication",
        )?;
        let after_refusal = load_mv_storage_metadata(context, &rest_uri, "ns", "orders_mv")?;
        assert_rest_snapshot_state_unchanged(&published_target, &after_refusal)?;
        ensure!(
            after_refusal["table-uuid"] == published_target["table-uuid"]
                && after_refusal["properties"].get(MANAGEMENT).is_none(),
            "startup or the unrewritten read changed the target identity or wrote a management slot"
        );
        refresh(context, &mut conn, "orders_mv")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(10, 100)],
            "publish the replacement source only after an explicit refresh",
        )?;
        let metadata = load_mv_storage_metadata(context, &rest_uri, "ns", "orders_mv")?;
        let (snapshot, record) = current_content_publication(&metadata)?;
        let full = Graph::from_metadata(&metadata)?;
        ensure!(
            Some(snapshot) == full.current
                && full.record_iceberg_source_uuids(&record)?
                    == [unpublished_source["table-uuid"]
                        .as_str()
                        .context("missing replacement UUID")?]
                && full.record_snapshot_watermarks(&record)?
                    == [unpublished_source["current-snapshot-id"].as_i64()],
            "the explicit refresh did not record the replacement UUID and source endpoint"
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

#[derive(Default)]
struct MvLakePublicationRestartRebuild {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvLakePublicationRestartRebuild {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize lake publication and the recovery phase",
            ))
    }

    fn name(&self) -> &'static str {
        "mv/lake-publication-restart-rebuild"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fixture = ManagedMvRestFixture::start_unbound(scenario_root, deadline)?;
        let launch = fixture.static_launch_at(
            &scenario_root.join("lake-publication-catalog"),
            "system_mv_lake_rebuild",
            fixture.rest_uri(),
        )?;

        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if slot.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *slot = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![FeLaunchIntent::Ordinary, FeLaunchIntent::Ordinary],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let rest = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .as_ref()
            .context("managed MV fixture is missing")?
            .rest_uri()
            .to_owned();
        let mut conn = connect(context)?;
        require_preconfigured_catalog(&mut conn, "system_mv_lake_rebuild", context.deadline())?;
        for sql in [
            "CREATE SCHEMA system_mv_lake_rebuild.ns",
            "CREATE TABLE system_mv_lake_rebuild.ns.orders (k1 INTEGER NOT NULL, v2 BIGINT) WITH (format_version = 3)",
            "INSERT INTO system_mv_lake_rebuild.ns.orders VALUES (1, 10), (2, 20)",
            "CREATE MATERIALIZED VIEW system_mv_lake_rebuild.ns.orders_mv WITH (gc_enabled = false) AS SELECT k1, v2 FROM system_mv_lake_rebuild.ns.orders",
            "REFRESH MATERIALIZED VIEW system_mv_lake_rebuild.ns.orders_mv",
        ] {
            execute(
                context,
                &mut conn,
                "establish data and the original lake publication",
                sql,
            )?;
        }
        let initial = load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?;
        let graph = super::mv_uea7_documents::wire::Graph::from_metadata(&initial)?;
        assert_keyed_mv_layout(&initial, &graph)?;
        execute(
            context,
            &mut conn,
            "advance the base without refreshing its MV",
            "INSERT INTO system_mv_lake_rebuild.ns.orders VALUES (3, 30)",
        )?;
        drop(conn);
        let deadline = context.deadline();
        context.handle().begin_fe_drain()?;
        context.handle().wait_fe_exit_until(deadline)?;
        context.handle().remove_stopped_fe_state_store()?;
        restart_coordinator(
            context,
            "start a normal FE with empty SQLite and the preconfigured catalog",
        )?;
        let mut conn = connect(context)?;
        execute(
            context,
            &mut conn,
            "refresh the named target on the first business statement",
            "REFRESH MATERIALIZED VIEW system_mv_lake_rebuild.ns.orders_mv",
        )?;
        let latest = load_mv_storage_metadata(context, &rest, "ns", "orders_mv")?;
        let latest_graph = super::mv_uea7_documents::wire::Graph::from_metadata(&latest)?;
        assert_keyed_mv_layout(&latest, &latest_graph)?;
        ensure!(
            initial["table-uuid"] == latest["table-uuid"]
                && initial["current-snapshot-id"] != latest["current-snapshot-id"]
                && initial["properties"]["gc.enabled"] == latest["properties"]["gc.enabled"],
            "the exact target did not publish from empty StateStore with its storage properties"
        );
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM system_mv_lake_rebuild.ns.orders_mv ORDER BY k1",
            &[(1, 10), (2, 20), (3, 30)],
            "read the complete bag after cold refresh",
        )
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

/// Counts one marker across every backend's log.
///
/// A single injected failure happens on one backend, so the sum is the honest
/// quantity here: counting the number of distinct backends that saw it would
/// assert a fanout the injection never claims.
fn total_be_marker_count(context: &mut ScenarioContext, marker: &str) -> Result<usize> {
    let be_count = context.handle().be_count();
    let mut total = 0;
    for index in 0..be_count {
        total += context
            .handle()
            .be_log_count(index, marker)
            .with_context(|| format!("count {marker} in BE[{index}] log"))?;
    }
    Ok(total)
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let be_count = context.handle().be_count();
    if be_count != WORKERS {
        bail!(
            "{} requires 1FE+3BE, but runner launched {} BE(s)",
            context.name(),
            be_count
        );
    }
    context.action("confirmed 1FE+3BE topology");
    Ok(())
}

fn connect(context: &mut ScenarioContext) -> Result<SqlSession> {
    context.remaining("connect MV SQL client")?;
    context.action("connect through public Trino protocol");
    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
        .map_err(Into::into)
}

fn setup_orders_fixture_rest(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    seed_rows: bool,
) -> Result<()> {
    require_preconfigured_catalog(conn, catalog, context.deadline())?;
    create_orders_fixture_tables(context, conn, catalog, seed_rows)
}

fn create_orders_fixture_tables(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    seed_rows: bool,
) -> Result<()> {
    execute(
        context,
        conn,
        "create MV fixture namespace",
        &format!("CREATE SCHEMA {catalog}.ns"),
    )?;
    select_catalog_and_database(context, conn, catalog)?;
    execute(
        context,
        conn,
        "create MV source table",
        "CREATE TABLE orders (k1 INT, v2 BIGINT) WITH (format_version = 3)",
    )?;
    if seed_rows {
        execute(
            context,
            conn,
            "seed MV source table",
            "INSERT INTO orders VALUES (1, 10), (2, 20)",
        )?;
    }
    Ok(())
}

fn select_catalog_and_database(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
) -> Result<()> {
    execute(
        context,
        conn,
        "select MV catalog and namespace",
        &format!("USE {catalog}.ns"),
    )
}

fn named_view_target(action: CatalogWireAction, namespace: &str, view: &str) -> CatalogWireTarget {
    CatalogWireTarget {
        action,
        namespace: vec![namespace.to_owned()],
        name: Some(view.to_owned()),
        destination: None,
    }
}

fn externally_drop_rest_view(
    context: &mut ScenarioContext,
    rest_uri: &str,
    namespace: &str,
    view: &str,
) -> Result<()> {
    let url = format!(
        "{}/v1/namespaces/{namespace}/views/{view}",
        rest_uri.trim_end_matches('/')
    );
    context.action("drop the named View through the private Iceberg REST catalog");
    Client::builder()
        .no_proxy()
        .timeout(context.remaining("drop View through the external REST catalog")?)
        .build()?
        .delete(&url)
        .send()?
        .error_for_status()
        .with_context(|| format!("REST catalog rejected View deletion at {url}"))?;
    Ok(())
}

fn externally_drop_rest_table(
    context: &mut ScenarioContext,
    rest_uri: &str,
    namespace: &str,
    table: &str,
) -> Result<()> {
    let url = format!(
        "{}/v1/namespaces/{namespace}/tables/{table}",
        rest_uri.trim_end_matches('/')
    );
    context.action("drop original base table through the private Iceberg REST catalog");
    Client::builder()
        .no_proxy()
        .timeout(context.remaining("drop base table through external REST catalog")?)
        .build()
        .context("build external REST catalog client")?
        .delete(&url)
        .send()
        .with_context(|| format!("delete original base table at {url}"))?
        .error_for_status()
        .with_context(|| {
            format!("REST catalog rejected deletion of original base table at {url}")
        })?;
    Ok(())
}

fn assert_keyed_mv_layout(
    metadata: &serde_json::Value,
    graph: &super::mv_uea7_documents::wire::Graph,
) -> Result<()> {
    let interpretation = graph
        .versions
        .get(&graph.interpretation)
        .context("keyed MV lacks its referenced interpretation")?;
    let binding = graph
        .versions
        .get(&graph.binding)
        .context("keyed MV lacks its original binding")?;
    ensure!(
        binding.format.version == 5 && interpretation.format.version == 5,
        "keyed MV did not use B5/L5"
    );
    ensure!(
        optional_protobuf_bytes_field(&interpretation.bytes()?, 6)?.is_none(),
        "projection interpretation contains an unexpected apply key"
    );
    let fields = metadata["schemas"]
        .as_array()
        .and_then(|schemas| {
            schemas
                .iter()
                .find(|schema| schema["schema-id"] == metadata["current-schema-id"])
        })
        .and_then(|schema| schema["fields"].as_array())
        .context("keyed MV lacks its current Iceberg schema")?;
    ensure!(
        fields
            .iter()
            .map(|field| field["name"].as_str())
            .eq([Some("k1"), Some("v2")]),
        "MV storage schema differs from its two visible columns"
    );
    ensure!(
        graph.snapshots.iter().any(|(id, publication)| {
            Some(*id) == graph.current
                && publication
                    .as_ref()
                    .and_then(|record| record.binding.as_deref())
                    == Some(graph.binding.as_str())
        }),
        "keyed MV lacks a Current publication on its binding"
    );
    Ok(())
}

pub(super) fn protobuf_bytes_field(
    input: &[u8],
    expected_field: u64,
) -> Result<std::ops::Range<usize>> {
    optional_protobuf_bytes_field(input, expected_field)?
        .context("L document lacks its target schema field")
}

fn optional_protobuf_bytes_field(
    input: &[u8],
    expected_field: u64,
) -> Result<Option<std::ops::Range<usize>>> {
    let mut offset = 0;
    let mut selected = None;
    while offset < input.len() {
        let key = protobuf_varint(input, &mut offset)?;
        let field = key >> 3;
        match key & 7 {
            0 => {
                protobuf_varint(input, &mut offset)?;
            }
            2 => {
                let len = usize::try_from(protobuf_varint(input, &mut offset)?)?;
                let end = offset
                    .checked_add(len)
                    .context("protobuf field length overflow")?;
                if end > input.len() {
                    bail!("protobuf field exceeds L document");
                }
                if field == expected_field && selected.replace(offset..end).is_some() {
                    bail!("L document repeats protobuf field {expected_field}");
                }
                offset = end;
            }
            wire => bail!("unsupported L fixture protobuf wire type {wire}"),
        }
    }
    Ok(selected)
}

fn protobuf_varint(input: &[u8], offset: &mut usize) -> Result<u64> {
    let mut value = 0_u64;
    for shift in (0..=63).step_by(7) {
        let byte = *input.get(*offset).context("truncated L protobuf varint")?;
        *offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    bail!("L protobuf varint exceeds 64 bits")
}

fn assert_rest_snapshot_state_unchanged(
    before: &serde_json::Value,
    after: &serde_json::Value,
) -> Result<()> {
    for (name, original, observed) in [
        (
            "Current",
            &before["current-snapshot-id"],
            &after["current-snapshot-id"],
        ),
        (
            "main",
            &before["refs"]["main"]["snapshot-id"],
            &after["refs"]["main"]["snapshot-id"],
        ),
    ] {
        let expected = original
            .as_i64()
            .with_context(|| format!("original REST MV metadata has no {name} snapshot ID"))?;
        let actual = observed
            .as_i64()
            .with_context(|| format!("observed REST MV metadata has no {name} snapshot ID"))?;
        ensure!(
            actual == expected,
            "REST MV {name} snapshot changed from {expected} to {actual}"
        );
    }
    let expected = before["snapshots"]
        .as_array()
        .context("original REST MV metadata has no snapshot list")?;
    let actual = after["snapshots"]
        .as_array()
        .context("observed REST MV metadata has no snapshot list")?;
    ensure!(
        actual == expected,
        "REST MV snapshot list changed: observed {} snapshots, expected {}",
        actual.len(),
        expected.len()
    );
    Ok(())
}

fn mv_report_text<'a>(
    result: &StatementResult,
    row: &'a [TrinoValue],
    index: usize,
) -> Result<&'a str> {
    ensure!(
        result.is_result_set()
            && result
                .columns
                .get(index)
                .is_some_and(|column| column.type_signature.raw_type == "varchar"),
        "MV report omitted its declared text column {index}"
    );
    let Some(TrinoValue::Text(value)) = row.get(index) else {
        bail!("MV report omitted its non-null text field {index}")
    };
    Ok(value)
}
fn mv_state_column(result: &StatementResult, name: &str, ty: &str) -> Result<usize> {
    let columns = result
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.name == name)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    ensure!(
        result.is_result_set()
            && columns.len() == 1
            && result.columns[columns[0]].type_signature.raw_type == ty,
        "MV state table omitted or duplicated declared {ty} column {name}"
    );
    Ok(columns[0])
}
fn mv_state_names(result: &StatementResult) -> Result<Vec<String>> {
    let index = mv_state_column(result, "name", "varchar")?;
    result
        .rows
        .iter()
        .map(|row| mv_report_text(result, row, index).map(str::to_owned))
        .collect()
}
fn execute(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    action: &str,
    sql: &str,
) -> Result<()> {
    context.remaining(action)?;
    context.action(action);
    conn.execute(sql)
        .with_context(|| format!("{action}: {sql}"))
        .map(|_| ())
}

fn query(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    sql: &str,
    action: &str,
) -> Result<StatementResult> {
    context.remaining(action)?;
    context.action(action);
    conn.execute(sql)
        .with_context(|| format!("{action}: {sql}"))
}

fn refresh(context: &mut ScenarioContext, conn: &mut SqlSession, mv: &str) -> Result<()> {
    execute(
        context,
        conn,
        "refresh materialized view",
        &format!("REFRESH MATERIALIZED VIEW {mv}"),
    )
}

fn assert_rows(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    sql: &str,
    expected: &[(i32, i64)],
    action: &str,
) -> Result<()> {
    let actual: Vec<(i32, i64)> = mv_rows(&query(context, conn, sql, action)?)?;
    if actual != expected {
        bail!(
            "{action} returned {actual:?}, expected {expected:?}; {}",
            context.diagnostics()
        );
    }
    Ok(())
}

/// Retain the original domain fact in the error chain. Display is the producer's
/// safe canonical projection, explicitly not an observed client SQL response.
fn restart_coordinator(context: &mut ScenarioContext, action: &str) -> Result<()> {
    context.action(action);
    let deadline = context.deadline();
    let action = action.to_owned();
    context
        .handle()
        .restart_fe_until(deadline)
        .with_context(|| action)
}

fn wait_for_file_or_query(
    context: &mut ScenarioContext,
    path: &Path,
    query: &control_plan::ObservedQuery,
    action: &str,
) -> Result<()> {
    context.action(action);
    while !path.exists() {
        if query.is_finished() {
            bail!(
                "rewritten query completed before its completed-plan barrier; {}",
                context.diagnostics()
            );
        }
        context.remaining(action)?;
        thread::sleep(POLL_INTERVAL);
    }
    Ok(())
}

fn wait_for_fe_marker(
    context: &mut ScenarioContext,
    producer: &JoinedSqlResult,
    marker: &str,
    action: &str,
) -> Result<()> {
    context.action(action);
    loop {
        if producer
            .observe_required_marker(|| Ok(context.handle().fe_log_contents()?.contains(marker)))?
        {
            return Ok(());
        }
        context.remaining(action)?;
        thread::sleep(POLL_INTERVAL);
    }
}

fn wait_for_retained_mv_commit(
    context: &mut ScenarioContext,
    producer: &JoinedSqlResult,
    hold: &FixtureFaultGuard,
    action: &str,
) -> Result<()> {
    context.action(action);
    loop {
        if producer.observe_required_marker(|| {
            Ok(hold.trace().as_array().is_some_and(|events| {
                events
                    .iter()
                    .any(|event| event["event"] == "retained-before-forwarding")
            }))
        })? {
            return Ok(());
        }
        context.remaining(action)?;
        thread::sleep(POLL_INTERVAL);
    }
}

struct JoinedSqlResult {
    result: Receiver<Result<()>>,
    actor: Mutex<Option<thread::JoinHandle<Result<()>>>>,
    cancellation: Arc<Mutex<MvActorCancellation>>,
}
impl JoinedSqlResult {
    // Every caller holds an explicit refresh trigger until this marker. A
    // completed SQL producer without the marker cannot still reach the barrier.
    fn observe_required_marker(
        &self,
        mut marker_present: impl FnMut() -> Result<bool>,
    ) -> Result<bool> {
        // Keep the result untouched once the barrier is satisfied: the caller
        // still owns its later post-mutation or post-crash result assertion.
        if marker_present()? {
            return Ok(true);
        }
        let finished = self
            .actor
            .lock()
            .map_err(|_| anyhow::anyhow!("MV SQL actor lock poisoned"))?
            .as_ref()
            .is_none_or(thread::JoinHandle::is_finished);
        if !finished {
            return Ok(false);
        }
        // Read again after producer exit, so a marker emitted between the first
        // read and SQL completion still belongs to the satisfied barrier.
        if marker_present()? {
            return Ok(true);
        }
        match self.result.try_recv() {
            Err(mpsc::TryRecvError::Empty) => {
                self.join()?;
                bail!("original MV SQL producer exited without publishing its result")
            }
            Ok(Err(primary)) => {
                let primary = match self.join() {
                    Ok(()) => primary,
                    Err(cleanup) => {
                        primary.context(format!("original MV actor cleanup: {cleanup:#}"))
                    }
                };
                Err(primary.context("original MV SQL failed before its required observation"))
            }
            Ok(Ok(())) => {
                self.join()?;
                bail!("original MV SQL succeeded without reaching its required observation")
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                self.join()?;
                bail!("original MV SQL producer closed without publishing its result")
            }
        }
    }
    fn recv_timeout(&self, timeout: Duration) -> Result<Result<()>> {
        self.recv_timeout_inner(timeout, false)
    }
    // Only the two crash scenarios call this after kill_fe has actually waited
    // for this original FE and its role session to exit, before any restart.
    fn recv_timeout_after_original_coordinator_exit(
        &self,
        timeout: Duration,
    ) -> Result<Result<()>> {
        self.recv_timeout_inner(timeout, true)
    }
    fn recv_timeout_inner(
        &self,
        timeout: Duration,
        coordinator_exited: bool,
    ) -> Result<Result<()>> {
        let result = self
            .result
            .recv_timeout(timeout)
            .context("receive original MV SQL result");
        let cleanup = if coordinator_exited {
            let joined = self.join_reader();
            let retired = self
                .cancellation
                .lock()
                .map_err(|_| anyhow::anyhow!("original MV cancellation owner poisoned"))
                .map(|mut state| {
                    state.active.take();
                });
            control_plan::with_cleanup(joined, retired)
        } else {
            let cancelled = if result.is_err() {
                self.cancel_original()
            } else {
                Ok(())
            };
            control_plan::with_cleanup(cancelled, self.join())
        };
        match (result, cleanup) {
            (Ok(result), Ok(())) => Ok(result),
            (Err(primary), Err(cleanup)) | (Ok(Err(primary)), Err(cleanup)) => {
                control_plan::with_cleanup(Err(primary), Err(cleanup))
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
        }
    }
    fn cancel_original(&self) -> Result<()> {
        let active = {
            let mut state = self
                .cancellation
                .lock()
                .map_err(|_| anyhow::anyhow!("original MV cancellation owner poisoned"))?;
            state.requested = true;
            state.active.clone()
        };
        if let Some((cancel, deadline)) = active {
            cancel.delete(deadline)?;
            self.cancellation
                .lock()
                .map_err(|_| anyhow::anyhow!("original MV cancellation owner poisoned"))?
                .active
                .take();
        }
        Ok(())
    }
    fn join_reader(&self) -> Result<()> {
        if let Some(actor) = self
            .actor
            .lock()
            .map_err(|_| anyhow::anyhow!("MV SQL actor lock poisoned"))?
            .take()
        {
            actor
                .join()
                .map_err(|_| anyhow::anyhow!("original MV SQL actor panicked"))
                .and_then(|result| result)
        } else {
            Ok(())
        }
    }
    fn join(&self) -> Result<()> {
        let joined = self.join_reader();
        // The original Join owner retains nonterminal cleanup until exact
        // DELETE or confirmed exit of the same original FE, never reader EOF.
        let cancelled = self.cancel_original();
        control_plan::with_cleanup(joined, cancelled)
    }
}
impl Drop for JoinedSqlResult {
    fn drop(&mut self) {
        let cancelled = self.cancel_original();
        if let Err(error) = control_plan::with_cleanup(cancelled, self.join()) {
            eprintln!("Original MV SQL actor cleanup failed: {error:#}");
        }
    }
}

fn spawn_refresh(
    user: String,
    port: u16,
    catalog: &str,
    mv: &str,
    deadline: Instant,
) -> JoinedSqlResult {
    let catalog = catalog.to_string();
    let mv = mv.to_string();
    spawn_cancellable_sql_actor(move |cancellation| {
        let mut conn = SqlSession::new(&user, port, deadline)?;

        conn.execute(format!("USE {catalog}.ns"))?;
        run_original_mv_statement(
            &mut conn,
            &format!("REFRESH MATERIALIZED VIEW {mv}"),
            deadline,
            &cancellation,
        )?;
        Ok(())
    })
}

#[derive(Default)]
struct MvActorCancellation {
    requested: bool,
    active: Option<(novarocks_test_trino_client::CancelHandle, Instant)>,
}
fn run_original_mv_statement(
    session: &mut SqlSession,
    sql: &str,
    deadline: Instant,
    cancellation: &Arc<Mutex<MvActorCancellation>>,
) -> Result<()> {
    let pending = session.submit(sql)?;
    let cancel = pending.cancel_handle();
    let requested = {
        let mut state = cancellation
            .lock()
            .map_err(|_| anyhow::anyhow!("original MV cancellation owner poisoned"))?;
        ensure!(
            state.active.is_none(),
            "one actual target per original MV SQL actor"
        );
        state.active = Some((cancel.clone(), deadline));
        state.requested
    };
    // External cleanup before POST publication still addresses this SAME query
    // before its first GET; it never cancels a previous completed statement.
    if requested {
        cancel.delete(deadline)?;
    }
    let outcome = session.run_pending(pending);
    if !mv_response_needs_cancel(&outcome) {
        cancellation
            .lock()
            .map_err(|_| anyhow::anyhow!("original MV cancellation owner poisoned"))?
            .active
            .take();
    }
    // Return the actual reader error with its original capability still held.
    // The existing JoinedSqlResult owns the later physical cleanup decision.
    outcome.map(|_| ()).map_err(Into::into)
}
#[cfg(test)]
fn spawn_sql_actor(operation: impl FnOnce() -> Result<()> + Send + 'static) -> JoinedSqlResult {
    spawn_cancellable_sql_actor(move |_| operation())
}
fn spawn_cancellable_sql_actor(
    operation: impl FnOnce(Arc<Mutex<MvActorCancellation>>) -> Result<()> + Send + 'static,
) -> JoinedSqlResult {
    let (sender, receiver) = mpsc::sync_channel(1);
    let cancellation = Arc::new(Mutex::new(MvActorCancellation::default()));
    let original = cancellation.clone();
    let actor = thread::spawn(move || -> Result<()> {
        match sender.send(operation(original)) {
            Ok(()) => Ok(()),
            Err(mpsc::SendError(Err(primary))) => {
                Err(primary.context("MV SQL result owner closed before delivery"))
            }
            Err(mpsc::SendError(Ok(()))) => bail!("MV SQL result owner closed before delivery"),
        }
    });
    JoinedSqlResult {
        result: receiver,
        actor: Mutex::new(Some(actor)),
        cancellation,
    }
}

fn expect_refresh_failure_after_fe_exit(
    context: &mut ScenarioContext,
    receiver: JoinedSqlResult,
    action: &str,
) -> Result<()> {
    context.action(action);
    let timeout = context.remaining(action)?;
    let original = receiver
        .recv_timeout_after_original_coordinator_exit(timeout)
        .with_context(|| format!("receive and join original MV refresh after FE exit: {action}"))?;
    match original {
        Err(error)
            if error.chain().any(|cause| {
                matches!(
                    cause.downcast_ref::<StatementFailure>(),
                    Some(StatementFailure::Transport(_))
                )
            }) =>
        {
            Ok(())
        }
        Err(error) => Err(error.context(format!(
            "{action} did not retain its original transport failure"
        ))),
        Ok(()) => bail!("{action} unexpectedly succeeded"),
    }
}

fn refresh_nonaggregate_after_restart(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    mv: &str,
) -> Result<()> {
    require_nonaggregate_management_after_restart(context, conn, catalog, mv)?;
    refresh(context, conn, mv)
}

fn require_nonaggregate_management_after_restart(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    mv: &str,
) -> Result<()> {
    wait_for_status_phase(
        context,
        conn,
        catalog,
        mv,
        "MANAGEABLE",
        "read the exact lake target after FE replacement",
    )?;

    Ok(())
}

struct FileTrigger {
    path: PathBuf,
    removed: bool,
}

impl FileTrigger {
    fn create(path: &Path, contents: &str) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create trigger directory {}", parent.display()))?;
        }
        fs::write(path, contents).with_context(|| format!("write trigger {}", path.display()))?;
        Ok(Self {
            path: path.to_owned(),
            removed: false,
        })
    }

    fn remove(mut self) -> Result<()> {
        remove_if_exists(&self.path)?;
        self.removed = true;
        Ok(())
    }
}

impl Drop for FileTrigger {
    fn drop(&mut self) {
        if !self.removed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove trigger {}", path.display())),
    }
}

#[cfg(test)]
mod control_plan_tests {
    use super::*;
    use serde_json::Value;

    struct PlanInputs {
        root: tempfile::TempDir,
    }
    impl PlanInputs {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            Self { root }
        }
        fn summaries(&self, scenario: &dyn Scenario) -> Value {
            let deadline = Instant::now() + Duration::from_secs(5);
            let plan = scenario
                .test_session_plan(
                    &ScenarioLaunchConfig::default(),
                    self.root.path(),
                    3,
                    deadline,
                )
                .unwrap()
                .unwrap();
            assert_eq!(plan.deadline(), deadline);
            plan.planned_launch_summaries()
        }
    }
    fn coordinator_launches(value: &Value) -> Vec<&Value> {
        value
            .as_array()
            .unwrap()
            .iter()
            .filter(|launch| launch["role"] == "fe")
            .collect()
    }
    fn actions(launch: &Value) -> Vec<&str> {
        launch["grants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|grant| grant["action"].as_str().unwrap())
            .collect()
    }
    fn assert_backends_ordinary(value: &Value) {
        for launch in value
            .as_array()
            .unwrap()
            .iter()
            .filter(|launch| launch["role"].as_str().unwrap().starts_with("be-"))
        {
            assert_eq!(launch["ordinary"], true);
            assert!(launch["grants"].as_array().unwrap().is_empty());
        }
    }

    #[test]
    fn staged_recovery_grants_follow_the_two_actual_restart_boundaries() {
        let input = PlanInputs::new();
        let value = input.summaries(&MvStagedPublishedRecovery::default());
        let launches = coordinator_launches(&value);
        assert_eq!(launches.len(), 3);
        assert_eq!(actions(launches[0]), ["recovery-hold"]);
        assert_eq!(actions(launches[1]), ["recovery-hold"]);
        assert_eq!(launches[0]["ordinary"], false);
        assert_eq!(launches[1]["ordinary"], false);
        assert_ne!(launches[0]["session_id"], launches[1]["session_id"]);
        assert_eq!(launches[2]["ordinary"], true);
        assert!(actions(launches[2]).is_empty());
        assert_backends_ordinary(&value);
    }

    #[test]
    fn lake_wipe_uses_ordinary_launches() {
        let input = PlanInputs::new();
        let value = input.summaries(&MvLakePublicationRestartRebuild::default());
        let launches = coordinator_launches(&value);
        assert_eq!(launches.len(), 2);
        for launch in launches {
            assert_eq!(launch["ordinary"], true);
            assert!(actions(launch).is_empty());
        }
        assert_backends_ordinary(&value);
    }

    #[test]
    fn retained_state_restart_does_not_request_any_control_capability() {
        let input = PlanInputs::new();
        let value = input.summaries(&MvStateStoreRestart::default());
        assert_eq!(coordinator_launches(&value).len(), 2);
        for launch in value.as_array().unwrap() {
            assert_eq!(launch["ordinary"], true);
            assert!(actions(launch).is_empty());
        }
    }

    #[test]
    fn first_refresh_fault_targets_only_the_selected_worker_launch() {
        let input = PlanInputs::new();
        let value = input.summaries(&MvFirstRefreshStaging::default());
        let launches = value.as_array().unwrap();
        let coordinator = launches
            .iter()
            .find(|launch| launch["role"] == "fe")
            .unwrap();
        assert_eq!(
            actions(coordinator),
            ["bind-task-execution-failure", "observe"]
        );
        let backend = launches
            .iter()
            .find(|launch| launch["role"] == "be-0")
            .unwrap();
        assert_eq!(backend["ordinary"], false);
        assert_eq!(actions(backend), ["task-execution-failure"]);
        for launch in launches
            .iter()
            .filter(|launch| launch["role"] == "be-1" || launch["role"] == "be-2")
        {
            assert_eq!(launch["ordinary"], true);
            assert!(actions(launch).is_empty());
        }
        assert!(
            launches
                .iter()
                .flat_map(|launch| actions(launch))
                .all(|action| action != "accelerator-wipe")
        );
    }

    #[test]
    fn storage_rewrite_observer_does_not_survive_the_ordinary_restart_slot() {
        let input = PlanInputs::new();
        let value =
            input.summaries(&crate::scenarios::mv_uea7_storage::MvStorageContract::default());
        let launches = coordinator_launches(&value);
        assert_eq!(launches.len(), 2);
        assert_eq!(actions(launches[0]), ["rewrite-hold", "observe"]);
        assert_eq!(launches[1]["ordinary"], true);
        assert!(actions(launches[1]).is_empty());
        assert_backends_ordinary(&value);
    }
}

#[cfg(test)]
mod refresh_marker_tests {
    use super::*;

    fn query_failure() -> anyhow::Error {
        let error = serde_json::from_value::<novarocks_test_trino_client::TrinoError>(serde_json::json!({
            "errorCode":46,"errorName":"TABLE_NOT_FOUND","errorType":"USER_ERROR","message":"original refresh SQL failed"
        })).unwrap();
        anyhow::Error::from(StatementFailure::Trino(error)).context("execute original refresh")
    }
    fn assert_original_sql_error(error: &anyhow::Error) {
        let Some(StatementFailure::Trino(actual)) = error.downcast_ref::<StatementFailure>() else {
            panic!("original typed SQL error missing: {error:#}");
        };
        assert_eq!(actual.error_code, 46);
        assert_eq!(actual.error_name, "TABLE_NOT_FOUND");
        assert_eq!(actual.error_type, "USER_ERROR");
        assert_eq!(actual.message, "original refresh SQL failed");
    }

    #[test]
    fn source_hold_expected_refusal_keeps_the_original_typed_sql_cause() {
        let outcome =
            source_hold_outcomes(Some(Err(query_failure())), Ok(()), Ok(()), Ok(()), Ok(()))
                .unwrap();
        assert_original_sql_error(&outcome.unwrap_err());
    }

    #[test]
    fn source_hold_release_failure_cannot_replace_an_original_sql_failure() {
        let error = source_hold_outcomes(
            Some(Err(query_failure())),
            Ok(()),
            Ok(()),
            Ok(()),
            Err(anyhow::anyhow!("original trigger release failed")),
        )
        .unwrap_err();
        assert_original_sql_error(&error);
        assert!(format!("{error:#}").contains("original trigger release failed"));
    }

    #[test]
    fn source_hold_deadline_and_join_failure_remain_contexts_of_observed_sql_failure() {
        let error = source_hold_outcomes(
            Some(Err(query_failure())),
            Ok(()),
            Err(anyhow::anyhow!("original remaining deadline expired")),
            Err(anyhow::anyhow!("original actor join failed")),
            Ok(()),
        )
        .unwrap_err();
        assert_original_sql_error(&error);
        let detail = format!("{error:#}");
        assert!(detail.contains("original remaining deadline expired"));
        assert!(detail.contains("original actor join failed"));
        // Successful SQL plus an infrastructure failure is never returned as
        // either an expected SQL refusal or a successful held refresh.
        assert!(
            source_hold_outcomes(
                Some(Ok(())),
                Ok(()),
                Err(anyhow::anyhow!("original receive failed")),
                Ok(()),
                Ok(()),
            )
            .is_err()
        );
    }
    #[test]
    fn pre_marker_failure_preserves_original_sql_code_name_and_type() {
        let producer = spawn_sql_actor(|| Err(query_failure()));
        producer.join().unwrap();
        let error = producer.observe_required_marker(|| Ok(false)).unwrap_err();
        assert_original_sql_error(&error);
    }

    #[test]
    fn pre_marker_connection_failure_is_published_before_any_sql() {
        let producer = spawn_sql_actor(|| {
            Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "original connect",
            ))
            .context("connect original refresh actor")
        });
        producer.join().unwrap();
        let error = producer.observe_required_marker(|| Ok(false)).unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ConnectionRefused
        );
    }

    #[test]
    fn successful_producer_without_required_marker_fails_instead_of_waiting() {
        let producer = spawn_sql_actor(|| Ok(()));
        producer.join().unwrap();
        assert!(producer.observe_required_marker(|| Ok(false)).is_err());
    }

    #[test]
    fn satisfied_marker_does_not_consume_successful_producer_result() {
        let producer = spawn_sql_actor(|| Ok(()));
        producer.join().unwrap();
        assert!(producer.observe_required_marker(|| Ok(true)).unwrap());
        producer.recv_timeout(Duration::ZERO).unwrap().unwrap();
    }

    #[test]
    fn satisfied_marker_keeps_later_post_crash_failure_assertion_owned() {
        let producer = spawn_sql_actor(|| Err(query_failure()));
        producer.join().unwrap();
        assert!(producer.observe_required_marker(|| Ok(true)).unwrap());
        let error = producer.recv_timeout(Duration::ZERO).unwrap().unwrap_err();
        assert_original_sql_error(&error);
    }

    #[test]
    fn in_flight_producer_waits_without_consuming_its_future_result() {
        let (release, held) = mpsc::sync_channel(1);
        let producer = spawn_sql_actor(move || {
            held.recv().context("release held original SQL actor")?;
            Ok(())
        });
        assert!(!producer.observe_required_marker(|| Ok(false)).unwrap());
        release.send(()).unwrap();
        producer.join().unwrap();
        assert!(producer.observe_required_marker(|| Ok(true)).unwrap());
        producer.recv_timeout(Duration::ZERO).unwrap().unwrap();
    }

    #[test]
    fn marker_published_during_producer_completion_is_not_missing() {
        let producer = spawn_sql_actor(|| Ok(()));
        producer.join().unwrap();
        let mut reads = 0;
        assert!(
            producer
                .observe_required_marker(|| {
                    reads += 1;
                    Ok(reads == 2)
                })
                .unwrap()
        );
        assert_eq!(reads, 2);
        producer.recv_timeout(Duration::ZERO).unwrap().unwrap();
    }

    #[test]
    fn closed_receiver_keeps_original_sql_error_in_producer_join() {
        let (release, held) = mpsc::sync_channel(1);
        let mut producer = spawn_sql_actor(move || {
            held.recv().context("release original producer")?;
            Err(query_failure())
        });
        let (replacement_sender, replacement_receiver) = mpsc::sync_channel(1);
        drop(replacement_sender);
        drop(std::mem::replace(
            &mut producer.result,
            replacement_receiver,
        ));
        release.send(()).unwrap();
        let error = producer.join().unwrap_err();
        assert_original_sql_error(&error);
    }

    #[test]
    fn finished_producer_with_empty_result_owner_does_not_wait_for_marker() {
        let (sender, receiver) = mpsc::sync_channel(1);
        // Keep a foreign sender alive so this is Empty, not Disconnected. The
        // owned producer has already exited without delivering its result.
        let actor = thread::spawn(|| Ok(()));
        while !actor.is_finished() {
            thread::yield_now();
        }
        let producer = JoinedSqlResult {
            result: receiver,
            actor: Mutex::new(Some(actor)),
            cancellation: Arc::new(Mutex::new(MvActorCancellation::default())),
        };
        let error = producer.observe_required_marker(|| Ok(false)).unwrap_err();
        assert!(format!("{error:#}").contains("exited without publishing its result"));
        assert!(producer.actor.lock().unwrap().is_none());
        drop(sender);
    }

    #[test]
    fn disconnected_producer_without_result_is_not_a_marker_wait() {
        let (sender, receiver) = mpsc::sync_channel(1);
        drop(sender);
        let producer = JoinedSqlResult {
            result: receiver,
            actor: Mutex::new(None),
            cancellation: Arc::new(Mutex::new(MvActorCancellation::default())),
        };
        assert!(producer.observe_required_marker(|| Ok(false)).is_err());
    }

    #[test]
    fn panicked_producer_is_reported_before_marker_deadline() {
        let producer = spawn_sql_actor(|| panic!("original SQL actor panic"));
        // Wait for the real thread to exit without consuming its join result.
        while !producer
            .actor
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .is_finished()
        {
            thread::yield_now();
        }
        let error = producer.observe_required_marker(|| Ok(false)).unwrap_err();
        assert!(format!("{error:#}").contains("original MV SQL actor panicked"));
    }
}

#[cfg(test)]
mod original_refresh_cancellation_owner_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct OriginalHttpPeer {
        port: u16,
        stop: Arc<AtomicBool>,
        deletes: Arc<AtomicUsize>,
        worker: Option<thread::JoinHandle<Result<()>>>,
    }
    impl OriginalHttpPeer {
        fn start() -> Self {
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let port = listener.local_addr().unwrap().port();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let deletes = Arc::new(AtomicUsize::new(0));
            let stopped = stop.clone();
            let observed = deletes.clone();
            let worker = thread::spawn(move || -> Result<()> {
                let deadline = Instant::now() + Duration::from_secs(5);
                while !stopped.load(Ordering::SeqCst) {
                    ensure!(
                        Instant::now() < deadline,
                        "original HTTP peer deadline expired"
                    );
                    let mut stream = match listener.accept() {
                        Ok((stream, _)) => stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1));
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    };
                    // The listener polls nonblocking; an accepted request reads with its timeout.
                    stream.set_nonblocking(false)?;
                    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
                    let method = read_original_request(&mut stream)?;
                    match method.as_str() {
                        "POST" => {
                            let body = serde_json::to_vec(&serde_json::json!({
                                "id":"original-refresh-owner",
                                "nextUri":format!("http://127.0.0.1:{port}/v1/statement/original-refresh-owner/0")
                            }))?;
                            write!(
                                stream,
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )?;
                            stream.write_all(&body)?;
                        }
                        // The original GET really loses its connection. The
                        // same peer remains available for its owner's DELETE.
                        "GET" => {}
                        "DELETE" => {
                            observed.fetch_add(1, Ordering::SeqCst);
                            stream.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")?;
                        }
                        other => bail!("unexpected original HTTP request method {other}"),
                    }
                }
                Ok(())
            });
            Self {
                port,
                stop,
                deletes,
                worker: Some(worker),
            }
        }
        fn finish(mut self) -> usize {
            self.stop.store(true, Ordering::SeqCst);
            self.worker.take().unwrap().join().unwrap().unwrap();
            self.deletes.load(Ordering::SeqCst)
        }
    }
    impl Drop for OriginalHttpPeer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            if let Some(worker) = self.worker.take() {
                worker.join().unwrap().unwrap();
            }
        }
    }
    fn read_original_request(stream: &mut TcpStream) -> Result<String> {
        let mut bytes = Vec::new();
        let mut byte = [0];
        while !bytes.ends_with(b"\r\n\r\n") {
            ensure!(
                bytes.len() < 4096,
                "original HTTP request headers exceed fixture cap"
            );
            stream.read_exact(&mut byte)?;
            bytes.push(byte[0]);
        }
        let headers = String::from_utf8(bytes)?;
        let length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>())
            })
            .transpose()?
            .unwrap_or(0);
        ensure!(
            length <= 4096,
            "original HTTP request body exceeds fixture cap"
        );
        stream.read_exact(&mut vec![0; length])?;
        Ok(headers
            .split_whitespace()
            .next()
            .context("original HTTP method missing")?
            .to_owned())
    }
    #[test]
    fn interrupted_refresh_leaves_cancellation_with_its_original_join_owner() {
        let peer = OriginalHttpPeer::start();
        let port = peer.port;
        let producer = spawn_cancellable_sql_actor(move |cancellation| {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut session = SqlSession::new("root", port, deadline)?;
            run_original_mv_statement(&mut session, "SELECT 1", deadline, &cancellation)
        });
        let original = producer
            .result
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let before_join = peer.deletes.load(Ordering::SeqCst);
        let joined = producer.join();
        drop(producer);
        let after_join = peer.finish();
        eprintln!(
            "original MV SQL actor, HTTP GET/DELETE peer and cancellation owner actually exited before custody assertions"
        );
        assert!(joined.is_ok(), "original Join cleanup failed: {joined:?}");
        let error = original.unwrap_err();
        assert!(error.chain().any(|cause| matches!(
            cause.downcast_ref::<StatementFailure>(),
            Some(StatementFailure::Transport(_))
        )));
        assert_eq!(
            before_join, 0,
            "the reader must return its original error before its Join owner chooses cleanup"
        );
        assert_eq!(
            after_join, 1,
            "a live original FE still requires its exact DELETE at Join"
        );
    }
}
