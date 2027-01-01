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

//! The filter of a partitioned join arrives after its probe scans have passed
//! some batches. The builds of two join Tasks are parked before they publish,
//! so their inputs fill and hold the scans back with most rows unread.
use super::*;
use novarocks_cluster_harness::RoleFile;
use novarocks_cluster_harness::RoleTarget;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_trino_client::StatementDetailView;

const HOLD: &str = QueryLifecycleFaultKind::MembershipHold.as_str();
const BUILD_ROWS: u64 = 230;
const FILES: u64 = 3;
const FILE_ROWS: u64 = 400_000;
const PROBE_ROWS: u64 = FILES * FILE_ROWS;
/// Every thousand probe rows carry the keys 0 to 999 once.
const MATCHES: i64 = (PROBE_ROWS / 1_000 * BUILD_ROWS) as i64;

/// Every payload is distinct, so the count needs the wide values themselves.
fn query() -> String {
    let RuntimeFilterTables {
        catalog, database, ..
    } = pruning_tables();
    format!(
        "SELECT count(DISTINCT p.payload) FROM {catalog}.{database}.late_probe p JOIN {catalog}.{database}.late_build b ON p.k = b.k WHERE b.flag = 'Y'"
    )
}

#[derive(Default)]
pub(super) struct LateFilter {
    intent: SqlIntentOwner,
}

impl Scenario for LateFilter {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "park the builds of the selected join while its probe scans are running",
            ));
        for path in [
            "tests/system-test-runner/src/scenarios/runtime_filter.rs",
            "tests/system-test-runner/src/scenarios/runtime_filter/membership_delivery.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn name(&self) -> &'static str {
        "runtime-filter/late-filter"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        // Each stage on the way to a parked join then holds about one batch per
        // driver: a full buffer refuses the next batch, never the current one.
        for key in [
            "sink.max-buffer-size",
            "exchange.max-buffer-size",
            "task.max-local-exchange-buffer-size",
        ] {
            launch
                .config_overlay
                .set(RoleTarget::AllBe, RoleFile::Config, key, "128kB");
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let spec = StatementSpec {
            sql: query(),
            faults: (0..REQUIRED_BACKENDS).map(|index| (index, HOLD)).collect(),
            observations: final_node_execution::observe_tasks(),
        };
        let plan = self
            .intent
            .freeze(vec![spec], &[], cluster_size, deadline)?;
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut control = connect_control(context, "connect late filter session")?;
        let (tables, _warehouse) = create_pruning_tables(context, &mut control)?;
        prepare(context, &mut control, &tables)?;
        verify(context, control, &self.intent.take(0)?)
    }
}

fn prepare(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    tables: &RuntimeFilterTables,
) -> Result<()> {
    let deadline = context.deadline();
    let db = format!("{}.{}", tables.catalog, tables.database);
    let mut statements = vec![
        format!("CREATE TABLE {db}.late_build (k INT, flag VARCHAR(8))"),
        format!("CREATE TABLE {db}.late_probe (k INT, payload VARCHAR)"),
        format!(
            "INSERT INTO {db}.late_build SELECT n, 'Y' FROM TABLE(sequence(1, {BUILD_ROWS})) t(n)"
        ),
    ];
    // The bounds of each file cover every build key, so no file is skipped.
    statements.extend((0..FILES).map(|file| {
        let first = file * FILE_ROWS;
        format!(
            "INSERT INTO {db}.late_probe SELECT n % 1000, lpad(CAST(n AS VARCHAR), 64, '0') FROM TABLE(sequence({first}, {})) t(n)",
            first + FILE_ROWS - 1
        )
    }));
    statements.push("SET SESSION enable_dynamic_filtering = false".into());
    for sql in statements {
        rf_execute(control, sql, deadline)?;
    }
    ensure!(
        integer_rows(rf_execute(control, query(), deadline)?)? == [MATCHES],
        "unexpected answer without filters"
    );
    configure_partitioned_runtime_filter(control, deadline)?;
    for sql in [
        // A partial aggregate below the join would shrink what the scans send.
        "SET SESSION novarocks_disable_optimizer_rules = 'AggregatePushdown'".into(),
        "SET SESSION enable_dynamic_filtering = true".into(),
        "SET SESSION task_concurrency = 1".into(),
        format!(
            "SET SESSION {}.dynamic_filtering_wait_timeout = '100ms'",
            tables.catalog
        ),
    ] {
        rf_execute(control, sql, deadline)?;
    }
    let explain = format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {}",
        query()
    );
    let plan = text_rows(rf_execute(control, explain, deadline)?)?.join("\n");
    ensure!(
        plan.contains("HASH JOIN (PARTITIONED") && plan.contains("consumer binding"),
        "missing controlled join: {plan}"
    );
    Ok(())
}

fn verify(
    context: &mut ScenarioContext,
    client: SqlSession,
    selected: &SelectedStatement,
) -> Result<()> {
    let deadline = context.deadline();
    let baseline = resource_snapshot(context)?;
    let (pending, observation) = arm_selected(context, &client, selected, &selected.sql)?;
    let detail = pending
        .submission_observation()
        .detail
        .cloned()
        .context("the query detail link")?;
    let window = NativeFaultWindow::new(
        HOLD,
        &selected.token,
        0..REQUIRED_BACKENDS,
        Requirement::Hit,
    );
    let phase = (|| {
        let (ready, done, actor) =
            start_runtime_filter_query(client, pending, deadline, integer_rows)?;
        let mut parked = true;
        let phase = (|| {
            ready.recv_timeout(context.remaining("receive the late filter query id")?)?;
            let producers = until(context, &done, |context| {
                let found = membership_delivery::held(context, selected, HOLD)?;
                Ok((found.len() == 2).then_some(found))
            })?;
            // More input than the build holds means that probe rows went by.
            let passed = until(context, &done, |_| {
                let body = detail
                    .get(StatementDetailView::Pruned, deadline)
                    .map_err(|error| anyhow::anyhow!("read the query details: {error:?}"))?;
                let body: serde_json::Value = serde_json::from_slice(&body)?;
                let rows = body["queryStats"]["processedInputPositions"].as_u64();
                Ok(rows.filter(|rows| *rows > BUILD_ROWS))
            })?;
            let handoffs = window.finish(context.handle())?;
            context.action(format!(
                "{passed} rows were read while {producers:?} had not published"
            ));
            release(context, selected)?;
            parked = false;
            let rows =
                done.recv_timeout(context.remaining("complete the late filter query")?)??;
            ensure!(
                rows == [MATCHES],
                "a late filter changed the answer: {rows:?}"
            );
            Ok((producers, handoffs))
        })();
        let cleanup = if parked {
            release(context, selected)
        } else {
            Ok(())
        };
        let (producers, handoffs) = settle_query(actor, &done, merge_cleanup(phase, cleanup))?;
        let snapshot = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            snapshot.execution_id.as_deref() == Some(producers[0].execution.as_str()),
            "another execution was observed: {snapshot:?}"
        );
        context
            .handle()
            .verify_statement_execution(&observation, &handoffs, deadline)?;
        let (participants, _) = available_rollup(&snapshot)?;
        assert_complete_nonduplicated_rollup(participants)?;
        let applied = participants
            .iter()
            .filter_map(available_details)
            .flat_map(|details| &details.consumers)
            .filter(|consumer| {
                consumer.channel_id == producers[0].channel
                    && consumer.latest_applied_logical_version.is_some()
            })
            .collect::<Vec<_>>();
        let total =
            |rows: fn(&novarocks_cluster_harness::RuntimeFilterConsumerTerminalDetail) -> u64| {
                applied.iter().map(|consumer| rows(consumer)).sum::<u64>()
            };
        let (input, output) = (
            total(|consumer| consumer.input_rows),
            total(|consumer| consumer.output_rows),
        );
        ensure!(
            0 < output && output < input && input < PROBE_ROWS,
            "the filter saw {input} of {PROBE_ROWS} rows and kept {output}: {applied:?}"
        );
        context.action(format!(
            "{} rows passed before the filter, which then kept {output} of {input}",
            PROBE_ROWS - input
        ));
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

/// Looks again until the running query shows the expected fact.
fn until<T>(
    context: &mut ScenarioContext,
    done: &mpsc::Receiver<Result<Vec<i64>>>,
    mut look: impl FnMut(&mut ScenarioContext) -> Result<Option<T>>,
) -> Result<T> {
    loop {
        if let Some(found) = look(context)? {
            return Ok(found);
        }
        match done.try_recv() {
            Err(mpsc::TryRecvError::Empty) => {}
            ended => bail!("the query ended too early: {ended:?}"),
        }
        context.remaining("observe the running query")?;
        thread::sleep(RESOURCE_POLL_INTERVAL);
    }
}

fn release(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<()> {
    // One backend that cannot be released must not keep the others parked.
    let mut result = Ok(());
    for index in 0..REQUIRED_BACKENDS {
        let released =
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, HOLD, &selected.token);
        result = merge_cleanup(result, released);
    }
    result
}
