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

//! Public procedures run through a real Coordinator. The independent reader
//! opens the original REST and object storage endpoints outside both request relays.
mod failures;
mod files;
mod publication;

use super::physical_table::TableReader;
use super::private_aggregate::{RESULT, publication_points, state_binding, state_window, summary};
use super::*;
use crate::scenarios::mv_uea7_documents::{commit_updates, wire};
use novarocks_cluster_harness::publication_catalog::CatalogRequestEvent;
use novarocks_cluster_harness::s3_write_fault::S3Operation;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const CATALOG: &str = MvExternallyTriggeredRefresh::CATALOG;
const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv";
const OPTIMIZE: &str = "ALTER MATERIALIZED VIEW aggregate_orders_mv EXECUTE optimize";
const MANIFESTS: &str = "ALTER MATERIALIZED VIEW aggregate_orders_mv EXECUTE optimize_manifests";
const EXPIRE: &str = "ALTER MATERIALIZED VIEW aggregate_orders_mv EXECUTE expire_snapshots(retention_threshold => '0s',retain_last => 1)";
const CLEAN: &str = "ALTER MATERIALIZED VIEW aggregate_orders_mv EXECUTE remove_orphan_files(retention_threshold => '0s')";
const CREATE: &str = "CREATE MATERIALIZED VIEW aggregate_orders_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM aggregate_orders GROUP BY region";

#[derive(Clone, Copy)]
enum Case {
    Publication,
    Files,
    Failures,
}

struct ManualMaintenance {
    case: Case,
    fixture: Mutex<Option<(ManagedMvRestFixture, TwoStagePublicationProxy, S3WriteFault)>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [Case::Publication, Case::Files, Case::Failures]
        .into_iter()
        .map(|case| {
            Box::new(ManualMaintenance {
                case,
                fixture: Mutex::new(None),
            }) as Box<dyn Scenario>
        })
        .collect()
}

impl Scenario for ManualMaintenance {
    fn name(&self) -> &'static str {
        match self.case {
            Case::Publication => "mv/manual-maintenance",
            Case::Files => "mv/manual-maintenance-files",
            Case::Failures => "mv/manual-maintenance-failures",
        }
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "mv.storage",
            secondary: &["mv.refresh", "mv.recovery", "iceberg.rest"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let leaf = match self.case {
            Case::Publication => "publication",
            Case::Files => "files",
            Case::Failures => "failures",
        };
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateAggregateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::DuringExecution(
                "Trace REST requests and physical reads independently of procedure metrics",
            ));
        declaration.owned_inputs.push(OwnedInput {
            path: format!(
                "tests/system-test-runner/src/scenarios/mv_recovery/manual_maintenance/{leaf}.rs"
            ),
            kind: InputKind::Member,
        });
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let fixture = ManagedMvRestFixture::start_with_selected_storage(root, deadline)?;
        let catalog =
            TwoStagePublicationProxy::start(fixture.rest_uri(), root, "manual-maintenance")?;
        let objects = fixture.object_proxy()?;
        let launch = fixture.static_launch_with_properties(
            &root.join("catalog-snapshot"),
            CATALOG,
            catalog.entry.uri(),
            objects.endpoint(),
            std::collections::BTreeMap::from([(
                "iceberg.incremental-refresh-enabled".into(),
                "true".into(),
            )])
            .into_iter()
            .chain(source_read_properties())
            .collect(),
        )?;
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manual maintenance fixture lock poisoned"))? =
            Some((fixture, catalog, objects));
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let shared = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manual maintenance fixture lock poisoned"))?;
        let (fixture, catalog, objects) = shared
            .as_ref()
            .context("manual maintenance fixture is absent")?;
        let proxy = catalog.entry.control()?;
        let mut conn = connect(context)?;
        require_preconfigured_catalog(&mut conn, CATALOG, context.deadline())?;
        conn.execute(format!("CREATE SCHEMA {CATALOG}.ns"))?;
        select_catalog_and_database(context, &mut conn, CATALOG)?;
        let check = (|| {
            if matches!(self.case, Case::Failures) {
                failures::create_receipts(
                    context,
                    &mut conn,
                    fixture,
                    &proxy,
                    &catalog.forwarding.control()?,
                )?;
            }
            let tables = seed(context, &mut conn, fixture, &proxy, objects)?;
            match self.case {
                Case::Publication => {
                    publication::run(context, conn, fixture, &proxy, objects, &tables)
                }
                Case::Files => files::run(context, &mut conn, fixture, &proxy, objects, &tables),
                Case::Failures => {
                    failures::run(context, &mut conn, fixture, &proxy, objects, &tables)
                }
            }
        })();
        control_plan::with_cleanup(check, save(context, "objects", &json!(objects.events())))
    }

    fn teardown(&self) -> Result<()> {
        if let Some((mut fixture, mut catalog, mut objects)) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("manual maintenance fixture lock poisoned"))?
            .take()
        {
            let closed =
                control_plan::with_cleanup(catalog.shutdown(), objects.shutdown().map(|_| ()));
            control_plan::with_cleanup(closed, fixture.shutdown())
        } else {
            Ok(())
        }
    }
}

fn save(context: &ScenarioContext, label: &str, value: &Value) -> Result<()> {
    fs::write(
        context.scenario_root().join(format!("manual-{label}.json")),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

fn view_metadata(context: &ScenarioContext, rest: &str, name: &str) -> Result<Value> {
    let response: Value = Client::builder()
        .no_proxy()
        .timeout(context.remaining("read V through the private catalog")?)
        .build()?
        .get(format!(
            "{}/v1/namespaces/ns/views/{name}",
            rest.trim_end_matches('/')
        ))
        .send()?
        .error_for_status()?
        .json()?;
    response
        .get("metadata")
        .cloned()
        .context("missing view metadata")
}

/// The stage publication and the UUID binding must each have one receipt at
/// REST, even when the SQL client reached success through readback.
pub(super) fn require_bound_create(
    context: &ScenarioContext,
    rest: &str,
    proxy: &FixtureControl,
    name: &str,
    storage: &str,
    created: &Value,
) -> Result<()> {
    let view = view_metadata(context, rest, name)?;
    let uuid = uuid::Uuid::parse_str(view["view-uuid"].as_str().context("missing view UUID")?)?;
    let graph = wire::Graph::from_metadata(created)?;
    let root = graph.roots.get(wire::ROOT).context("missing B root")?;
    let anchor = wire::binding_view_anchor(&graph.versions[root].bytes()?)?;
    ensure!(
        graph.current.is_none()
            && graph.snapshots.is_empty()
            && created["refs"]["main"].is_null()
            && graph.binding == *root
            && anchor.view_uuid == Some(*uuid.as_bytes())
            && anchor.reset_operation_id.is_none(),
        "CREATE must bind the original view UUID without a snapshot or P"
    );
    let interpretation = graph.versions[&graph.interpretation].bytes()?;
    let target = &interpretation[protobuf_bytes_field(&interpretation, 9)?];
    let storage_id = &target[protobuf_bytes_field(target, 1)?];
    ensure!(
        storage_id
            == created["table-uuid"]
                .as_str()
                .context("S lacks its UUID")?
                .as_bytes(),
        "L binds a different S"
    );
    let counts = proxy.mutation_counts("ns", storage);
    ensure!(
        counts.table_commit_forwarded == 2
            && counts.table_commit_succeeded == 2
            && counts.table_commit_pending == 0,
        "expected only staged publication and UUID binding for {storage}: {counts:?}"
    );
    save(
        context,
        &format!("bound-{name}"),
        &json!({"view":view,"storage":created,"binding":root,"interpretation":graph.interpretation}),
    )
}

struct Tables {
    result: String,
    state: String,
    cold_files: BTreeSet<String>,
}

impl Tables {
    fn load(&self, context: &ScenarioContext, rest: &str) -> Result<[Value; 2]> {
        Ok([
            load_metadata(context, rest, "ns", &self.result)?,
            load_metadata(context, rest, "ns", &self.state)?,
        ])
    }

    fn names(&self) -> [&str; 2] {
        [&self.result, &self.state]
    }

    fn counts(&self, proxy: &FixtureControl) -> [MutationCounts; 2] {
        self.names().map(|name| proxy.mutation_counts("ns", name))
    }
}

/// Leave the cold source file separate so a full scan cannot masquerade as a
/// W10 to W11 delta. Separate refreshes append independent live groups to S/T.
fn seed(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<Tables> {
    let rest = fixture.rest_uri();
    let (_, cold_files) = private_aggregate::seed_history(
        context,
        conn,
        rest,
        objects,
        private_aggregate_concurrent::rewrite_oracle::COMPACTION_COLD_KEY,
    )?;
    conn.execute(CREATE)?;
    let result = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let created = load_metadata(context, rest, "ns", &result)?;
    require_bound_create(context, rest, proxy, RESULT, &result, &created)?;
    let (state, state_uuid) = state_binding(&created)?;
    let tables = Tables {
        result,
        state,
        cold_files,
    };
    let before = tables.load(context, rest)?;
    ensure!(before[1]["table-uuid"] == state_uuid);
    let view = view_metadata(context, rest, RESULT)?;
    let counts = tables.counts(proxy);
    require_metrics(
        &conn.execute(OPTIMIZE)?,
        &[
            ("rewritten_data_files_count", 0),
            ("removed_delete_files_count", 0),
            ("added_data_files_count", 0),
        ],
    )?;
    require_metrics(&conn.execute(MANIFESTS)?, &[])?;
    conn.execute(format!(
        "SET SESSION {CATALOG}.remove_orphan_files_min_retention = '0s'"
    ))?;
    conn.execute(format!(
        "SET SESSION {CATALOG}.expire_snapshots_min_retention = '0s'"
    ))?;
    let offset = objects.events().len();
    require_metrics(&conn.execute(CLEAN)?, &[])?;
    ensure!(
        objects.events()[offset..]
            .iter()
            .all(|event| !enumeration_or_delete(event)),
        "empty storage was scanned before the first refresh"
    );
    ensure!(
        tables.counts(proxy) == counts
            && tables.load(context, rest)? == before
            && view_metadata(context, rest, RESULT)? == view,
        "pre-refresh maintenance changed the lake"
    );
    conn.execute(REFRESH)?;
    conn.execute("INSERT INTO aggregate_orders VALUES ('east',10),('east',20),('west',7)")?;
    conn.execute(REFRESH)?;
    let published = tables.load(context, rest)?;
    for (table, metadata) in tables.names().into_iter().zip(&published) {
        let reader = TableReader::new(fixture).open(context, "ns", table)?;
        let head = window_snapshot(metadata)?;
        ensure!(
            reader.files(head)?.len() >= 2 && reader.manifests(head)?.len() >= 2,
            "{table} has no small-file and manifest merge candidates"
        );
    }
    save(
        context,
        "seed",
        &json!({"view":view,"tables":published,"source":load_metadata(context,rest,"ns","aggregate_orders")?}),
    )?;
    Ok(tables)
}

pub(super) fn require_metrics(result: &StatementResult, expected: &[(&str, i64)]) -> Result<()> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 2
            && result.update_type.as_deref() == Some("ALTER MATERIALIZED VIEW EXECUTE")
            && result.update_count.is_none()
            && result.pages >= 2,
        "invalid procedure completion: {result:?}"
    );
    for (column, (name, ty)) in result
        .columns
        .iter()
        .zip([("metric_name", "varchar"), ("metric_value", "bigint")])
    {
        ensure!(
            column.name == name && column.type_signature.raw_type == ty,
            "wrong metric column: {column:?}"
        );
    }
    ensure!(
        result.rows.len() == expected.len(),
        "unexpected metric rows: {result:?}"
    );
    for (row, &(name, value)) in result.rows.iter().zip(expected) {
        ensure!(
            matches!(row.as_slice(),[TrinoValue::Text(actual),TrinoValue::Integer(n)] if actual==name && *n==value),
            "expected {name}={value}, got {row:?}"
        );
    }
    Ok(())
}

fn enumeration_or_delete(event: &novarocks_cluster_harness::s3_write_fault::S3WriteEvent) -> bool {
    event.operation == S3Operation::Delete
        || (event.operation == S3Operation::Get
            && !event.object_path.trim_matches('/').contains('/'))
}

pub(super) fn reopen(
    context: &mut ScenarioContext,
    catalog: &str,
    action: &str,
) -> Result<SqlSession> {
    context.handle().begin_fe_drain()?;
    let deadline = context.deadline();
    context.handle().wait_fe_exit_until(deadline)?;
    restart_coordinator(context, action)?;
    let mut conn = connect(context)?;
    select_catalog_and_database(context, &mut conn, catalog)?;
    Ok(conn)
}
