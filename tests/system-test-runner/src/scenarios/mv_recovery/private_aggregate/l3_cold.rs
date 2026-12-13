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

//! L3 cold continuation at the same source endpoint on either side of a T commit.

use super::*;
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::mv_uea7_documents::wire::{Record, ViewBindingAnchor, unhex};
use std::collections::BTreeSet;

const SOURCE: &str = "system_mv_external.ns.aggregate_orders";
const VIEW: &str = "system_mv_external.ns.aggregate_orders_mv";
const BODY: &str = "SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders GROUP BY region";
const ENTERED: &str = "aggregate-state-committed";
const HOLD: &str = "l3-reset-new-t6";

#[derive(Default)]
pub(in crate::scenarios::mv_recovery) struct AggregateResetColdRecovery {
    fixture: Mutex<Option<(ManagedMvRestFixture, TwoStagePublicationProxy, S3WriteFault)>>,
}

impl Scenario for AggregateResetColdRecovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.aggregate")
    }

    fn name(&self) -> &'static str {
        "mv/aggregate-reset-cold-continuation"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_heavy(crate::scenarios::declarations::PROVIDER_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the aggregate reset and cold continuation phases",
            ))
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_unbound(root, deadline)?;
        let proxy = TwoStagePublicationProxy::start(rest.rest_uri(), root, "l3-cold-a")?;
        let objects = S3WriteFault::start(rest.object_store_endpoint(), Duration::from_secs(30))?;
        let mut launch = rest.static_launch_with_s3(
            &root.join("l3-catalog-snapshot"),
            MvExternallyTriggeredRefresh::CATALOG,
            proxy.entry.uri(),
            objects.endpoint(),
        )?;
        disable_aggregate_observation_caches(&mut launch);
        *self.fixture.lock().unwrap() = Some((rest, proxy, objects));
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let directory = hold_directory(root, HOLD);
        fs::create_dir_all(&directory)?;
        let grant = control_plan::recovery(
            "l3-confirm-t6-before-s",
            MvExternallyTriggeredRefresh::CATALOG,
            "ns",
            RESULT,
            ENTERED,
            HOLD,
            &directory,
        )?;
        control_plan::plan(
            cluster_size,
            deadline,
            vec![
                FeLaunchIntent::Ordinary,
                FeLaunchIntent::MvActions(vec![grant]),
            ],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let fixture = self.fixture.lock().unwrap();
        let (lake, catalog, objects) = fixture.as_ref().context("missing original L3 fixture")?;
        let proxy = catalog.entry.control()?;
        let rest = lake.rest_uri();
        let mut conn = connect(context)?;
        execute(
            context,
            &mut conn,
            "create L3 schema",
            "CREATE SCHEMA system_mv_external.ns",
        )?;
        execute(
            context,
            &mut conn,
            "create L3 source",
            &format!(
                "CREATE TABLE {SOURCE} (region VARCHAR, amount BIGINT) WITH (format_version=3)"
            ),
        )?;
        let seed_start = objects.events().len();
        execute(
            context,
            &mut conn,
            "write the shared fixed source endpoint",
            &format!("INSERT INTO {SOURCE} VALUES ('east', 10), ('east', 20), ('west', 7)"),
        )?;
        let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
        let source_files = written_files(&objects.events()[seed_start..], &source)?;
        ensure!(
            !source_files.is_empty(),
            "no source data was observed at S3"
        );
        // Both subjects use the same source table UUID and current snapshot. The
        // public name is recycled only after the first isolated subject is gone.
        let first = run_arm(
            context,
            (lake, &proxy, objects),
            &source,
            &source_files,
            conn,
            Arm::OldT5,
        )?;
        restart_coordinator(
            context,
            "launch the separate original A with the single T6 hold",
        )?;
        let conn = connect(context)?;
        let second = run_arm(
            context,
            (lake, &proxy, objects),
            &source,
            &source_files,
            conn,
            Arm::NewT6,
        )?;
        ensure!(
            first.0 != second.0 && first.1 != second.1 && first.2 != second.2,
            "L3 arms reused an original V/S/T identity"
        );
        fs::write(
            context.scenario_root().join("l3-source-and-arms.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "source": source, "source_files": source_files, "old_t5": first, "new_t6": second,
            }))?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some((mut rest, mut catalog, mut objects)) = self.fixture.lock().unwrap().take() {
            let close =
                control_plan::with_cleanup(catalog.shutdown(), objects.shutdown().map(|_| ()));
            control_plan::with_cleanup(close, rest.shutdown())?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Arm {
    OldT5,
    NewT6,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Self::OldT5 => "old-t5",
            Self::NewT6 => "new-t6",
        }
    }
}

struct Checkpoint {
    view: Value,
    s: Value,
    t: Value,
}

fn capture(
    context: &ScenarioContext,
    rest: &str,
    storage: &str,
    state: &str,
) -> Result<Checkpoint> {
    let url = format!(
        "{}/v1/namespaces/ns/views/{RESULT}",
        rest.trim_end_matches('/')
    );
    let response: Value = Client::builder()
        .no_proxy()
        .timeout(context.remaining("load original L3 V")?)
        .build()?
        .get(url)
        .send()?
        .error_for_status()?
        .json()?;
    let view = response
        .get("metadata")
        .context("L3 V lacks metadata")?
        .clone();
    ensure!(current_mv_storage_name(context, rest, "ns", RESULT)? == storage);
    let s = load_metadata(context, rest, "ns", storage)?;
    let t = load_metadata(context, rest, "ns", state)?;
    ensure!(state_binding(&s)? == (state.to_owned(), uuid_of(&t)?));
    Ok(Checkpoint { view, s, t })
}

fn uuid_of(metadata: &Value) -> Result<String> {
    Ok(metadata["table-uuid"]
        .as_str()
        .context("missing original table UUID")?
        .to_owned())
}

fn view_uuid(checkpoint: &Checkpoint) -> Result<[u8; 16]> {
    let value = checkpoint.view["view-uuid"]
        .as_str()
        .context("V lacks UUID")?;
    Ok(*uuid::Uuid::parse_str(value)?.as_bytes())
}

fn binding(s: &Value, id: &str) -> Result<(Version, ViewBindingAnchor)> {
    let b: Version = serde_json::from_str(
        s["properties"][format!("novarocks.doc.v2.rev.{id}")]
            .as_str()
            .context("S lacks the exact B envelope")?,
    )?;
    ensure!(
        b.id == id
            && b.identity()? == id
            && b.owner == "novarocks.mv"
            && b.name == "binding"
            && b.format.version == 5
    );
    let anchor = binding_view_anchor(&b.bytes()?)?;
    Ok((b, anchor))
}

fn root(s: &Value) -> Result<(Version, ViewBindingAnchor)> {
    binding(
        s,
        s["properties"][ROOT]
            .as_str()
            .context("S lacks the current B root")?,
    )
}

fn layout(b: &Version) -> Result<&str> {
    let mut links = b.refs.iter().filter(|link| link.rel == "aggregate-layout");
    let link = links.next().context("B lacks its T layout reference")?;
    ensure!(links.next().is_none(), "B repeats its T layout reference");
    Ok(&link.id)
}

fn snapshots(meta: &Value) -> Result<&[Value]> {
    meta["snapshots"]
        .as_array()
        .map(Vec::as_slice)
        .context("Iceberg snapshot history is absent")
}

fn snapshot(meta: &Value, id: i64) -> Result<&Value> {
    snapshots(meta)?
        .iter()
        .find(|value| value["snapshot-id"].as_i64() == Some(id))
        .context("exact snapshot is absent")
}

fn new_snapshots<'a>(before: &Value, after: &'a Value) -> Result<Vec<&'a Value>> {
    let prior: BTreeSet<_> = snapshots(before)?
        .iter()
        .map(|v| v["snapshot-id"].as_i64().context("missing snapshot id"))
        .collect::<Result<_>>()?;
    let mut added = Vec::new();
    for value in snapshots(after)? {
        if !prior.contains(
            &value["snapshot-id"]
                .as_i64()
                .context("missing new snapshot id")?,
        ) {
            added.push(value);
        }
    }
    Ok(added)
}

fn state_binding_revision(t: &Value, id: i64) -> Result<String> {
    let Record { payload, .. } = record(state_record_frame(t, id)?)?;
    let fields = proto_fields(&payload)?;
    let (_, revision) = fields
        .iter()
        .find(|(tag, _)| *tag == 5)
        .context("T record lacks binding revision")?;
    ensure!(revision.len() == 32);
    Ok(revision.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn require_complete_t(
    checkpoint: &Checkpoint,
    old_t: &Value,
    new_anchor: ViewBindingAnchor,
    b: &Version,
    source: &Value,
) -> Result<i64> {
    let t = window_snapshot(&checkpoint.t)?;
    let before = window_snapshot(old_t)?;
    let added = new_snapshots(old_t, &checkpoint.t)?;
    let [single] = added.as_slice() else {
        bail!("new generation must write exactly one T snapshot");
    };
    ensure!(
        *single == snapshot(&checkpoint.t, t)?
            && single["parent-snapshot-id"].as_i64() == Some(before)
    );
    ensure!(
        uuid_of(&checkpoint.t)? == uuid_of(old_t)? && checkpoint.t["location"] == old_t["location"]
    );
    ensure!(
        schema_names(&checkpoint.t)? == schema_names(old_t)?
            && checkpoint.t["partition-specs"] == old_t["partition-specs"],
        "same-definition reset changed physical T layout"
    );
    let state = aggregate_state_evidence(
        state_record_frame(&checkpoint.t, t)?,
        &[(0, uuid_of(source)?.as_bytes())],
    )?;
    ensure!(state.update == 2 && state.from.is_none() && state.to == [window_snapshot(source)?]);
    ensure!(
        state.reset_operation_id == new_anchor.reset_operation_id
            && Some(i64::from(state.view_version_id))
                == checkpoint.view["current-version-id"].as_i64(),
        "T does not belong to the new binding generation and current V"
    );
    ensure!(
        summary(&checkpoint.t, t)?.get("refresh-state").is_none(),
        "private T must not carry a public refresh-state"
    );
    let wire = record(state_record_frame(&checkpoint.t, t)?)?;
    ensure!(wire.binding.as_deref() == Some(layout(b)?));
    ensure!(
        summary(&checkpoint.t, t)?["total-data-files"]
            .as_str()
            .context("T lacks total data count")?
            .parse::<u64>()?
            > 0,
        "T has no complete data"
    );
    Ok(t)
}

fn run_arm(
    context: &mut ScenarioContext,
    original: (&ManagedMvRestFixture, &FixtureControl, &S3WriteFault),
    source: &Value,
    source_files: &BTreeSet<String>,
    mut conn: SqlSession,
    arm: Arm,
) -> Result<([u8; 16], String, String)> {
    let (lake, proxy, original_objects) = original;
    let rest = lake.rest_uri();
    let (t_name, t_uuid) = create_result(context, &mut conn, rest)?;
    execute(
        context,
        &mut conn,
        "publish the prior generation's T5 and S",
        REFRESH,
    )?;
    let s_name = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let before = capture(context, rest, &s_name, &t_name)?;
    let source_snapshot = window_snapshot(source)?;
    let old_t = window_snapshot(&before.t)?;
    let old_s = window_snapshot(&before.s)?;
    ensure!(publication_points(summary(&before.s, old_s)?)? == (old_t, source_snapshot));
    let (prior_b, prior_anchor) = root(&before.s)?;
    let prior_t = aggregate_state_evidence(
        state_record_frame(&before.t, old_t)?,
        &[(0, uuid_of(source)?.as_bytes())],
    )?;
    ensure!(prior_t.update == 2 && prior_t.to == [source_snapshot]);
    ensure!(
        prior_t.reset_operation_id == prior_anchor.reset_operation_id
            && Some(i64::from(prior_t.view_version_id))
                == before.view["current-version-id"].as_i64()
    );
    let before_t_commits = proxy.mutation_counts("ns", &t_name);
    execute(
        context,
        &mut conn,
        "reset with the exact same definition and properties",
        &format!("CREATE OR REPLACE MATERIALIZED VIEW {VIEW} AS {BODY}"),
    )?;
    let reset = capture(context, rest, &s_name, &t_name)?;
    let reset_s = window_snapshot(&reset.s)?;
    let (reset_b, anchor) = root(&reset.s)?;
    ensure!(
        view_uuid(&reset)? == view_uuid(&before)? && anchor.view_uuid == Some(view_uuid(&reset)?)
    );
    ensure!(
        uuid_of(&reset.s)? == uuid_of(&before.s)? && reset.s["location"] == before.s["location"]
    );
    ensure!(
        layout(&reset_b)? == layout(&prior_b)?,
        "same-definition reset changed the aggregate state layout"
    );
    ensure!(
        anchor.reset_operation_id.is_some()
            && anchor.reset_operation_id != prior_anchor.reset_operation_id
            && reset_b.id != prior_b.id
    );
    ensure!(reset_s != old_s && summary(&reset.s, reset_s)?[RECORD].is_null());
    ensure!(
        reset.t == before.t && before_t_commits == proxy.mutation_counts("ns", &t_name),
        "OR REPLACE changed T"
    );
    ensure!(
        source == &load_metadata(context, rest, "ns", "aggregate_orders")?,
        "source changed before the cold handoff"
    );
    let before_s_commits = proxy.mutation_counts("ns", &s_name);
    let a_request_offset = proxy.request_observations()?.len();
    let a_object_offset = original_objects.events().len();
    let held = match arm {
        Arm::OldT5 => None,
        Arm::NewT6 => Some(hold_original_refresh(context, HOLD, ENTERED)?),
    };
    let stopped = capture(context, rest, &s_name, &t_name)?;
    ensure!(stopped.s == reset.s && before_s_commits == proxy.mutation_counts("ns", &s_name));
    let existing_t = match arm {
        Arm::OldT5 => {
            ensure!(stopped.t == before.t);
            old_t
        }
        Arm::NewT6 => {
            require_content_commit_count(
                before_t_commits,
                proxy.mutation_counts("ns", &t_name),
                1,
            )?;
            require_complete_t(&stopped, &before.t, anchor, &reset_b, source)?
        }
    };
    drop(conn);
    context.handle().kill_fe()?;
    if let Some((trigger, original)) = held {
        expect_refresh_failure_after_fe_exit(
            context,
            original,
            "join original A at the confirmed T6 hold",
        )?;
        trigger.remove()?;
    }
    let after_a = capture(context, rest, &s_name, &t_name)?;
    ensure!(
        after_a.s == reset.s
            && after_a.t == stopped.t
            && before_s_commits == proxy.mutation_counts("ns", &s_name)
    );
    let a_requests = proxy.request_observations()?;
    let a_objects = original_objects.events();
    let a_io = &a_objects[a_object_offset..];
    if matches!(arm, Arm::NewT6) {
        ensure!(
            data_requests(a_io, source, S3Operation::Get)?
                .iter()
                .map(|p| (*p).to_owned())
                .collect::<BTreeSet<_>>()
                == *source_files
        );
        ensure!(
            !written_files(a_io, &stopped.t)?.is_empty(),
            "confirmed T6 submitted no actual T data write"
        );
    }
    let offline_a_store = context.handle().stopped_fe_state_store_files()?;
    fs::write(
        context
            .scenario_root()
            .join(format!("l3-{}-a.json", arm.name())),
        serde_json::to_vec_pretty(&serde_json::json!({
            "before_v":before.view,"before_s":before.s,"before_t":before.t,"reset_v":reset.view,"reset_s":reset.s,"reset_t":reset.t,
            "stopped_s":stopped.s,"stopped_t":stopped.t,"a_exit_s":after_a.s,"a_exit_t":after_a.t,
            "a_store_before_offline_clear":offline_a_store,"a_catalog_after_hold_arm":&a_requests[a_request_offset..],
            "a_object_after_hold_arm":a_io,"a_current_t":existing_t,"reset_operation_id":anchor.reset_operation_id,
        }))?,
    )?;
    with_successor(
        context,
        lake,
        arm.name(),
        true,
        None,
        |context, peer, conn, cold_proxy, objects| {
            ensure!(peer.be_count() == 3);
            let erased = context.handle().stopped_fe_state_store_files()?;
            ensure!(
                erased.main_bytes.is_none()
                    && erased.wal_bytes.is_none()
                    && erased.shared_memory_bytes.is_none()
            );
            let s_commits = cold_proxy.mutation_counts("ns", &s_name);
            let t_commits = cold_proxy.mutation_counts("ns", &t_name);
            let request_offset = cold_proxy.request_observations()?.len();
            let io_offset = objects.events().len();
            let terminal = query(
                context,
                conn,
                REFRESH,
                "cold B's first business statement is an ordinary REFRESH",
            )?;
            let io = objects.events();
            let request_trace = cold_proxy.request_observations()?;
            let refresh_io = &io[io_offset..];
            let refresh_catalog = &request_trace[request_offset..];
            let final_s = capture(context, rest, &s_name, &t_name)?;
            ensure!(&load_metadata(context, rest, "ns", "aggregate_orders")? == source);
            let source_prefix = data_path(source)?;
            let attempts = refresh_io
                .iter()
                .filter(|event| {
                    event.operation == S3Operation::Get
                        && event.object_path.starts_with(&source_prefix)
                })
                .count();
            let strategy;
            let expected_t = match arm {
                Arm::OldT5 => {
                    strategy = require_strategy(peer, "FullReplace")?;
                    ensure!(
                        data_requests(refresh_io, source, S3Operation::Get)?
                            .iter()
                            .map(|p| (*p).to_owned())
                            .collect::<BTreeSet<_>>()
                            == *source_files
                    );
                    ensure!(attempts > 0);
                    require_content_commit_count(
                        t_commits,
                        cold_proxy.mutation_counts("ns", &t_name),
                        1,
                    )?;
                    require_complete_t(&final_s, &before.t, anchor, &reset_b, source)?
                }
                Arm::NewT6 => {
                    strategy = require_strategy(peer, "StateContinuation")?;
                    ensure!(
                        attempts == 0
                            && final_s.t == stopped.t
                            && t_commits == cold_proxy.mutation_counts("ns", &t_name)
                    );
                    ensure!(
                        !data_requests(refresh_io, &stopped.t, S3Operation::Get)?.is_empty(),
                        "B did not really consume T6"
                    );
                    existing_t
                }
            };
            let published_s = window_snapshot(&final_s.s)?;
            let publication = summary(&final_s.s, published_s)?;
            ensure!(publication_points(publication)? == (expected_t, source_snapshot));
            ensure!(
                new_snapshots(&reset.s, &final_s.s)?
                    .iter()
                    .filter(|snap| snap["summary"][RECORD].is_string())
                    .count()
                    == 1
            );
            require_content_commit_count(s_commits, cold_proxy.mutation_counts("ns", &s_name), 1)?;
            let p = record(
                publication[RECORD]
                    .as_str()
                    .context("B did not provide a current P")?,
            )?;
            let p_binding = p.binding.as_deref().context("P lacks an exact B")?;
            let (p_b, p_anchor) = binding(&final_s.s, p_binding)?;
            let (t_b, t_anchor) =
                binding(&final_s.s, &state_binding_revision(&final_s.t, expected_t)?)?;
            ensure!(
                p_anchor == anchor
                    && t_anchor == anchor
                    && layout(&p_b)? == layout(&reset_b)?
                    && layout(&t_b)? == layout(&reset_b)?
            );
            ensure!(unhex(p_binding)?.len() == 32 && window_snapshot(&final_s.t)? == expected_t);
            // Oracle computation and ordinary reads below are outside B's measured
            // window. Keep both products plus exact pointers in the run evidence.
            let visible = query(
                context,
                conn,
                &format!("SELECT region, orders, total FROM {VIEW} ORDER BY region"),
                "read the final visible MV bag",
            )?;
            conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
            let oracle = query(
                context,
                conn,
                &format!(
                    "SELECT region, COUNT(*), SUM(amount) FROM {SOURCE} FOR VERSION AS OF {source_snapshot} GROUP BY region ORDER BY region"
                ),
                "independent exact-endpoint aggregation",
            )?;
            let expected = vec![
                vec![
                    TrinoValue::Text("east".into()),
                    TrinoValue::Integer(2),
                    TrinoValue::Integer(30),
                ],
                vec![
                    TrinoValue::Text("west".into()),
                    TrinoValue::Integer(1),
                    TrinoValue::Integer(7),
                ],
            ];
            ensure!(visible.rows == expected && oracle.rows == expected);
            fs::write(
                context
                    .scenario_root()
                    .join(format!("l3-{}-b.json", arm.name())),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "cold_a_store_absent":erased,"native_backend_count":peer.be_count(),"terminal_pages":terminal.pages,"update_count":terminal.update_count,
                    "source_snapshot":source_snapshot,"source_data_get_attempts":attempts,"strategy":strategy,"object_requests":refresh_io,
                    "catalog_requests":refresh_catalog,"new_s":final_s.s,"new_t":final_s.t,"new_v":final_s.view,"p_binding":p_binding,
                    "t_binding":t_b.id,"reset_operation_id":anchor.reset_operation_id,"s_snapshot":published_s,"t_snapshot":expected_t,
                    "mv_bag":[["east",2,30],["west",1,7]],"independent_full_matches":true,
                }))?,
            )?;
            match arm {
                Arm::OldT5 => {
                    execute(
                        context,
                        conn,
                        "retire the isolated T5-arm public subject",
                        &format!("DROP MATERIALIZED VIEW {VIEW}"),
                    )?;
                    for name in [&s_name, &t_name] {
                        let failure = load_metadata(context, rest, "ns", name)
                            .expect_err("arm storage remained registered");
                        ensure!(
                            failure
                                .downcast_ref::<reqwest::Error>()
                                .and_then(reqwest::Error::status)
                                == Some(reqwest::StatusCode::NOT_FOUND)
                        );
                    }
                }
                Arm::NewT6 => drop_case(context, conn, rest, &t_name)?,
            }
            Ok(())
        },
    )?;
    Ok((view_uuid(&before)?, uuid_of(&before.s)?, t_uuid))
}
