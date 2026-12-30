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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Compare the objects written by four individual appends and six snapshots
//! with independent MinIO HEAD requests before and after expiration.

use super::*;
use novarocks_cluster_harness::publication_catalog::{
    CatalogRequestEvent, CatalogRequestObservation, CatalogWireAction,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::collections::{BTreeMap, BTreeSet};

const MANUAL: &str = "expiry_tagged_files";
const SHARED: &str = "expiry_two_coordinators";
const PRIMARY_LOG: &str = "connector-diagnostics/publication-maintenance.log";
const PEER_LOG: &str = "connector-diagnostics/peer-maintenance.log";

pub(super) fn input() -> OwnedInput {
    crate::scenario::definition_input(file!(), InputKind::Member)
}

pub(super) fn run(context: &mut ScenarioContext, fixture: &PublicationFixture) -> Result<()> {
    let tagged = Table::prepare(context, fixture, MANUAL, true)?;
    tagged.expire_on_primary(context, fixture)?;
    context.action("Verified tagged and current rows, four data files and six manifest lists after manual expiration");

    let shared = Table::prepare(context, fixture, SHARED, false)?;
    let root = context.scenario_root().join("expiry-peer-catalogs");
    fs::create_dir(&root)?;
    let mut launch = publication_role_config(fixture);
    let catalogs = Property::ExpiryConcurrency
        .catalogs()
        .iter()
        .map(|&(catalog, budget)| publication_catalog_binding(fixture, catalog, budget))
        .collect::<Vec<_>>();
    install_role_local_catalogs(&root, &mut launch, &catalogs)?;
    let log = context.scenario_root().canonicalize()?.join(PEER_LOG);
    launch.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "log.path",
        log.to_string_lossy().into_owned(),
    );
    let mut peer = context.launch_peer_cluster("expiry-peer", launch)?;
    let result = (|| {
        ensure!(peer.be_count() == WORKERS, "expiry peer requires 1FE+3BE");
        let session = SqlSession::new(
            peer.sql_user(),
            peer.runtime().fe_trino_port,
            context.deadline(),
        )?;
        expire_on_peer(context, fixture, &shared, session)?;
        let mut reader = SqlSession::new(
            peer.sql_user(),
            peer.runtime().fe_trino_port,
            context.deadline(),
        )?;
        let current = integer_rows(execute_sql(
            &mut reader,
            format!("SELECT k FROM {CATALOG}.ns.{SHARED} ORDER BY k"),
            context.deadline(),
        )?)?;
        ensure!(current == [4], "peer lost the current row: {current:?}");
        Ok(())
    })();
    if result.is_err() {
        peer.retain_runtime_artifacts();
    }
    let shutdown = peer.shutdown();
    let exited = peer.writer_exit_observed();
    let receipt = save(
        context,
        "expiry-peer-exit.json",
        &json!({
            "case_error":failure(&result), "shutdown_error":failure(&shutdown), "writer_exit_observed":exited,
        }),
    );
    both(result, both(shutdown, receipt))?;
    ensure!(exited, "expiry peer writer exit was not observed");
    Ok(())
}

struct Table {
    name: &'static str,
    uuid: String,
    current: i64,
    keep: Option<i64>,
    retained_lists: BTreeMap<i64, String>,
    expected: BTreeMap<String, bool>,
}

impl Table {
    fn prepare(
        context: &ScenarioContext,
        fixture: &PublicationFixture,
        name: &'static str,
        tagged: bool,
    ) -> Result<Self> {
        let mut session = new_session(context)?;
        let deadline = context.deadline();
        let target = format!("publication_setup.ns.{name}");
        execute_sql(
            &mut session,
            format!(
                "CREATE TABLE {target} (k INT) WITH (format_version = 2, extra_properties = MAP(ARRAY['history.expire.min-snapshots-to-keep'], ARRAY['1']))"
            ),
            deadline,
        )?;
        let mut data = Vec::new();
        let mut keep = None;
        for value in 1..=4 {
            if value == 4 {
                execute_sql(&mut session, format!("TRUNCATE TABLE {target}"), deadline)?;
            }
            execute_sql(
                &mut session,
                format!("INSERT INTO {target} VALUES ROW({value})"),
                deadline,
            )?;
            // The set difference identifies the file for this value independently
            // of filename ordering or the connector's reclamation report.
            let files = execute_sql(
                &mut session,
                format!(
                    r#"SELECT file_path FROM publication_setup.ns."{name}$files" WHERE content = 0"#
                ),
                deadline,
            )?;
            let mut paths = files
                .rows
                .into_iter()
                .map(|row| match row.as_slice() {
                    [TrinoValue::Text(path)] => Ok(path.clone()),
                    other => anyhow::bail!("invalid data file row for {name}: {other:?}"),
                })
                .collect::<Result<BTreeSet<_>>>()?;
            if value != 4 {
                for old in &data {
                    ensure!(
                        paths.remove(old),
                        "append {value} lost a previous file in {name}"
                    );
                }
            }
            ensure!(
                paths.len() == 1,
                "expected one new file for append {value} in {name}: {paths:?}"
            );
            data.push(paths.pop_first().context("append file missing")?);
            if tagged && value == 2 {
                let metadata = table_metadata(fixture, name)?;
                let id = metadata["current-snapshot-id"]
                    .as_i64()
                    .context("missing second append")?;
                set_ref(fixture, name, &metadata, "keep", "tag", Value::Null, id)?;
                keep = Some(id);
            }
        }

        let before = table_metadata(fixture, name)?;
        let mut snapshots = before["snapshots"]
            .as_array()
            .context("missing snapshots")?
            .iter()
            .collect::<Vec<_>>();
        snapshots.sort_by_key(|entry| entry["sequence-number"].as_i64());
        ensure!(
            snapshots
                .iter()
                .map(|entry| entry["summary"]["operation"].as_str())
                .eq([
                    Some("append"), // definition-only CREATE
                    Some("append"),
                    Some("append"),
                    Some("append"),
                    Some("delete"),
                    Some("append"),
                ])
                && snapshots
                    .windows(2)
                    .all(|pair| pair[1]["parent-snapshot-id"] == pair[0]["snapshot-id"]),
            "{name} did not record the expected six snapshots"
        );
        let current = before["current-snapshot-id"]
            .as_i64()
            .context("missing current snapshot")?;
        ensure!(
            snapshots[5]["snapshot-id"] == current,
            "last append is not current"
        );
        if let Some(id) = keep {
            ensure!(
                snapshots[2]["snapshot-id"] == id && before["refs"]["keep"]["snapshot-id"] == id,
                "keep is not on the second append"
            );
        }
        let mut expected = data
            .iter()
            .enumerate()
            .map(|(index, path)| (path.clone(), index == 3 || (tagged && index < 2)))
            .collect::<BTreeMap<_, _>>();
        let mut retained_lists = BTreeMap::new();
        for snapshot in snapshots {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("missing snapshot ID")?;
            let list = snapshot_list(&before, id)?;
            let retained = id == current || Some(id) == keep;
            expected.insert(list.clone(), retained);
            if retained {
                retained_lists.insert(id, list);
            }
        }
        ensure!(
            expected.len() == 10,
            "{name} must have four distinct data files and six distinct lists"
        );
        let table = Self {
            name,
            uuid: before["table-uuid"]
                .as_str()
                .context("missing table UUID")?
                .to_owned(),
            current,
            keep,
            retained_lists,
            expected,
        };
        let objects = table.inventory(fixture)?;
        save(
            context,
            &format!("{name}-input.json"),
            &json!({
                "metadata":before, "data_in_append_order":data, "before":objects, "expected_after":table.expected,
            }),
        )?;
        ensure!(
            objects.values().all(|exists| *exists),
            "missing input objects for {name}: {objects:?}"
        );
        Ok(table)
    }

    fn inventory(&self, fixture: &PublicationFixture) -> Result<BTreeMap<String, bool>> {
        self.expected
            .keys()
            .map(|path| Ok((path.clone(), fixture.rest().object_exists(path)?)))
            .collect()
    }

    fn expire_on_primary(
        &self,
        context: &ScenarioContext,
        fixture: &PublicationFixture,
    ) -> Result<()> {
        let mut session = expiry_session(context, CATALOG)?;
        let start = fs::metadata(context.scenario_root().join(PRIMARY_LOG))?.len();
        let result = execute_sql(&mut session, expire(CATALOG, self.name), context.deadline())?;
        let label = format!("{}-primary", self.name);
        check_cleanup(context, &label, PRIMARY_LOG, start, &result)?;
        self.verify(context, fixture, &label)
    }

    fn verify(
        &self,
        context: &ScenarioContext,
        fixture: &PublicationFixture,
        label: &str,
    ) -> Result<()> {
        let after = table_metadata(fixture, self.name)?;
        let objects = self.inventory(fixture)?;
        save(
            context,
            &format!("{label}-objects.json"),
            &json!({"metadata":after, "observed":objects}),
        )?;
        ensure!(
            objects == self.expected,
            "{label}: unexpected surviving files: {objects:?}"
        );
        ensure!(
            after["table-uuid"] == self.uuid
                && after["current-snapshot-id"] == self.current
                && after["snapshots"]
                    .as_array()
                    .is_some_and(|all| all.len() == self.retained_lists.len()),
            "{label}: unexpected table identity or retained snapshot set"
        );
        for (id, list) in &self.retained_lists {
            ensure!(
                snapshot_list(&after, *id)? == *list,
                "{label}: changed list for snapshot {id}"
            );
        }
        let current = rows(context, self.name, None)?;
        let tagged = if let Some(id) = self.keep {
            ensure!(
                after["refs"]["keep"]["snapshot-id"] == id,
                "{label}: keep moved or disappeared"
            );
            Some(rows(context, self.name, Some("'keep'"))?)
        } else {
            None
        };
        save(
            context,
            &format!("{label}-rows.json"),
            &json!({"current":current, "keep":tagged}),
        )?;
        ensure!(
            current == [4] && tagged == self.keep.map(|_| vec![1, 2]),
            "{label}: unexpected current or tag rows"
        );
        Ok(())
    }
}

fn check_cleanup(
    context: &ScenarioContext,
    label: &str,
    log: &str,
    start: u64,
    result: &StatementResult,
) -> Result<()> {
    // The FE file writer flushes each event synchronously before the terminal
    // result. Earlier scenarios deliberately raised a cleanup warning.
    let contents = fs::read_to_string(context.scenario_root().join(log))?;
    let window = contents
        .get(usize::try_from(start)?..)
        .context("maintenance log rotated during expiration")?;
    let warnings = window
        .lines()
        .filter(|line| line.contains("committed metadata maintenance retains incomplete cleanup"))
        .collect::<Vec<_>>();
    save(
        context,
        &format!("{label}-cleanup.json"),
        &json!({
            "query_id":result.query_id, "log":log, "start":start, "end":contents.len(), "warnings":warnings,
        }),
    )?;
    ensure!(
        warnings.is_empty(),
        "{label}: unexpected cleanup warnings: {warnings:?}"
    );
    Ok(())
}

fn expire_on_peer(
    context: &mut ScenarioContext,
    fixture: &PublicationFixture,
    table: &Table,
    mut session: SqlSession,
) -> Result<()> {
    require_preconfigured_catalog(&mut session, CATALOG, context.deadline())?;
    execute_sql(
        &mut session,
        format!("SET SESSION {CATALOG}.expire_snapshots_min_retention = '0s'"),
        context.deadline(),
    )?;
    let start = fs::metadata(context.scenario_root().join(PEER_LOG))?.len();
    let control = fixture.proxy()?;
    control.begin_request_recording(&context.scenario_root().join("expiry-peer-requests.jsonl"))?;
    let guard = control.arm_next_for_table(
        "table-commit",
        "before-requirement-check-hold-for-concurrent-shell",
        "ns",
        SHARED,
    )?;
    let (actor, guard) = proxy_sql(
        context,
        "expiry-peer",
        guard,
        expire(CATALOG, SHARED),
        session,
    )?;
    let phase = (|| -> Result<u64> {
        guard.wait_until_entered(context.deadline())?;
        let held = control
            .request_observations()?
            .into_iter()
            .find(|event| targets(event, CatalogWireAction::CommitTable))
            .context("missing peer table commit before the primary started")?
            .request_id;
        table.expire_on_primary(context, fixture)?;
        ensure!(
            !control
                .request_observations()?
                .iter()
                .any(|event| event.request_id == held
                    && matches!(event.event, CatalogRequestEvent::Forwarded)),
            "peer commit reached the catalog before primary reclamation completed"
        );
        Ok(held)
    })();
    let (held, outcome) = finish_proxy(context, "expiry-peer", guard, phase, actor)?;
    let result = outcome.context("second FE failed to expire the same snapshots")?;
    let events = control.request_observations()?;
    let (index, status) = events
        .iter()
        .enumerate()
        .find_map(|(index, event)| match event.event {
            CatalogRequestEvent::DownstreamResponse { status } if event.request_id == held => {
                Some((index, status))
            }
            _ => None,
        })
        .context("missing downstream response for the held peer request")?;
    let branch = match status {
        200..=299 => "applied after primary reclamation",
        409 => {
            ensure!(
                events[index + 1..]
                    .iter()
                    .any(|event| targets(event, CatalogWireAction::LoadTable)),
                "peer did not reload the table after its conflict"
            );
            "conflict followed by reprepare with no snapshots left to expire"
        }
        _ => anyhow::bail!("unexpected peer expiration response {status}"),
    };
    let commits = events
        .iter()
        .filter(|event| targets(event, CatalogWireAction::CommitTable))
        .count();
    save(
        context,
        "expiry-peer-branch.json",
        &json!({
            "query_id":result.query_id, "request_id":held, "downstream_status":status, "branch":branch, "commits":commits,
        }),
    )?;
    ensure!(
        commits == 2,
        "expected exactly one expiration commit per FE, observed {commits}"
    );
    check_cleanup(context, "expiry-peer", PEER_LOG, start, &result)?;
    table.verify(context, fixture, "expiry-peer")?;
    context.action(format!(
        "Second FE expiration returned HTTP {status}: {branch}"
    ));
    Ok(())
}

fn targets(event: &CatalogRequestObservation, action: CatalogWireAction) -> bool {
    event.wire.as_ref().is_some_and(|wire| {
        wire.target.namespace == ["ns"]
            && wire.target.name.as_deref() == Some(SHARED)
            && wire.target.action == action
    })
}
