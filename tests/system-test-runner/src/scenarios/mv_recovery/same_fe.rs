// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Original SQL statements and exact REST receipts on a single coordinator.

use super::*;
use crate::actors::sql::expect_update_count;
use crate::scenarios::mv_uea7_documents::wire::{Graph, Slot, decode64};
use novarocks_cluster_harness::publication_catalog::{
    CatalogRequestEvent as Event, CatalogRequestObservation as Request, PrivateTableName,
};
use serde_json::Value;

const CATALOG: &str = "system_mv_concurrent";
const VIEW: &str = "local_race";
const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.local_race";
const PHASES: [&str; 3] = ["source-prepared", "data-prepared", "publication-committed"];

pub(super) fn grants(root: &Path) -> Result<Vec<novarocks_dev_controls::session::DomainGrant>> {
    let dir = root.join("same-fe");
    fs::create_dir_all(&dir)?;
    PHASES
        .iter()
        .map(|phase| {
            let token = format!("same-fe-{phase}");
            control_plan::recovery(&token, CATALOG, "ns", VIEW, phase, &token, &dir)
        })
        .collect()
}

fn commits<'a>(trace: &'a [Request], name: &str) -> Vec<&'a Request> {
    trace.iter().filter(|e| matches!(&e.event, Event::Received{method,path,..} if method=="POST" && path.ends_with(&format!("/namespaces/ns/tables/{name}")))).collect()
}

fn assert_request(
    req: &Request,
    trace: &[Request],
    base: &Value,
    result: Option<&Value>,
    status: Option<u16>,
) -> Result<()> {
    let Event::Received {
        mv_commit: Some(commit),
        ..
    } = &req.event
    else {
        bail!("missing guarded request {req:?}")
    };
    ensure!(
        commit.kinds == [RetainedMvCommit::Publication]
            && commit.expected_table_uuid.as_deref() == base["table-uuid"].as_str()
            && commit.expected_main_snapshot == Some(window_snapshot(base)?),
        "wrong publication base: {req:?}"
    );
    let mut forwarded = 0;
    let mut downstream = Vec::new();
    for e in trace.iter().filter(|e| e.request_id == req.request_id) {
        match e.event {
            Event::Forwarded => forwarded += 1,
            Event::DownstreamResponse { status } => downstream.push(status),
            _ => {}
        }
    }
    ensure!(forwarded == usize::from(status.is_some()));
    if let Some(result) = result {
        ensure!(
            commit.new_main_snapshot == Some(window_snapshot(result)?)
                && matches!(downstream.as_slice(), [200..=299]),
            "unexpected applied request: {req:?} {downstream:?}"
        );
    } else {
        ensure!(
            downstream == status.into_iter().collect::<Vec<_>>(),
            "unexpected rejected request: {req:?} {downstream:?}"
        );
    }
    Ok(())
}

pub(super) fn check_lost_dispatch(
    proxy: &FixtureControl,
    offset: usize,
    name: &str,
    before: &Value,
    after: &Value,
    landed: bool,
) -> Result<()> {
    let trace = proxy.request_observations()?;
    let trace = &trace[offset..];
    let requests = commits(trace, name);
    let [request] = requests.as_slice() else {
        bail!("expected one original dispatch: {requests:?}")
    };
    assert_request(
        request,
        trace,
        before,
        landed.then_some(after),
        landed.then_some(200),
    )?;
    ensure!(trace.iter().any(|e| e.request_id == request.request_id
        && matches!(e.event, Event::ClientResponse { status: 503 })));
    Ok(())
}

fn start(
    context: &ScenarioContext,
    namespace: &str,
    sql: String,
    expected: Option<u64>,
) -> Result<JoinedSqlResult> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    session.execute(format!("USE {CATALOG}.{namespace}"))?;
    let deadline = context.deadline();
    Ok(spawn_cancellable_sql_actor(move |cancel| {
        let response = run_original_result(&mut session, &sql, deadline, &cancel)?;
        if let Some(count) = expected {
            expect_update_count(&response, count)?;
            ensure!(response.pages >= 2);
        }
        Ok(())
    }))
}

fn require_conflict(context: &ScenarioContext, actor: &JoinedSqlResult, early: bool) -> Result<()> {
    let err = actor
        .recv_timeout(context.remaining("join original conflicting refresh")?)?
        .expect_err("stale fixed main must conflict");
    let failure = err
        .chain()
        .find_map(|cause| cause.downcast_ref::<StatementFailure>())
        .context("missing terminal SQL failure")?;
    let error = mv_public_error(failure)?;
    ensure!(
        !error.message.contains("CommitUnknown")
            && if early {
                error.message.contains("table main moved")
                    || error.message.contains(
                        "Failed to commit the transaction during refresh materialized view",
                    )
            } else {
                error.message.contains("Failed to commit")
                    || error.message.contains("Conflict")
                    || error.message.contains("conflict")
            },
        "unexpected terminal conflict: {error:?}"
    );
    Ok(())
}

fn require_plan(session: &mut SqlSession, expected: &str) -> Result<()> {
    let plan = mv_text_lines(&session.execute(format!("EXPLAIN {REFRESH}"))?)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line == &format!("MV refresh: {expected}")),
        "expected {expected}: {plan:?}"
    );
    Ok(())
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    b: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    reader: &StorageRowOracle,
) -> Result<()> {
    for sql in [
        "CREATE TABLE system_mv_concurrent.ns.local_source (k1 INTEGER NOT NULL,v2 BIGINT,cold_a VARBINARY,cold_b VARBINARY) WITH (format_version=3)",
        "INSERT INTO system_mv_concurrent.ns.local_source SELECT -n, -n, sha512(to_utf8(CAST(n AS VARCHAR))), sha512(to_utf8('second-' || CAST(n AS VARCHAR))) FROM TABLE(sequence(1,196608)) AS cold(n)",
        "INSERT INTO system_mv_concurrent.ns.local_source (k1,v2) VALUES (1,10)",
        "CREATE MATERIALIZED VIEW system_mv_concurrent.ns.local_race AS SELECT k1,v2 FROM system_mv_concurrent.ns.local_source WHERE k1>0",
        REFRESH,
    ] {
        b.execute(sql)?;
    }
    let storage = CapturedStorage::capture(context, rest, VIEW)?;
    let initial = storage.load(context, rest)?;
    super::assert_keyed_mv_layout(&initial, &Graph::from_metadata(&initial)?)?;
    let offset = proxy.request_observations()?.len();
    for explain in [false, true] {
        let mut a = connect(context)?;
        let original = a.submit(REFRESH)?;
        let other = b.submit(if explain {
            "EXPLAIN REFRESH MATERIALIZED VIEW system_mv_concurrent.ns.local_race"
        } else {
            REFRESH
        })?;
        let (first, second) = thread::scope(|scope| {
            let first = scope.spawn(|| a.run_pending(original));
            let second = b.run_pending(other);
            (first.join().expect("original SQL reader panicked"), second)
        });
        expect_update_count(&first?, 0)?;
        let second = second?;
        if explain {
            ensure!(
                mv_text_lines(&second)?
                    .iter()
                    .any(|(line,)| line == "MV refresh: NoChange")
            );
        } else {
            expect_update_count(&second, 0)?;
        }
    }
    ensure!(commits(&proxy.request_observations()?[offset..], &storage.name).is_empty());
    let mut expected = vec![(1, 10)];
    for (k, phase) in [
        (2, "source-prepared"),
        (3, "data-prepared"),
        (4, "dispatched"),
        (5, "publication-committed"),
        (8, "empty"),
    ] {
        let base = storage.load(context, rest)?;
        b.execute(format!(
            "INSERT INTO system_mv_concurrent.ns.local_source (k1,v2) VALUES ({k},{})",
            k * 10
        ))?;
        expected.push((k, i64::from(k) * 10));
        let source = window_snapshot(&load_metadata(context, rest, "ns", "local_source")?)?;
        require_plan(b, "AppendOnly")?;
        let offset = proxy.request_observations()?.len();
        let committed = phase == "publication-committed";
        let early = matches!(phase, "source-prepared" | "data-prepared");
        let held = (!early && !committed)
            .then(|| proxy.retain_mv_commit("ns", &storage.name, RetainedMvCommit::Publication))
            .transpose()?;
        let token = format!("same-fe-{phase}");
        let trigger = held
            .is_none()
            .then(|| {
                FileTrigger::create(
                    &context
                        .scenario_root()
                        .join("same-fe")
                        .join(format!("mv-refresh-at-{phase}.trigger")),
                    &format!("token={token}\n"),
                )
            })
            .transpose()?;
        let actor = start(context, "ns", REFRESH.into(), committed.then_some(1))?;
        if let Some(held) = &held {
            wait_for_retained_mv_commit(
                context,
                &actor,
                held,
                "retain the original same-FE commit",
            )?;
        } else {
            wait_for_fe_marker(
                context,
                &actor,
                &format!(
                    "{} phase={phase} token={token}",
                    novarocks_observation_markers::MV_RECOVERY_PHASE
                ),
                "hold the original same-FE refresh",
            )?;
        }
        let prior = storage.load(context, rest)?;
        let observed = proxy.request_observations()?;
        ensure!(commits(&observed[offset..], &storage.name).len() == usize::from(!early));
        if committed {
            require_window_metadata_watermark(&prior, source)?;
            b.execute(
                "INSERT INTO system_mv_concurrent.ns.local_source (k1,v2) VALUES (6,60),(7,70)",
            )?;
            expected.extend([(6, 60), (7, 70)]);
        } else {
            ensure!(prior == base);
        }
        if phase == "empty" {
            b.execute("DELETE FROM system_mv_concurrent.ns.local_source")?;
            b.execute("SET SESSION system_mv_concurrent.incremental_refresh_enabled=false")?;
            expected.clear();
            require_plan(b, "FullReplace")?;
        } else {
            require_plan(b, "AppendOnly")?;
        }
        let endpoint = window_snapshot(&load_metadata(context, rest, "ns", "local_source")?)?;
        let winner = b.execute(REFRESH)?;
        expect_update_count(
            &winner,
            if committed {
                2
            } else if phase == "empty" {
                0
            } else {
                1
            },
        )?;
        ensure!(winner.pages >= 2);
        if phase == "empty" {
            b.execute("RESET SESSION system_mv_concurrent.incremental_refresh_enabled")?;
        }
        let after = storage.load(context, rest)?;
        super::assert_keyed_mv_layout(&after, &Graph::from_metadata(&after)?)?;
        require_window_metadata_watermark(&after, endpoint)?;
        if let Some(t) = trigger {
            t.remove()?;
        }
        if let Some(h) = held {
            ensure!(h.finish()?.summary().contains("downstream-conflict"));
        }
        if committed {
            actor.recv_timeout(context.remaining("join confirmed original publication")?)??;
        } else {
            require_conflict(context, &actor, early)?;
        }
        ensure!(storage.load(context, rest)? == after);
        require_no_change_refresh(context, b, REFRESH)?;
        let trace = proxy.request_observations()?;
        let trace = &trace[offset..];
        let writes = commits(trace, &storage.name);
        ensure!(
            writes.len() == if early { 1 } else { 2 },
            "unexpected requests: {writes:?}"
        );
        if !early {
            assert_request(
                writes[0],
                trace,
                &base,
                committed.then_some(&prior),
                Some(if committed { 200 } else { 409 }),
            )?;
        }
        assert_request(
            writes[writes.len() - 1],
            trace,
            &prior,
            Some(&after),
            Some(200),
        )?;
        storage.assert_rows(
            context,
            reader,
            &after,
            &expected,
            ["k1", "v2"],
            &format!("same-fe-{phase}"),
        )?;
    }
    for replace in [false, true] {
        verify_creation(context, b, proxy, rest, replace)?;
    }
    Ok(())
}

fn verify_creation(
    context: &mut ScenarioContext,
    b: &mut SqlSession,
    proxy: &FixtureControl,
    rest: &str,
    replace: bool,
) -> Result<()> {
    let ns = if replace {
        "replace_activity"
    } else {
        "create_activity"
    };
    let full = format!("{CATALOG}.{ns}");
    b.execute(format!("CREATE SCHEMA {full}"))?;
    b.execute(format!(
        "CREATE TABLE {full}.source (k DECIMAL(38,0)) WITH (format_version=3)"
    ))?;
    b.execute(format!("INSERT INTO {full}.source VALUES (10),(20)"))?;
    let before = if replace {
        b.execute(format!(
            "CREATE MATERIALIZED VIEW {full}.v AS SELECT k AS total FROM {full}.source"
        ))?;
        b.execute(format!("REFRESH MATERIALIZED VIEW {full}.v"))?;
        Some(current_mv_storage_name(context, rest, ns, "v")?)
    } else {
        None
    };
    let original = before
        .as_deref()
        .map(|s| load_metadata(context, rest, ns, s))
        .transpose()?;
    let offset = proxy.request_observations()?.len();
    let hold = if let Some(s) = &before {
        proxy.arm_wire_target(
            named_view_target(CatalogWireAction::ResetStorage, ns, s),
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit,
        )?
    } else {
        proxy.arm_wire_target(
            CatalogWireTarget {
                action: CatalogWireAction::PublishStagedTable,
                namespace: vec![ns.into()],
                name: None,
                destination: None,
            },
            PublicationFault::HoldStateCreateSuccess,
        )?
    };
    let sql = format!(
        "CREATE {}MATERIALIZED VIEW {full}.v AS SELECT SUM(k) AS total FROM {full}.source",
        if replace { "OR REPLACE " } else { "" }
    );
    let actor = start(context, ns, sql, None)?;
    if replace {
        wait_for_retained_mv_commit(context, &actor, &hold, "retain the original S reset")?;
    } else {
        wait_for_publication_event(
            context,
            &actor,
            &hold,
            "response-held-after-downstream-success",
            "hold the original T creation response",
        )?;
    }
    let trace = proxy.request_observations()?;
    let private = |kind| {
        trace[offset..].iter().filter(move |e| {
            matches!(&e.event, Event::Received { .. })
                && e.wire.as_ref().is_some_and(|w| {
                    w.target.namespace == [ns] && w.private_table_name == Some(kind)
                })
        })
    };
    let creates = private(PrivateTableName::AggregateState)
        .filter(|e| e.wire.as_ref().unwrap().target.action == CatalogWireAction::PublishStagedTable)
        .collect::<Vec<_>>();
    let [request] = creates.as_slice() else {
        bail!("expected one T publication: {creates:?}")
    };
    let name = request
        .wire
        .as_ref()
        .unwrap()
        .target
        .name
        .as_deref()
        .context("missing staged name")?;
    let events = || {
        trace[offset..]
            .iter()
            .filter(|e| e.request_id == request.request_id)
    };
    ensure!(
        events()
            .filter(|e| matches!(e.event, Event::Forwarded))
            .count()
            == 1
            && events().any(|e| matches!(e.event, Event::DownstreamResponse { status: 200..=299 }))
            && events().any(|e| matches!(e.event, Event::ClientResponse { .. })) == replace
    );
    let t = load_metadata(context, rest, ns, name)?;
    let owner: Slot = serde_json::from_str(
        t["properties"]["novarocks.doc.v2.slot.novarocks.mv.aggregate-state~owner"]
            .as_str()
            .context("missing T owner")?,
    )?;
    ensure!(
        owner.owner == "novarocks.mv.aggregate-state"
            && owner.name == "owner"
            && owner.writer.is_none()
    );
    let uuid = String::from_utf8(decode64(&owner.content)?)?;
    uuid::Uuid::parse_str(&uuid)?;
    if let Some(s) = &before {
        let old = load_metadata(context, rest, ns, s)?;
        ensure!(
            Some(&old) == original.as_ref()
                && old["table-uuid"] == uuid
                && private_aggregate::state_binding(&old).is_err()
        );
    } else {
        let s = private(PrivateTableName::Storage)
            .find_map(|e| e.wire.as_ref()?.target.name.clone())
            .context("missing staged S")?;
        let response = Client::builder()
            .no_proxy()
            .timeout(context.remaining("check staged S absence")?)
            .build()?
            .get(format!(
                "{}/v1/namespaces/{ns}/tables/{s}",
                rest.trim_end_matches('/')
            ))
            .send()?;
        ensure!(response.status() == reqwest::StatusCode::NOT_FOUND);
    }
    let failed = b
        .execute(format!("DROP TABLE {full}.{name}"))
        .expect_err("in-flight T must be retained");
    ensure!(
        mv_public_error(&failed)?
            .message
            .contains("locally observed activity"),
        "wrong DROP refusal: {failed:?}"
    );
    ensure!(t == load_metadata(context, rest, ns, name)?);
    for action in [CatalogWireAction::DropTable, CatalogWireAction::PurgeTable] {
        ensure!(proxy.request_observations()?[offset..].iter().all(|e| {
            e.wire
                .as_ref()
                .is_none_or(|w| w.target != named_view_target(action, ns, name))
        }));
    }
    hold.finish()?;
    actor.recv_timeout(context.remaining("join staged creation")?)??;
    let completed = proxy.request_observations()?;
    ensure!(
        completed[offset..]
            .iter()
            .any(|e| e.request_id == request.request_id
                && matches!(e.event, Event::ClientResponse { status: 200..=299 }))
    );
    let s = load_mv_storage_metadata(context, rest, ns, "v")?;
    if let Some(original) = original {
        let root = crate::scenarios::mv_uea7_documents::wire::ROOT;
        ensure!(s["properties"][root] != original["properties"][root]);
    }
    let (bound, bound_uuid) = private_aggregate::state_binding(&s)?;
    ensure!(bound == name && s["table-uuid"] == uuid && t["table-uuid"] == bound_uuid);
    b.execute(format!("REFRESH MATERIALIZED VIEW {full}.v"))?;
    ensure!(
        crate::actors::sql::single_integer(
            &b.execute(format!("SELECT CAST(total AS BIGINT) FROM {full}.v"))?
        )? == 30
    );
    Ok(())
}
