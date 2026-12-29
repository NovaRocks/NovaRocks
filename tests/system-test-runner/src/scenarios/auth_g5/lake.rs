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

//! Execute the same protected clients against the private lake and stock 484.
use super::deployment::Deployment;
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use crate::scenarios::mv_recovery::control_plan::with_cleanup;
use crate::scenarios::mv_uea7_documents::load_metadata;
use crate::scenarios::mv_uea7_documents::wire::{
    AGGREGATE_STATE_RECORD, RECORD, Version, aggregate_state_update, binding_view_anchor,
    proto_fields, record,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, RoleFile, RoleTarget, TestClusterOwner,
    mv_snapshot_oracle::{PolicySource, compact_publication},
    publication_catalog::{
        CatalogWireAction, CatalogWireTarget, FixtureFaultGuard, PublicationCatalogFixture,
        PublicationFault, RetainedMvCommit,
    },
    resource_registration::register,
    s3_write_fault::{S3Operation, S3WriteEvent},
};
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    time::{Duration, Instant},
};

pub(super) fn configure(d: &Deployment, cfg: &mut ScenarioLaunchConfig) -> Result<()> {
    // The guide has no live reload. Only this deployment needs refreshable rules.
    let plugin = d.private.join("reload.properties");
    fs::write(
        &plugin,
        format!(
            "access-control.name=file\nsecurity.config-file={}\nsecurity.refresh-period=100ms\n",
            d.private.join("system.json").display(),
        ),
    )?;
    for target in [RoleTarget::Fe, RoleTarget::AllBe] {
        cfg.config_overlay.set(
            target,
            RoleFile::Config,
            "access-control.config-files",
            plugin.display().to_string(),
        );
        cfg.config_overlay.set(
            target,
            RoleFile::GroupProvider,
            "file.refresh-period",
            "100ms",
        );
        cfg.config_overlay.set(
            target,
            RoleFile::Catalog("lake".into()),
            "security.refresh-period",
            "100ms",
        );
    }
    // The one private control table proves when each layer has started
    // using a replacement policy. No product controls or administrator user.
    let grants = json!({"tables":[
        {"schema":"g5_probe","user":"etl","table":"rules","privileges":["OWNERSHIP","SELECT","INSERT"]},
        {"schema":"g5_probe","user":"gateway_monitor","table":"rules","privileges":["SELECT"]}
    ]});
    let mut system = grants.clone();
    system["system_information"] = json!([{"user":"monitor","allow":["read"]}]);
    fs::write(d.private.join("system.json"), serde_json::to_vec(&system)?)?;
    fs::write(d.private.join("lake.json"), serde_json::to_vec(&grants)?)?;
    Ok(())
}

pub(super) fn compare(cx: &mut ScenarioContext, d: &Deployment, case: &str) -> Result<()> {
    d.invoke("lake.py", &[case], cx.deadline())?;
    if case == "policies" {
        check_bindings(d, case)?;
    }
    d.record(cx.handle(), "after-comparison")?;
    cx.action(format!(
        "Compared {case} with Trino 484 using per-user HTTPS credentials"
    ));
    Ok(())
}

// P points directly to B. T's outer record identifies its layout, so read
// the binding revision in the state payload and resolve it independently.
fn verify_binding(
    snapshot: &Value,
    properties: &Value,
    state: bool,
    expected: bool,
) -> Result<Value> {
    let key = if state {
        AGGREGATE_STATE_RECORD
    } else {
        RECORD
    };
    let raw = snapshot["summary"][key]
        .as_str()
        .context("missing snapshot record")?;
    let frame = record(raw)?;
    let id = if state {
        let revision = proto_fields(&frame.payload)?
            .into_iter()
            .find(|(n, _)| *n == 5)
            .context("missing state binding revision")?
            .1;
        ensure!(revision.len() == 32, "invalid state binding length");
        revision
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    } else {
        frame.binding.context("missing result binding revision")?
    };
    let binding: Version = serde_json::from_str(
        properties[format!("novarocks.doc.v2.rev.{id}")]
            .as_str()
            .context("missing exact binding")?,
    )?;
    ensure!(
        binding.id == id
            && binding.identity()? == id
            && binding.owner == "novarocks.mv"
            && binding.name == "binding"
            && binding.format.version == 8,
        "inconsistent MV binding"
    );
    let marked = binding_view_anchor(&binding.bytes()?)?.policy_applied;
    ensure!(
        marked == expected,
        "unexpected policy marker for {key} at {id}"
    );
    Ok(
        json!({"record":key,"snapshot":snapshot["snapshot-id"],"binding":id,"policy_applied":marked}),
    )
}

fn check_bindings(d: &Deployment, stage: &str) -> Result<()> {
    let observations = fs::read_to_string(d.private.join(format!("{stage}-bindings.jsonl")))?;
    let mut verified = Vec::new();
    for line in observations.lines() {
        let obs: Value = serde_json::from_str(line)?;
        let result = &obs["result"]["snapshot"]["summary"];
        let publication = record(result[RECORD].as_str().context("missing P")?)?;
        let aggregate = obs.get("state").is_some();
        let published = compact_publication(&publication.payload, aggregate)?;
        ensure!(
            published.state_snapshot == obs["published"].as_i64(),
            "P references another T"
        );
        ensure!(
            Some(u64::from(published.policy_freshness)) == obs["freshness"].as_u64(),
            "unexpected policy freshness"
        );
        if let Some(snapshot) = obs["source"].as_i64() {
            ensure!(
                matches!(published.policy_sources.as_slice(),
                [PolicySource::Table { name, snapshot_id: Some(id), .. }] if name=="allowed" && *id==snapshot),
                "P does not track the exact policy input"
            );
        } else {
            ensure!(
                published.policy_sources.is_empty(),
                "unexpected policy input"
            );
        }
        let mut seen = Vec::new();
        for (key, state) in [("result", false), ("state", true)] {
            let Some(row) = obs.get(key) else { continue };
            let mut fact = verify_binding(
                &row["snapshot"],
                &obs["properties"],
                state,
                row["marked"].as_bool().context("missing expected policy")?,
            )?;
            fact["uuid"] = row["uuid"].clone();
            if state {
                let update = aggregate_state_update(
                    row["snapshot"]["summary"][AGGREGATE_STATE_RECORD]
                        .as_str()
                        .context("missing T")?,
                )?;
                if stage.ends_with("-recover") {
                    ensure!(update == [2], "recovery did not rebuild T");
                }
                fact["update"] = json!(update);
            }
            seen.push(fact);
        }
        verified.push(
            json!({"view":obs["view"],"observed":seen,"published":published.state_snapshot,
            "freshness":published.policy_freshness,"policy_sources":published.policy_sources}),
        );
    }
    ensure!(!verified.is_empty(), "no observed policy bindings");
    fs::write(
        d.root.join(format!("{stage}-bindings.json")),
        serde_json::to_vec_pretty(&verified)?,
    )?;
    Ok(())
}

pub(super) enum Hold {
    LayoutReset,
    Publication,
    State,
}

impl Hold {
    fn arm(
        &self,
        proxy: &PublicationCatalogFixture,
        namespace: &str,
        table: &str,
    ) -> Result<FixtureFaultGuard> {
        let control = proxy.control()?;
        match self {
            Self::LayoutReset => control.arm_wire_target(
                CatalogWireTarget {
                    action: CatalogWireAction::ResetStorage,
                    namespace: vec![namespace.into()],
                    name: Some(table.into()),
                    destination: None,
                },
                PublicationFault::BeforeDispatchHoldForConcurrentShell,
            ),
            Self::Publication => control.fault_mv_commit(
                namespace,
                table,
                RetainedMvCommit::Publication,
                PublicationFault::BeforeRequirementCheckHoldForConcurrentShell,
            ),
            Self::State => control.fault_mv_commit(
                namespace,
                table,
                RetainedMvCommit::AggregateState,
                PublicationFault::AfterCommitHoldForCoordinatorKill,
            ),
        }
    }
}

pub(super) fn interrupt(
    cx: &mut ScenarioContext,
    d: &Deployment,
    name: &str,
    hold: Hold,
) -> Result<()> {
    let mut registration = register(
        &d.root,
        "auth-g5",
        name,
        "Protected peer, external REST proxy and concurrent refresh",
    )?;
    let mut catalog = None;
    let mut objects = None;
    let mut peer = None;
    let run = (|| {
        let proxy = catalog.insert(PublicationCatalogFixture::start(
            d.rest.rest_uri().to_owned(),
        )?);
        let mut cfg = d.launch()?;
        configure(d, &mut cfg)?;
        let store = if matches!(hold, Hold::State) {
            Some(objects.insert(d.rest.object_proxy()?))
        } else {
            None
        };
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            env.insert("NR_REST_URI".into(), proxy.uri().to_owned());
            if let Some(objects) = &store {
                env.insert("NR_S3_ENDPOINT".into(), objects.endpoint().to_owned());
            }
        }
        let cluster = peer.insert(cx.launch_peer_cluster(name, cfg)?);
        held_refresh(d, name, &hold, cluster, proxy, cx.deadline())?;
        let before = store.as_ref().map(|s| s.events()).unwrap_or_default();
        d.invoke("lake.py", &["recover", name], cx.deadline())?;
        if let Some(store) = store {
            check_bindings(d, &format!("{name}-recover"))?;
            let source = load_metadata(cx, d.rest.rest_uri(), name, "orders")?;
            let trace = store.events();
            check_scan(d, name, &source, &before, &trace[before.len()..])?;
        }
        Ok(())
    })();
    let mut close = Ok(());
    if let Some(mut cluster) = peer {
        close = with_cleanup(close, cluster.shutdown());
    }
    if let Some(mut proxy) = catalog {
        close = with_cleanup(close, proxy.shutdown());
    }
    if let Some(mut store) = objects {
        close = with_cleanup(close, store.shutdown().map(|_| ()));
    }
    let receipt = registration.settle(&close);
    with_cleanup(run, with_cleanup(close, receipt))?;
    cx.action(format!(
        "Verified {name} against an observed Iceberg catalog commit"
    ));
    Ok(())
}

// Only inserts were used to seed the unpartitioned source. Every successful
// source data PUT must therefore be read again in a full recovery.
fn check_scan(
    d: &Deployment,
    name: &str,
    source: &Value,
    before: &[S3WriteEvent],
    after: &[S3WriteEvent],
) -> Result<()> {
    let (_, path) = source["location"]
        .as_str()
        .context("missing orders location")?
        .split_once("://")
        .context("missing lake scheme")?;
    let directory = format!("/{}/data/", path.trim_end_matches('/'));
    let files = |events: &[S3WriteEvent], read: bool| {
        events
            .iter()
            .filter(|event| {
                event.object_path.starts_with(&directory)
                    && event
                        .status
                        .is_some_and(|status| (200..300).contains(&status))
                    && if read {
                        event.operation == S3Operation::Get
                    } else {
                        matches!(event.operation, S3Operation::Put | S3Operation::Complete)
                    }
            })
            .map(|event| event.object_path.clone())
            .collect::<BTreeSet<_>>()
    };
    let written = files(before, false);
    let loaded = files(after, true);
    ensure!(
        !written.is_empty() && written == loaded,
        "recovery did not read every orders file"
    );
    fs::write(
        d.root.join(format!("{name}-scan.json")),
        serde_json::to_vec_pretty(&json!({"written":written,"loaded":loaded}))?,
    )?;
    Ok(())
}

fn held_refresh(
    d: &Deployment,
    name: &str,
    hold: &Hold,
    cluster: &mut CrossProcessCluster,
    proxy: &PublicationCatalogFixture,
    deadline: Instant,
) -> Result<()> {
    let step = |action: &str| d.invoke("lake.py", &[action, name], deadline);
    d.record(cluster, name)?;
    step("seed")?;
    let table = fs::read_to_string(d.private.join(format!("{name}.target")))?;
    let guard = hold.arm(proxy, name, &table)?;
    let mut command = ManagedCommand::new("python3");
    command
        .arg("-B")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/auth_g5/lake.py"))
        .arg(&d.private)
        .arg(&d.root)
        .arg("refresh")
        .arg(name);
    let mut writer = ManagedProcess::spawn(
        format!("protected refresh {name}"),
        command,
        ReadyMarker::StdoutContains("G5_REFRESH".into()),
        deadline.saturating_duration_since(Instant::now()),
        d.root.join(format!("{name}-refresh.log")),
    )?;
    let kill = matches!(hold, Hold::State);
    let event = if kill {
        "response-held-after-downstream-success"
    } else {
        "before-requirement-check-hold"
    };
    let observed = (|| -> Result<()> {
        while !guard
            .trace()
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["event"] == event))
        {
            ensure!(
                writer.is_running()? && Instant::now() < deadline,
                "{name} missed {event}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        fs::write(
            d.root.join(format!("{name}-hold.json")),
            serde_json::to_vec_pretty(&json!({"event":event,"namespace":name,"table":table}))?,
        )?;
        step("held")?;
        if kill {
            check_bindings(d, &format!("{name}-held"))?;
            let exit = cluster.kill_fe_until(deadline)?;
            ensure!(
                exit.signal == Some(9)
                    && exit.group_exit_observed
                    && exit.cleanup_complete
                    && !exit.owner_lost
                    && !exit.lifetime_expired
                    && exit.errors.is_empty(),
                "no clean coordinator interruption"
            );
        }
        Ok(())
    })();
    let released = guard.finish().map(|_| ());
    let exited = writer.wait_for_successful_exit_until(deadline);
    let exit = with_cleanup(exited.map(|_| ()), writer.release_diagnostics());
    with_cleanup(observed, with_cleanup(released, exit))?;
    if kill {
        cluster.restart_fe_until(deadline)?;
        d.record(cluster, &format!("{name}-successor"))?;
    }
    Ok(())
}
