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

//! Distinct Task-free node executions for the authorized FE observation fixture.
use super::*;
use crate::scenarios::{
    rpc,
    task_creation::{RawBackendSession, outcome},
};
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_proto::{common, novarocks as proto};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;

fn receive<T: DeserializeOwned>(context: &ScenarioContext, root: &Path, key: &str) -> Result<T> {
    let path = root.join(key);
    while !path.try_exists()? {
        if let Ok(message) = fs::read_to_string(root.join("probe-error")) {
            bail!("FE subscription fixture failed: {message}")
        }
        wait(context, key)?;
    }
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}
fn send(root: &Path, key: &str, value: impl Serialize) -> Result<()> {
    let tmp = root.join(format!("{key}.tmp"));
    fs::write(&tmp, serde_json::to_vec(&value)?)?;
    Ok(fs::rename(tmp, root.join(key))?)
}

fn with_query(seed: &RawBackendSession, query_id: common::UniqueId) -> RawBackendSession {
    RawBackendSession {
        next_snapshot_generation: std::sync::atomic::AtomicU64::new(1),
        index: seed.index,
        connector: seed.connector.clone(),
        control_connector: seed.control_connector.clone(),
        authorization: seed.authorization.clone(),
        backend: seed.backend,
        coordinator: seed.coordinator,
        query_id,
        creation_header: None,
        original_deadline: seed.original_deadline,
    }
}
fn provision(
    seed: &RawBackendSession,
    sessions: &mut Vec<RawBackendSession>,
    total: usize,
) -> Result<()> {
    let heartbeat: proto::HeartbeatResponse = rpc::raw_unary_until(
        seed.control_connector.clone(),
        rpc::HEARTBEAT_PATH,
        &seed.authorization,
        proto::HeartbeatRequest {},
        seed.original_deadline,
    )?;
    rpc::verify_heartbeat_process(&heartbeat, seed.backend)?;
    let mode = rpc::heartbeat_catalog_mode(&heartbeat)?;
    while sessions.len() < total {
        let mut session = with_query(seed, RawBackendSession::declare_identity().0);
        let header =
            rpc::raw_creation_header(session.node_execution_under(seed.coordinator, 1), mode);
        session.creation_header = Some(header.clone());
        sessions.push(session);
        let reply = seed.apply_header(header, "subscribe to an empty node execution")?;
        ensure!(
            outcome(&reply)? == proto::TaskOperationOutcome::Accepted,
            "subscription header failed at {}: {reply:?}",
            sessions.len()
        );
    }
    Ok(())
}
fn cleanup(context: &mut ScenarioContext, sessions: &[RawBackendSession]) -> Result<()> {
    let mut failures = Vec::new();
    for session in sessions {
        match session.release(context) {
            Ok(proto::ReleaseNodeExecutionOutcome::Released) => {}
            other => failures.push(format!("{}: {other:?}", session.query_id.lo)),
        }
    }
    ensure!(failures.is_empty(), "unconfirmed releases: {failures:?}");
    context.action(format!(
        "verified closure of {} distinct subscription node executions",
        sessions.len()
    ));
    Ok(())
}
fn await_observation_usage(
    context: &mut ScenarioContext,
    worker: usize,
    sockets: usize,
    streams: usize,
    deadline: Instant,
) -> Result<()> {
    loop {
        let sample = context.handle().worker_metrics_text(worker)?;
        let connected = super::super::exchange_flow::metric(
            &sample,
            "novarocks_rpc_lane_connections",
            Some(("lane", "observation")),
        )?;
        let used = sample.lines().find_map(|line| line.strip_prefix(
            r#"novarocks_rpc_lane_streams{dimension="used",direction="incoming",lane="observation"} "#
        )).context("missing incoming observation stream count")?.parse::<usize>()?;
        if connected == sockets as u64 && used == streams {
            context.action(format!("BE[{worker}] observed {sockets} authenticated sockets and {streams} active subscription streams"));
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "expected {sockets} sockets and {streams} streams, observed {connected} and {used}"
        );
        wait(context, "observation socket and stream convergence")?;
    }
}

pub(super) fn held_reads(
    owner: &Progress,
    context: &mut ScenarioContext,
    session: &SqlSession,
    token: &str,
    peer: &str,
) -> Result<()> {
    let root = owner.directory.get().context("no probe directory")?;
    let (process, slots, streams): (String, usize, usize) = receive(context, root, "probe-pool")?;
    let coordinator = process
        .parse::<CoordinatorProcessId>()
        .map_err(|_| anyhow::anyhow!("invalid FE identity"))?;
    let workers = context.handle().coordinator_worker_topology()?;
    let row = workers
        .iter()
        .find(|row| {
            row.is_eligible_live()
                && row
                    .verified_process_id()
                    .is_ok_and(|id| id.to_string() == peer)
        })
        .context("unknown filter worker")?;
    let index = (0..WORKERS)
        .find(|i| {
            context
                .handle()
                .rpc_be_endpoint(*i)
                .is_ok_and(|endpoint| Some(endpoint.port()) == row.grpc_port)
        })
        .context("no matching BE")?;
    let deadline = context.deadline();
    let seed = RawBackendSession::establish_declared(
        context,
        index,
        RawBackendSession::declare_identity().0,
        coordinator,
    )?;
    let mut sessions = vec![with_query(&seed, seed.query_id)];
    let result = (|| {
        let total = slots * streams + streams + 1;
        provision(&seed, &mut sessions, total)?;
        let ids = sessions
            .iter()
            .map(|s| (s.query_id.hi, s.query_id.lo))
            .collect::<Vec<_>>();
        send(root, "probe-input", (token, peer, ids))?;
        let (original, extended, active): (BTreeMap<usize, usize>, usize, usize) =
            receive(context, root, "probe-expanded")?;
        ensure!(
            original.keys().copied().eq(0..slots)
                && original.values().all(|&n| n == streams)
                && extended >= slots
                && active == streams,
            "subscription expansion replaced an original slot: {original:?}, extra={extended}, used={active}"
        );
        // Before invalidation all original generations and the extension
        // must be live. The previous SQL also owns one short-read socket.
        await_observation_usage(context, index, slots + 2, total - 1, deadline)?;
        send(root, "probe-replace", token)?;
        let (distribution, replaced, old, new, extra): (
            BTreeMap<usize, usize>,
            usize,
            usize,
            usize,
            usize,
        ) = receive(context, root, "probe-held")?;
        ensure!(
            distribution == original
                && extra == extended
                && distribution.len() == slots
                && distribution.values().all(|&n| n == streams)
                && replaced < slots
                && old < slots * streams
                && extra >= slots
                && new == total - 1,
            "invalid subscription generations"
        );
        await_observation_usage(context, index, slots + 2, total, deadline)?;
        context.action(format!("BE[{index}] returned catch-up on {distribution:?} and replacement of slot {replaced} while original bodies stayed open"));
        let mut reads = Vec::new();
        let mut dials = Vec::new();
        for ordinal in [2, 3] {
            let selected = owner.intent.take(ordinal)?;
            let result = Running::start(context, session.clone(), &selected)?.finish(context)??;
            if ordinal == 2 {
                ensure!(!result.rows.is_empty(), "missing statistics profile")
            } else {
                ensure!(
                    sql::single_integer(&result)? == 1000,
                    "incorrect filtered count"
                )
            }
            dials.extend(read_fe(
                context,
                markers::CONTROL_RPC_SHORT_DIAL,
                &selected,
            )?);
            reads.extend(read_fe(
                context,
                markers::CONTROL_RPC_SHORT_READ,
                &selected,
            )?);
        }
        ensure!(
            dials
                .iter()
                .filter(|line| field(line, "backend").ok() == Some(peer))
                .count()
                == 1,
            "expected one cold dial and reuse on {peer}, got {dials:?}"
        );
        let matched = |method: &str| {
            reads
                .iter()
                .filter(|line| {
                    field(line, "backend").ok() == Some(peer)
                        && field(line, "method").ok() == Some(method)
                        && field(line, "records").is_ok_and(|n| n != "0")
                })
                .count()
        };
        ensure!(
            matched("statistics") > 0 && matched("filter") > 0,
            "missing short read while holding subscriptions: {reads:?}"
        );
        // Base slots plus an extension, replacement and independent short socket.
        await_observation_usage(context, index, slots + 3, total, deadline)?;
        send(root, "probe-read-complete", token)?;
        let progress: Vec<(usize, u64, u64)> = receive(context, root, "probe-progress")?;
        ensure!(
            progress.len() == 3
                && progress[0].0 == old
                && (slots * streams..new).contains(&progress[1].0)
                && progress[2].0 == new
                && progress.iter().all(|(_, before, after)| after > before),
            "missing original subscription progress: {progress:?}"
        );
        let closed: usize = receive(context, root, "probe-exit")?;
        ensure!(closed == total, "fixture did not retire all bodies");
        await_observation_usage(context, index, slots + 1, 0, deadline)?;
        context.action(format!("verified old, extended and replacement streams advanced after short reads: {progress:?}"));
        Ok(())
    })();
    let stop = if root.join("probe-input").exists() {
        (|| {
            if result.is_err() {
                send(root, "probe-cancel", token)?;
            }
            ensure!(
                receive::<bool>(context, root, "probe-stopped")?,
                "FE probe did not stop"
            );
            Ok(())
        })()
    } else {
        Ok(())
    };
    combine(result, combine(stop, cleanup(context, &sessions)))
}
