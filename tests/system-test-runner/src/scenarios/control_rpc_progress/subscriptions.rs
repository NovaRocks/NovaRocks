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

//! Distinct Task-free participations for the authorized FE observation fixture.
use super::*;
use crate::scenarios::{
    rpc,
    task_creation::{RawBackendSession, outcome, quiesce_session, receipt_verdict},
};
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_proto::{common, novarocks as proto};
use novarocks_rpc_codec::TransportBudget;
use proto::task_operation_verdict::Ack;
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
        index: seed.index,
        connector: seed.connector.clone(),
        control_connector: seed.control_connector.clone(),
        authorization: seed.authorization.clone(),
        backend: seed.backend,
        coordinator: seed.coordinator,
        query_id,
        establish_request: None,
        original_deadline: seed.original_deadline,
    }
}
fn receipts(
    response: rpc::RawUnaryResponse<proto::ApplyTaskOperationsResponse>,
    envelopes: Vec<Option<proto::TaskOperationEnvelope>>,
) -> Result<Vec<proto::TaskOperationReceipt>> {
    ensure!(
        response.grpc_status == 0,
        "subscription setup gRPC {}: {:?}",
        response.grpc_status,
        response.grpc_message
    );
    let replies = response.message.context("missing reply")?.receipts;
    ensure!(
        replies.len() == envelopes.len(),
        "wrong subscription setup reply count"
    );
    for (reply, expected) in replies.iter().zip(envelopes) {
        let id = expected.context("missing operation envelope")?.operation_id;
        ensure!(
            id.is_some() && reply.operation_id == id,
            "subscription setup operation mismatch"
        );
    }
    Ok(replies)
}
fn apply(
    seed: &RawBackendSession,
    operations: Vec<proto::TaskOperation>,
) -> Result<Vec<proto::TaskOperationReceipt>> {
    let ids = operations.iter().map(|op| op.envelope.clone()).collect();
    receipts(
        rpc::raw_apply_task_operations_until(
            &seed.connector,
            &seed.authorization,
            operations,
            seed.original_deadline,
        )?,
        ids,
    )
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
    let epoch = heartbeat
        .admission_epoch_capability
        .context("missing admission epoch")?;
    while sessions.len() < total {
        let n = (total - sessions.len()).min(TransportBudget::DEFAULT.max_batch_items());
        let next = (0..n)
            .map(|_| with_query(seed, RawBackendSession::declare_identity().0))
            .collect::<Vec<_>>();
        let acquire = next
            .iter()
            .map(|session| {
                rpc::raw_acquire_admission_ticket(
                    session.participation_under(seed.coordinator, 1),
                    epoch.clone(),
                )
            })
            .collect();
        let tickets = apply(seed, acquire)?;
        let establish = next
            .iter()
            .zip(&tickets)
            .map(|(session, reply)| {
                let Some(Ack::ParticipationAdmissionTicket(ticket)) = &receipt_verdict(reply)?.ack
                else {
                    bail!("missing ticket at {}: {reply:?}", sessions.len())
                };
                Ok(rpc::raw_establish(
                    session.participation_under(seed.coordinator, 1),
                    ticket
                        .ticket_id
                        .clone()
                        .context("ticket omitted identity")?,
                    mode,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let established = apply(seed, establish)?;
        let mut rejected = None;
        for (session, reply) in next.into_iter().zip(established) {
            if outcome(&reply)? == proto::TaskOperationOutcome::Accepted {
                sessions.push(session)
            } else {
                rejected = Some(reply)
            }
        }
        ensure!(
            rejected.is_none(),
            "subscription establishment failed at {}: {rejected:?}",
            sessions.len()
        );
    }
    Ok(())
}
fn lifecycle_batch(
    seed: &RawBackendSession,
    ops: Vec<proto::TaskControlOperation>,
) -> Result<Vec<proto::TaskOperationReceipt>> {
    let ids = ops.iter().map(|op| op.envelope.clone()).collect();
    receipts(
        rpc::raw_unary_response_until(
            &seed.control_connector,
            "/novarocks.NovaRocksGrpc/ApplyTaskControlOperations",
            &seed.authorization,
            proto::ApplyTaskControlOperationsRequest {
                response_max_bytes: rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
                operations: ops,
            },
            seed.original_deadline,
        )?,
        ids,
    )
}
fn cleanup(context: &mut ScenarioContext, sessions: &[RawBackendSession]) -> Result<()> {
    use proto::task_control_operation::Control;
    for chunk in sessions.chunks(TransportBudget::DEFAULT.max_batch_items()) {
        let controls = |release: bool| {
            chunk
                .iter()
                .map(|s| {
                    let participation = Some(s.participation_under(s.coordinator, 1));
                    proto::TaskControlOperation {
                        envelope: Some(rpc::raw_operation_envelope(1000)),
                        control: Some(if release {
                            Control::ReleaseParticipation(proto::ReleaseParticipationRequest {
                                participation,
                            })
                        } else {
                            Control::QuiesceParticipation(proto::QuiesceParticipationRequest {
                                participation,
                            })
                        }),
                    }
                })
                .collect()
        };
        for reply in lifecycle_batch(&chunk[0], controls(false))? {
            ensure!(
                matches!(&receipt_verdict(&reply)?.ack,Some(Ack::QuiesceParticipation(q)) if q.fence_revision!=0 && q.accepted_count==0),
                "missing subscription fence: {reply:?}"
            );
        }
        let mut requests: Vec<proto::TaskControlOperation> = controls(true);
        while !requests.is_empty() {
            let replies = lifecycle_batch(&chunk[0], requests.clone())?;
            let mut pending = vec![];
            for (request, reply) in requests.into_iter().zip(replies) {
                let Some(Ack::ReleaseParticipation(released)) = &receipt_verdict(&reply)?.ack
                else {
                    bail!("missing release: {reply:?}")
                };
                match proto::ReleaseParticipationOutcome::try_from(released.outcome)? {
                    proto::ReleaseParticipationOutcome::Released => {}
                    proto::ReleaseParticipationOutcome::NotReady => pending.push(request),
                    other => bail!("unconfirmed release: {other:?}"),
                }
            }
            requests = pending;
            if !requests.is_empty() {
                wait(context, "subscription release")?
            }
        }
    }
    context.action(format!(
        "verified fencing and release of {} distinct subscription participations",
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
    // raw_establish grants 30 s. Waiting past the first lease would make
    // this a test of expiry, and would consume the cleanup deadline.
    let lease_end = Instant::now() + Duration::from_secs(30);
    let seed = RawBackendSession::establish_declared(
        context,
        index,
        RawBackendSession::declare_identity().0,
        coordinator,
    )?;
    let mut sessions = vec![with_query(&seed, seed.query_id)];
    let result = (|| {
        let total = slots * streams + streams - 1;
        provision(&seed, &mut sessions, total)?;
        let ids = sessions
            .iter()
            .map(|s| (s.query_id.hi, s.query_id.lo))
            .collect::<Vec<_>>();
        send(root, "probe-input", (token, peer, ids))?;
        while !root.join("probe-held").try_exists()? && !root.join("probe-error").try_exists()? {
            ensure!(
                Instant::now() < lease_end,
                "subscriptions did not open within the original lease"
            );
            wait(context, "opening held subscriptions")?;
        }
        let (distribution, replaced, old, new): (BTreeMap<usize, usize>, usize, usize, usize) =
            receive(context, root, "probe-held")?;
        ensure!(
            distribution.len() == slots
                && distribution.values().all(|&n| n == streams)
                && replaced < slots
                && old < slots * streams
                && new >= slots * streams
                && new < total,
            "invalid subscription generations"
        );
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
        // All original slots, one replacement and one independent short socket.
        await_observation_usage(context, index, slots + 2, total, lease_end)?;
        let fences = [
            quiesce_session(&sessions[old])?.fence_revision,
            quiesce_session(&sessions[new])?.fence_revision,
        ];
        send(root, "probe-fences", fences)?;
        let closed: usize = receive(context, root, "probe-exit")?;
        ensure!(closed == total, "fixture did not retire all bodies");
        await_observation_usage(context, index, slots + 1, 0, lease_end)?;
        context.action(format!("observed both matched Quiesce fences {fences:?} on the old and replacement streams after the short reads"));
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
