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

//! Act as a second authorized subscriber on the original role runtime.
//! The runner establishes real, distinct node executions on the chosen BE.
//! This fixture owns every extra streaming body until the runner finishes the independent short reads.
use super::{Action, ControlRpc};
use crate::rpc::{data_runtime::CachedRpcChannel, transport::Client};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, TryStreamExt, stream};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_dev_controls::scope::{ProcessBinding, SessionScope};
use novarocks_execution_types::QueryExecutionId;
use novarocks_proto::{common, novarocks as proto};
use novarocks_rpc_codec::{
    FieldPath,
    operation::{CoveredStatusStreamFact, decode_revision_status_event},
    rpc::{CoordinatorRpcLane, RpcMethod},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    time::Duration,
};
use tokio::{runtime::Handle, time::Instant};
pub(super) trait Probe: Send + Sync {
    fn drive(
        &self,
        scope: &SessionScope,
        root: &Path,
        process: CoordinatorProcessId,
        token: &str,
    ) -> Result<()>;
}

struct Clients {
    handle: Handle,
    peers: BTreeMap<WorkerProcessId, Client>,
}
impl Probe for Clients {
    fn drive(
        &self,
        scope: &SessionScope,
        root: &Path,
        process: CoordinatorProcessId,
        token: &str,
    ) -> Result<()> {
        self.handle.block_on(async {
            let cancellation = root.join("probe-cancel");
            tokio::select! {
                biased;
                _ = scope.cancelled() => Ok(()),
                cancel = published(&cancellation) => cancel.map(|_| ()),
                result = run(root, process, self, token, scope.deadline().into()) => result,
            }
        })
    }
}

impl ControlRpc {
    pub(crate) fn bind_clients(
        &self,
        execution: QueryExecutionId,
        handle: &Handle,
        clients: &BTreeMap<WorkerProcessId, Client>,
    ) -> Result<(), String> {
        if self
            .grant(execution)
            .is_some_and(|grant| grant.target.action == Action::HoldDial)
        {
            // Setup DML can warm observation sockets before the selected scan.
            for client in clients.values() {
                client.retire_short_probe_channel()?;
            }
            let _ = self.1.set(Box::new(Clients {
                handle: handle.clone(),
                peers: clients
                    .iter()
                    .map(|(id, client)| (*id, client.observation_probe()))
                    .collect(),
            }));
        }
        Ok(())
    }
    pub(in crate::test_session) fn drive_probe(&self, scope: &SessionScope) {
        let Some(action) = self
            .0
            .values()
            .find(|grant| grant.target.action == Action::HoldDial)
        else {
            return;
        };
        let Some(root) = action
            .target
            .barrier
            .as_ref()
            .and_then(|path| path.parent())
        else {
            return;
        };
        let ProcessBinding::Coordinator(process) = scope.process() else {
            return;
        };
        // This thread already belongs to the test session and is joined by
        // the role. No transport task or production executor waits here.
        while scope.is_active() {
            if let Some(clients) = self.1.get() {
                let result = clients.drive(scope, root, process, &action.target.token);
                let _ = publish(root, "probe-stopped", serde_json::json!(true));
                if let Err(error) = result {
                    let _ = fs::write(root.join("probe-error"), format!("{error:#}"));
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
async fn published(path: &Path) -> Result<Vec<u8>> {
    while !path.try_exists()? {
        tokio::time::sleep(Duration::from_millis(10)).await
    }
    Ok(fs::read(path)?)
}
fn publish(root: &Path, key: &str, body: serde_json::Value) -> Result<()> {
    let temp = root.join(format!("{key}.tmp"));
    fs::write(&temp, serde_json::to_vec(&body)?)?;
    Ok(fs::rename(temp, root.join(key))?)
}
struct Body {
    index: usize,
    stream: novarocks_coordinator_rpc::subscription::StatusStream,
    channel: CachedRpcChannel,
}
impl Body {
    async fn next(&mut self) -> Result<CoveredStatusStreamFact> {
        let event = self
            .stream
            .message()
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?
            .context("held subscription ended")?;
        Ok(decode_revision_status_event(&event, FieldPath::root("held_status"))?.fact)
    }
}
async fn subscribe(
    client: &Client,
    coordinator: CoordinatorProcessId,
    ids: &[(i64, i64)],
    range: std::ops::Range<usize>,
    deadline: Instant,
    slots: usize,
) -> Result<Vec<Body>> {
    stream::iter(range)
        .map(|index| subscribe_one(client, coordinator, index, ids[index], deadline))
        .buffer_unordered(slots)
        .try_collect()
        .await
}

async fn subscribe_one(
    client: &Client,
    coordinator: CoordinatorProcessId,
    index: usize,
    (hi, lo): (i64, i64),
    deadline: Instant,
) -> Result<Body> {
    let request = proto::SubscribeTaskStatusRequest {
        node_execution: Some(proto::NodeExecutionRef {
            query_execution_id: Some(proto::QueryExecutionId {
                query_id: Some(common::UniqueId { hi, lo }),
                attempt_id: 1,
            }),
            worker_process_id: Some(proto::WorkerProcessId {
                value: client.worker_process_id().to_bytes().to_vec(),
            }),
            coordinator_process_id: Some(proto::CoordinatorProcessId {
                value: coordinator.to_bytes().to_vec(),
            }),
        }),
        generation: 1,
        resume_revision: 0,
    };
    let request = novarocks_rpc_codec::operation::decode_revision_status_subscription(
        &request,
        FieldPath::root("probe_subscription"),
    )?;
    let (stream, channel) = client
        .probe_status(request, deadline)
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let mut body = Body {
        index,
        channel,
        stream,
    };
    ensure!(
        matches!(body.next().await?,CoveredStatusStreamFact::CatchUpComplete(value) if value.generation==1),
        "missing initial catch-up on {index}"
    );
    Ok(body)
}
async fn run(
    root: &Path,
    process: CoordinatorProcessId,
    clients: &Clients,
    token: &str,
    deadline: Instant,
) -> Result<()> {
    use serde_json::json;
    let slots = novarocks_rpc_transport::rpc_lane::coordinator_lane_connections(
        CoordinatorRpcLane::Observation,
    );
    let streams = novarocks_rpc_transport::rpc_lane::RpcLaneChannel::probe_streams();
    let capacity = slots * streams;
    publish(
        root,
        "probe-pool",
        json!([process.to_string(), slots, streams]),
    )?;
    let (nomination, peer, ids): (String, String, Vec<(i64, i64)>) =
        serde_json::from_slice(&published(&root.join("probe-input")).await?)?;
    ensure!(
        nomination == token
            && ids.len() == capacity + streams + 1
            && ids.iter().collect::<BTreeSet<_>>().len() == ids.len(),
        "invalid extra subscription identities"
    );
    let client = clients
        .peers
        .get(
            &peer
                .parse::<WorkerProcessId>()
                .map_err(|_| anyhow::anyhow!("bad worker identity"))?,
        )
        .context("worker outside nominated execution")?;
    let mut bodies = subscribe(client, process, &ids, 0..capacity, deadline, slots).await?;
    let mut counts = BTreeMap::new();
    for body in &bodies {
        let (limit, available) = body.channel.probe_usage();
        ensure!(
            limit == streams && available == 0,
            "subscription channel not full"
        );
        *counts.entry(body.channel.probe_slot()).or_insert(0usize) += 1;
    }
    ensure!(
        counts.len() == slots && counts.values().all(|&n| n == streams),
        "incorrect actual subscription distribution"
    );
    // Reach a genuinely new physical connection while every original
    // position is still occupied. Only then exercise explicit replacement.
    let mut extra = subscribe(
        client,
        process,
        &ids,
        capacity..capacity + streams,
        deadline,
        slots,
    )
    .await?;
    ensure!(
        extra.iter().all(|b| b.channel.probe_slot() >= slots
            && b.channel.same_generation_for_test(&extra[0].channel)
            && b.channel.probe_usage().1 == 0),
        "missing independent subscription extension"
    );
    ensure!(
        bodies
            .iter()
            .all(|b| !b.channel.is_retired() && b.channel.probe_usage().1 == 0),
        "an original stream retired during expansion"
    );
    publish(
        root,
        "probe-expanded",
        json!([counts, extra[0].channel.probe_slot(), extra.len()]),
    )?;
    let replace: String = serde_json::from_slice(&published(&root.join("probe-replace")).await?)?;
    ensure!(replace == token, "foreign subscription replacement");
    // The role scope and probe-cancel race the entire run, including this
    // handoff. Cancellation drops every held body before probe-stopped.
    let old = bodies[0].channel.clone();
    ensure!(
        client.invalidate_channel_if_current(RpcMethod::SubscribeTaskStatus, &old),
        "original channel not installed"
    );
    let mut new = subscribe(
        client,
        process,
        &ids,
        capacity + streams..ids.len(),
        deadline,
        slots,
    )
    .await?;
    ensure!(
        new.iter()
            .all(|b| b.channel.probe_slot() == old.probe_slot()
                && !b.channel.same_generation_for_test(&old)),
        "replacement did not use the retired slot"
    );
    client
        .retire_short_probe_channel()
        .map_err(anyhow::Error::msg)?;
    // The replacement has room for the real SQL status subscription. Keep all
    // original streams alive, including those on the replaced generation.
    publish(
        root,
        "probe-held",
        json!([
            counts,
            old.probe_slot(),
            bodies[0].index,
            new[0].index,
            extra[0].channel.probe_slot()
        ]),
    )?;
    let token_received: String =
        serde_json::from_slice(&published(&root.join("probe-read-complete")).await?)?;
    ensure!(token_received == token, "foreign probe completion");
    // Drain buffered heartbeats and demand fresh progress from the old,
    // expanded and replacement generation after the short reads finish.
    let mut progress = Vec::new();
    for body in [&mut bodies[0], &mut extra[0], &mut new[0]] {
        let mut prior = 0;
        loop {
            let next = futures::poll!(Box::pin(body.next()));
            let std::task::Poll::Ready(event) = next else {
                break;
            };
            let CoveredStatusStreamFact::Bookmark(b) = event? else {
                anyhow::bail!("unexpected task on a header-only node execution")
            };
            ensure!(b.generation == 1 && b.sequence > prior, "stale bookmark");
            prior = b.sequence;
        }
        let CoveredStatusStreamFact::Bookmark(b) = body.next().await? else {
            anyhow::bail!("expected bookmark on held subscription")
        };
        ensure!(
            b.generation == 1 && b.sequence > prior,
            "original subscription did not advance"
        );
        progress.push((body.index, prior, b.sequence));
    }
    drop((bodies, old, extra, new));
    publish(root, "probe-progress", json!(progress))?;
    publish(root, "probe-exit", json!(ids.len()))
}
