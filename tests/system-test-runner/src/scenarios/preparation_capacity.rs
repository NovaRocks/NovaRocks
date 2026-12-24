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

//! Temporary preparation ownership through the authenticated RPC listener.

use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use std::fs;

use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_proto::novarocks as proto;

use super::direct_execution_controls::{
    DirectIntent, DirectIntentOwner, close_hold, read_marker, release_hold,
};
use super::rpc::raw_apply_task_operations_until;
use super::task_creation::{
    RawBackendSession, RawCreate, await_installed, ensure_accepted,
    observe_all_canceled_and_stopped, observe_task_terminal_and_stopped, outcome,
    raw_create_identity, receipt_verdict, release_session, session_control,
};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};

const REQUIRED_BACKENDS: usize = 3;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(PreparationCapacity {
            bytes: false,
            intent: DirectIntentOwner::default(),
        }),
        Box::new(PreparationCapacity {
            bytes: true,
            intent: DirectIntentOwner::default(),
        }),
        Box::new(PreparationInterleaving {
            same_batch: false,
            intent: DirectIntentOwner::default(),
        }),
        Box::new(PreparationInterleaving {
            same_batch: true,
            intent: DirectIntentOwner::default(),
        }),
    ]
}

struct PreparationCapacity {
    bytes: bool,
    intent: DirectIntentOwner,
}

impl Scenario for PreparationCapacity {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.preparation")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "selected Task preparation capacity and original FIFO or byte rendezvous",
            ))
    }

    fn name(&self) -> &'static str {
        if self.bytes {
            "task-creation/preparation-byte-capacity"
        } else {
            "task-creation/preparation-fifo-capacity"
        }
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let targets = if self.bytes {
            (1..=32).map(|task| (0, 0, Some(task))).collect::<Vec<_>>()
        } else {
            vec![
                (0, 0, Some(1)),
                (0, 0, Some(2)),
                (0, 1, Some(1)),
                (0, 0, Some(3)),
                (0, 2, Some(1)),
                (0, 1, Some(2)),
                (0, 2, Some(2)),
                (0, 2, Some(3)),
            ]
        };
        Ok(Some(self.intent.freeze(
            "preparation-hold",
            if self.bytes { 1 } else { 3 },
            &targets,
            true,
            cluster_size,
            deadline,
        )?))
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Sidecar,
            "novarocks.runtime.task-preparation-max-workers",
            "1",
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "preparation evidence requires 1FE+3BE"
        );
        let intent = self.intent.get()?;
        ensure!(
            context.deadline() == intent.deadline,
            "Preparation deadline changed after freeze"
        );
        let mut gate = PreparationRendezvous::bind(intent.token(0)?)?;
        if self.bytes {
            byte_capacity(context, &mut gate, &intent)
        } else {
            fifo_capacity(context, &mut gate, &intent)
        }
    }
}

struct PreparationInterleaving {
    same_batch: bool,
    intent: DirectIntentOwner,
}

impl Scenario for PreparationInterleaving {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.preparation")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "selected same-batch or cross-backend Task preparation rendezvous",
            ))
    }

    fn name(&self) -> &'static str {
        if self.same_batch {
            "task-creation/preparation-same-batch-fast-slow"
        } else {
            "task-creation/preparation-cross-backend-nonparking"
        }
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let targets = if self.same_batch {
            vec![(0, 0, Some(1)), (0, 0, Some(2))]
        } else {
            vec![
                (0, 0, Some(1)),
                (1, 0, Some(2)),
                (1, 1, Some(1)),
                (0, 1, Some(2)),
            ]
        };
        Ok(Some(self.intent.freeze(
            "preparation-hold",
            if self.same_batch { 1 } else { 2 },
            &targets,
            true,
            cluster_size,
            deadline,
        )?))
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Sidecar,
            "novarocks.runtime.task-preparation-max-workers",
            "2",
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "preparation evidence requires 1FE+3BE"
        );
        let intent = self.intent.get()?;
        ensure!(
            context.deadline() == intent.deadline,
            "Preparation deadline changed after freeze"
        );
        let mut first = PreparationRendezvous::bind(intent.token(0)?)?;
        if self.same_batch {
            same_batch(context, &mut first, &intent)
        } else {
            let mut second = PreparationRendezvous::bind(intent.token(1)?)?;
            cross_backend(context, &mut first, &mut second, &intent)
        }
    }
}

fn connect_declared(
    context: &mut ScenarioContext,
    intent: &DirectIntent,
    query_index: usize,
    backend_index: usize,
) -> Result<RawBackendSession> {
    let query = intent
        .queries
        .get(query_index)
        .context("query outside frozen Preparation set")?;
    let session = RawBackendSession::connect(
        context,
        backend_index,
        Some((query.query_id, query.coordinator)),
        None,
    )?;
    intent.verify_worker(backend_index, session.backend)?;
    Ok(session)
}

fn first_receiver(session: &RawBackendSession, create: &RawCreate) -> Result<()> {
    let receipt = session.first_create(create.operation())?;
    ensure!(
        outcome(&receipt)? == proto::TaskOperationOutcome::Accepted
            && matches!(&receipt_verdict(&receipt)?.ack,Some(proto::task_operation_verdict::Ack::CreateTask(ack)) if ack.identity==Some(raw_create_identity(create))),
        "wrong first receiver: {receipt:?}"
    );
    Ok(())
}
fn assert_still_preparing(session: &RawBackendSession, create: &RawCreate) -> Result<()> {
    let receipt = session.apply(create.operation(), "replay held preparation identity")?;
    ensure!(
        outcome(&receipt)? == proto::TaskOperationOutcome::Idempotent,
        "held entity was not replayed by identity: {receipt:?}"
    );
    let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
        receipt_verdict(&receipt)?.ack.clone()
    else {
        bail!("held replay omitted Create acknowledgement");
    };
    let status = ack.current_status.context("held replay omitted status")?;
    ensure!(
        status.installed == Some(false) && status.state == proto::TaskState::Planned as i32,
        "held slow task was installed or stopped: {status:?}"
    );
    Ok(())
}

fn cross_backend(
    context: &mut ScenarioContext,
    gate0: &mut PreparationRendezvous,
    gate1: &mut PreparationRendezvous,
    intent: &DirectIntent,
) -> Result<()> {
    // Exercise both target orders. The later target finishes before the first
    // target releases its preparation worker, without bypassing either FIFO.
    for (query_index, order) in [[0, 1], [1, 0]].into_iter().enumerate() {
        let slow = connect_declared(context, intent, query_index, order[0])?;
        let fast = connect_declared(context, intent, query_index, order[1])?;
        let slow_create = receiver(&slow, 1);
        let fast_create = receiver(&fast, 2);
        let (slow_gate, fast_gate) = if order[0] == 0 {
            (&mut *gate0, &mut *gate1)
        } else {
            (&mut *gate1, &mut *gate0)
        };
        first_receiver(&slow, &slow_create)?;
        slow_gate.await_entered(context, &slow, &slow_create)?;
        first_receiver(&fast, &fast_create)?;
        fast_gate.await_entered(context, &fast, &fast_create)?;
        fast_gate.release()?;
        await_installed(context, &fast, &fast_create)?;
        await_snapshot_at(context, order[1], 0, 0, 0)?;
        assert_still_preparing(&slow, &slow_create)?;
        let held = await_snapshot_at(context, order[0], 1, 0, 1)?;
        ensure!(held.bytes > 0, "held first target lost its input charge");
        context.action(format!("S2 submit order BE{} -> BE{}: later exact Task {} Installed while first Task {} remained Preparing with one charged worker/position and {} bytes",
            order[0], order[1], fast_create.task_id, slow_create.task_id, held.bytes));
        slow_gate.release()?;
        await_installed(context, &slow, &slow_create)?;
        await_snapshot_at(context, order[0], 0, 0, 0)?;
        finish(context, &slow, &[slow_create])?;
        finish(context, &fast, &[fast_create])?;
    }
    gate0.ensure_no_pending()?;
    gate1.ensure_no_pending()?;
    Ok(())
}

fn same_batch(
    context: &mut ScenarioContext,
    gate: &mut PreparationRendezvous,
    intent: &DirectIntent,
) -> Result<()> {
    let session = connect_declared(context, intent, 0, 0)?;
    let slow_create = receiver(&session, 1);
    let fast_create = receiver(&session, 2);
    let header = session
        .creation_header
        .clone()
        .context("missing preparation header")?;
    let receipt = session.apply_header(header, "admit one NodeExecution for both Tasks")?;
    ensure!(
        outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
        "unexpected NodeExecution header receipt: {receipt:?}"
    );
    let operations = vec![slow_create.operation(), fast_create.operation()];
    let operation_ids = operations
        .iter()
        .map(|operation| {
            operation
                .envelope
                .as_ref()
                .and_then(|envelope| envelope.operation_id.clone())
        })
        .collect::<Vec<_>>();
    let response = raw_apply_task_operations_until(
        &session.connector,
        &session.authorization,
        operations,
        intent.deadline,
    )?;
    ensure!(
        response.grpc_status == 0,
        "same ApplyBatch failed at the Boundary: {:?} {:?}",
        response.grpc_status,
        response.grpc_message
    );
    let response = response
        .message
        .context("same ApplyBatch omitted response body")?;
    ensure!(
        response.receipts.len() == 2,
        "same ApplyBatch omitted a receipt: {response:?}"
    );
    for ((receipt, operation_id), create) in response
        .receipts
        .iter()
        .zip(operation_ids)
        .zip([&slow_create, &fast_create])
    {
        ensure!(
            receipt.operation_id == operation_id
                && outcome(receipt)? == proto::TaskOperationOutcome::Accepted,
            "same ApplyBatch did not promptly accept the exact ordered item: {receipt:?}"
        );
        let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
            &receipt_verdict(receipt)?.ack
        else {
            bail!("same ApplyBatch omitted the Create acknowledgement");
        };
        ensure!(
            ack.identity == Some(raw_create_identity(create))
                && ack
                    .current_status
                    .as_ref()
                    .is_some_and(|status| status.installed == Some(false)),
            "batch acknowledgement changed identity or installed before held preparation: {ack:?}"
        );
    }
    let mut held_slow = None;
    let mut held_fast = None;
    for _ in 0..2 {
        let (marker, stream) = gate.capture(context)?;
        if marker == gate.marker(&session, &slow_create) {
            ensure!(held_slow.is_none(), "slow preparation entered twice");
            held_slow = Some(PreparationHold(Some(stream), context.deadline()));
        } else if marker == gate.marker(&session, &fast_create) {
            ensure!(held_fast.is_none(), "fast preparation entered twice");
            held_fast = Some(PreparationHold(Some(stream), context.deadline()));
        } else {
            bail!("same batch preparation entered an unrelated identity: {marker:?}");
        }
    }
    let mut held_slow = held_slow.context("slow batch item did not enter")?;
    let mut held_fast = held_fast.context("fast batch item did not enter")?;
    // The two exact preparation threads are inside the gate at the same
    // time. The order in which the listener accepted them is immaterial.
    let full = await_snapshot(context, 2, 0, 2)?;
    context.action(format!(
        "BE {} query {}:{}:1 held Tasks 1 and 2 in preparation concurrently with {full:?}",
        session.backend, session.query_id.hi, session.query_id.lo
    ));
    ensure!(
        full.worker_limit == 2 && full.bytes > 0,
        "same batch did not use two charged workers: {full:?}"
    );
    held_fast.release()?;
    await_installed(context, &session, &fast_create)?;
    assert_still_preparing(&session, &slow_create)?;
    let remaining = await_snapshot(context, 1, 0, 1)?;
    ensure!(
        remaining.bytes > 0 && remaining.bytes < full.bytes,
        "fast exit returned the wrong input charges: full={full:?}, remaining={remaining:?}"
    );
    context.action(format!("The batch accepted both Tasks in order. Task 2 installed while Task 1 was still preparing. Charged positions and workers fell from two to one and bytes from {} to {}.", full.bytes, remaining.bytes));
    held_slow.release()?;
    await_installed(context, &session, &slow_create)?;
    await_snapshot(context, 0, 0, 0)?;
    finish(context, &session, &[slow_create, fast_create])?;
    context
        .action("Both Tasks installed and reported Canceled with final counters after one Release");
    gate.ensure_no_pending()?;
    Ok(())
}

struct PreparationHold(Option<UnixStream>, Instant);
impl PreparationHold {
    fn release(&mut self) -> Result<()> {
        release_hold(
            self.0
                .as_mut()
                .context("preparation hold already released")?,
            self.1,
        )?;
        self.0 = None;
        Ok(())
    }
}
impl Drop for PreparationHold {
    fn drop(&mut self) {
        if let Some(stream) = &mut self.0 {
            close_hold(stream);
        }
    }
}

fn receiver(session: &RawBackendSession, id: u32) -> RawCreate {
    let mut create = RawCreate::values(session, id);
    create.pipeline_dop = 1;
    create.exchange_input = true;
    create
}

fn fifo_capacity(
    context: &mut ScenarioContext,
    gate: &mut PreparationRendezvous,
    intent: &DirectIntent,
) -> Result<()> {
    let a = connect_declared(context, intent, 0, 0)?;
    let b = connect_declared(context, intent, 1, 0)?;
    let a1 = receiver(&a, 1);
    let a2 = receiver(&a, 2);
    let b1 = receiver(&b, 1);
    first_receiver(&a, &a1)?;
    gate.await_entered(context, &a, &a1)?;
    ensure_accepted(&a, &a2)?;
    first_receiver(&b, &b1)?;
    let a3 = receiver(&a, 3);
    let b2 = receiver(&b, 2);
    ensure_accepted(&a, &a3)?;
    ensure_accepted(&b, &b2)?;
    let full = await_snapshot(context, 5, 4, 1)?;
    ensure!(
        full.worker_limit == 1 && full.bytes > 0 && full.waiting == full.queued,
        "incorrect held and queued jobs: {full:?}"
    );
    let mut bytes = full.bytes;
    for (remaining, (session, task, next)) in [
        (4, (&a, &a1, Some((&a, &a2)))),
        (3, (&a, &a2, Some((&b, &b1)))),
        (2, (&b, &b1, Some((&a, &a3)))),
        (1, (&a, &a3, Some((&b, &b2)))),
        (0, (&b, &b2, None)),
    ] {
        gate.release()?;
        if let Some((target, create)) = next {
            gate.await_entered(context, target, create)?;
        }
        await_installed(context, session, task)?;
        let workers = usize::from(remaining != 0);
        let sample = await_snapshot(context, remaining, remaining - workers, workers)?;
        ensure!(
            sample.bytes < bytes,
            "Installed Task retained preparation input"
        );
        bytes = sample.bytes;
    }
    finish(context, &a, &[a1, a2, a3])?;
    finish(context, &b, &[b1, b2])?;
    context.action("One physical worker accepted five jobs across two NodeExecutions and installed A1, A2, B1, A3, B2 in order. Input bytes decreased at each real exit.");

    let canceled = connect_declared(context, intent, 2, 0)?;
    let first = receiver(&canceled, 1);
    let queued = receiver(&canceled, 2);
    first_receiver(&canceled, &first)?;
    gate.await_entered(context, &canceled, &first)?;
    let running = await_snapshot(context, 1, 0, 1)?;
    ensure_accepted(&canceled, &queued)?;
    let held = await_snapshot(context, 2, 1, 1)?;
    let identities = [raw_create_identity(&first), raw_create_identity(&queued)];
    let cancel = session_control(
        &canceled,
        proto::task_control_operation::Control::CancelTask(proto::CancelTaskRequest {
            identity: Some(identities[1].clone()),
            reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
        }),
    )?;
    ensure!(
        outcome(&cancel)? == proto::TaskOperationOutcome::Accepted
            && matches!(receipt_verdict(&cancel)?.ack.as_ref(),
                Some(proto::task_operation_verdict::Ack::CancelTask(status))
                if status.identity.as_ref() == Some(&identities[1])),
        "queued Task cancellation was not accepted: {cancel:?}"
    );
    let after_cancel = await_snapshot(context, 1, 0, 1)?;
    ensure!(
        after_cancel.bytes == running.bytes && running.bytes < held.bytes,
        "canceling Task 2 must return only its queued input: {running:?}, {held:?}, {after_cancel:?}"
    );
    observe_task_terminal_and_stopped(
        context,
        &canceled,
        &identities[1],
        proto::TaskState::Canceled,
    )?;
    assert_still_preparing(&canceled, &first)?;
    context.action(format!("Queued Task 2 stopped before Release with Task 1 still held. Preparation changed from {held:?} to {after_cancel:?}"));
    let closure = release_session(&canceled)?;
    ensure!(
        closure.0 == proto::TaskOperationOutcome::Accepted,
        "Release failed to seal the remaining preparation"
    );
    let after_release = await_snapshot(context, 1, 0, 1)?;
    ensure!(
        after_release.bytes == running.bytes,
        "Release refunded the running input while its worker remained held"
    );
    ensure!(
        outcome(&canceled.apply(
            receiver(&canceled, 3).operation(),
            "Create after held Release"
        )?)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt,
        "Release reopened preparation admission"
    );
    gate.release()?;
    await_snapshot(context, 0, 0, 0)?;
    gate.ensure_no_pending()?;
    observe_all_canceled_and_stopped(context, &canceled, &identities)?;
    context.action("Release preserved the running input until actual exit. Both Tasks stopped and the queued Task never entered the host.");
    Ok(())
}

fn byte_capacity(
    context: &mut ScenarioContext,
    gate: &mut PreparationRendezvous,
    intent: &DirectIntent,
) -> Result<()> {
    let session = connect_declared(context, intent, 0, 0)?;
    let first = receiver(&session, 1);
    first_receiver(&session, &first)?;
    gate.await_entered(context, &session, &first)?;
    let running = await_snapshot(context, 1, 0, 1)?;
    let mut accepted = vec![first];
    for number in 2..=32 {
        let next = receiver(&session, number);
        ensure_accepted(&session, &next)?;
        accepted.push(next);
    }
    let full = await_snapshot(context, accepted.len(), accepted.len() - 1, 1)?;
    ensure!(
        full.bytes > running.bytes && running.bytes > 0 && full.waiting == full.queued,
        "queued inputs must add to the held preparation charge: {full:?}"
    );
    let closure = release_session(&session)?;
    let identities = accepted.iter().map(raw_create_identity).collect::<Vec<_>>();
    ensure!(
        closure.0 == proto::TaskOperationOutcome::Accepted,
        "Release failed to seal accepted identities"
    );
    let canceled = await_snapshot(context, 1, 0, 1)?;
    ensure!(
        canceled.bytes == running.bytes && running.bytes < full.bytes,
        "queued input charges outlived withdrawal or running input was released too early"
    );
    context.action(format!("Release withdrew all {} queued Tasks while Task 1 retained its original {} bytes. Preparation changed from {full:?} to {canceled:?}", accepted.len() - 1, running.bytes));
    gate.release()?;
    await_snapshot(context, 0, 0, 0)?;
    gate.ensure_no_pending()?;
    observe_all_canceled_and_stopped(context, &session, &identities)?;
    context.action(format!("All {} Tasks reported cancellation and actual stop. The original {} input bytes were returned.", accepted.len(), full.bytes));
    Ok(())
}

fn finish(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    creates: &[RawCreate],
) -> Result<()> {
    let closure = release_session(session)?;
    let identities = creates.iter().map(raw_create_identity).collect::<Vec<_>>();
    ensure!(
        closure.0 == proto::TaskOperationOutcome::Accepted,
        "receiver was not closed"
    );
    observe_all_canceled_and_stopped(context, session, &identities)?;
    Ok(())
}

#[derive(Debug)]
pub(super) struct Snapshot {
    pub(super) positions: usize,
    pub(super) waiting: usize,
    pub(super) queued: usize,
    pub(super) workers: usize,
    pub(super) worker_limit: usize,
    pub(super) bytes: usize,
}

fn scrape(context: &mut ScenarioContext, index: usize) -> Result<Option<Snapshot>> {
    let port = context.handle().runtime().be[index].http;
    let body = reqwest::blocking::Client::builder()
        .timeout(
            context
                .remaining("read preparation owner metrics")?
                .min(Duration::from_secs(3)),
        )
        .build()?
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .header("X-Trino-User", "observer")
        .send()?
        .error_for_status()?
        .text()?;
    parse_snapshot(&body)
}

fn parse_snapshot(body: &str) -> Result<Option<Snapshot>> {
    let metric_sample = |name: &str| -> Result<usize> {
        let value = body
            .lines()
            .find_map(|line| {
                line.strip_prefix(name)
                    .and_then(|tail| tail.strip_prefix(' '))
            })
            .with_context(|| format!("missing owner sample {name}"))?;
        Ok(value.trim().parse()?)
    };
    match metric_sample("novarocks_task_preparation_snapshot_available")? {
        0 => {
            ensure!(
                !body
                    .lines()
                    .any(|line| line.starts_with("novarocks_task_preparation{")),
                "unavailable preparation snapshot published owner samples"
            );
            return Ok(None);
        }
        1 => {}
        value => bail!("invalid preparation snapshot availability: {value}"),
    }
    let sample = |resource: &str, dimension: &str| -> Result<usize> {
        metric_sample(&format!(
            "novarocks_task_preparation{{dimension=\"{dimension}\",resource=\"{resource}\"}}"
        ))
    };
    Ok(Some(Snapshot {
        positions: sample("positions", "used")?,
        waiting: sample("waiting", "used")?,
        queued: sample("queued_positions", "used")?,
        workers: sample("workers", "used")?,
        worker_limit: sample("workers", "limit")?,
        bytes: sample("bytes", "used")?,
    }))
}

fn await_snapshot(
    context: &mut ScenarioContext,
    positions: usize,
    queued: usize,
    workers: usize,
) -> Result<Snapshot> {
    await_snapshot_at(context, 0, positions, queued, workers)
}

pub(super) fn await_snapshot_at(
    context: &mut ScenarioContext,
    index: usize,
    positions: usize,
    queued: usize,
    workers: usize,
) -> Result<Snapshot> {
    loop {
        if let Some(snapshot) = scrape(context, index)?
            && snapshot.waiting == queued
            && (snapshot.positions, snapshot.queued, snapshot.workers)
                == (positions, queued, workers)
        {
            ensure!(
                snapshot.workers <= snapshot.worker_limit,
                "owner exceeded configured preparation charge limits: {snapshot:?}"
            );
            if positions == 0 {
                ensure!(
                    snapshot.bytes == 0 && snapshot.waiting == 0,
                    "exited jobs leaked temporary byte/NodeExecution charges: {snapshot:?}"
                );
            }
            return Ok(snapshot);
        }
        thread::sleep(
            context
                .remaining("await exact preparation owner conservation")?
                .min(Duration::from_millis(10)),
        );
    }
}

struct PreparationRendezvous {
    deadline: Option<Instant>,
    path: PathBuf,
    listener: UnixListener,
    stream: Option<UnixStream>,
    token: String,
}
impl PreparationRendezvous {
    fn bind(token: &str) -> Result<Self> {
        let path =
            novarocks_dev_controls::registry_hold_socket_path(token).map_err(anyhow::Error::msg)?;
        let listener = UnixListener::bind(&path)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            deadline: None,
            path,
            listener,
            stream: None,
            token: token.into(),
        })
    }
    fn await_entered(
        &mut self,
        context: &mut ScenarioContext,
        session: &RawBackendSession,
        create: &RawCreate,
    ) -> Result<()> {
        let (marker, stream) = self.capture(context)?;
        ensure!(
            marker == self.marker(session, create),
            "preparation FIFO/identity changed: {marker:?}"
        );
        self.stream = Some(stream);
        self.deadline = Some(context.deadline());
        Ok(())
    }
    fn marker(&self, session: &RawBackendSession, create: &RawCreate) -> String {
        format!(
            "NTP1 {} {} {} 1 1 {} {}\n",
            session.backend, session.query_id.hi, session.query_id.lo, create.task_id, self.token
        )
    }
    fn capture(&self, context: &mut ScenarioContext) -> Result<(String, UnixStream)> {
        let deadline = context
            .deadline()
            .min(Instant::now() + Duration::from_secs(10));
        let (mut stream, _) = loop {
            match self.listener.accept() {
                Ok(stream) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    ensure!(
                        Instant::now() < deadline,
                        "post-Accepted preparation rendezvous did not enter"
                    );
                    thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error.into()),
            }
        };
        let marker = read_marker(&mut stream, deadline)?;
        stream.set_write_timeout(Some(context.remaining("release preparation hold")?))?;
        Ok((marker, stream))
    }

    fn ensure_no_pending(&self) -> Result<()> {
        match self.listener.accept() {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(()),
            Ok(_) => bail!("a canceled queued preparation entered the backend host"),
            Err(error) => Err(error.into()),
        }
    }

    fn release(&mut self) -> Result<()> {
        release_hold(
            self.stream
                .as_mut()
                .context("preparation hold never entered")?,
            self.deadline
                .context("preparation hold lacks original deadline")?,
        )?;
        self.stream = None;
        Ok(())
    }
}
impl Drop for PreparationRendezvous {
    fn drop(&mut self) {
        if let Some(stream) = &mut self.stream {
            close_hold(stream);
        }
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::parse_snapshot;

    #[test]
    fn unavailable_owner_snapshot_is_explicitly_pending() {
        assert!(
            parse_snapshot("novarocks_task_preparation_snapshot_available 0\n")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn available_owner_snapshot_requires_owner_samples() {
        let error =
            parse_snapshot("novarocks_task_preparation_snapshot_available 1\n").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("missing owner sample novarocks_task_preparation{")
        );
    }

    #[test]
    fn available_owner_snapshot_preserves_nonzero_samples_and_limits() {
        let snapshot = parse_snapshot(concat!(
            "novarocks_task_preparation_snapshot_available 1\n",
            "novarocks_task_preparation{dimension=\"used\",resource=\"positions\"} 3\n",
            "novarocks_task_preparation{dimension=\"used\",resource=\"waiting\"} 2\n",
            "novarocks_task_preparation{dimension=\"used\",resource=\"queued_positions\"} 2\n",
            "novarocks_task_preparation{dimension=\"used\",resource=\"workers\"} 1\n",
            "novarocks_task_preparation{dimension=\"limit\",resource=\"workers\"} 4\n",
            "novarocks_task_preparation{dimension=\"used\",resource=\"bytes\"} 1234\n",
        ))
        .unwrap()
        .expect("available exact owner snapshot");
        assert_eq!(snapshot.positions, 3);
        assert_eq!(snapshot.waiting, 2);
        assert_eq!(snapshot.queued, 2);
        assert_eq!(snapshot.workers, 1);
        assert_eq!(snapshot.worker_limit, 4);
        assert_eq!(snapshot.bytes, 1234);
    }

    #[test]
    fn missing_or_invalid_availability_is_an_error() {
        assert!(parse_snapshot("").is_err());
        assert!(parse_snapshot("novarocks_task_preparation_snapshot_available 2\n").is_err());
    }

    #[test]
    fn unavailable_owner_snapshot_rejects_stale_samples() {
        assert!(
            parse_snapshot(concat!(
                "novarocks_task_preparation_snapshot_available 0\n",
                "novarocks_task_preparation{dimension=\"used\",resource=\"positions\"} 0\n"
            ))
            .is_err()
        );
    }
}
