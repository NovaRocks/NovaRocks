// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! RPC projection of the one Node-owned covered observation R. The outer
//! Observation lane body owns its real stream permit through physical body
//! exit. Ordinary running ownership is setup-only and never retained here.

use crate::{
    rpc_ingress::RpcIngressOwnership, task_protocol::TaskStatusEventStream,
    worker_node_projection::encode_frame,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    CoveredObservationBookmark, CoveredStatusStreamEvent, CoveredStatusStreamFact,
    decode_revision_status_subscription, encode_revision_status_event,
};
use novarocks_worker::node_coordination::WorkerObservationFrameDelivery;
use novarocks_worker::{
    NodeCoveredObservationBookmark, NodeCoveredObservationFrame, NodeCoveredSubscriptionError,
    node_coordination::WorkerObservationError, node_coordination::WorkerObservationErrorKind,
    node_coordination::WorkerObservationStream, node_coordination::WorkerTaskControl,
};
use prost::Message;
use std::{
    future::Future,
    hash::{Hash, Hasher},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio_stream::Stream;
use tonic::Status;

const BOOKMARK_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) fn subscribe_task_status(
    #[cfg(novarocks_dev_controls)] ingress: &crate::worker_node_ingress::WorkerNodeTaskIngress,
    control: &WorkerTaskControl,
    request: proto::SubscribeTaskStatusRequest,
    deadline: Instant,
    ownership: Option<Arc<RpcIngressOwnership>>,
    #[cfg(novarocks_dev_controls)] test_controls: Option<
        Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
    >,
) -> Result<TaskStatusEventStream, Status> {
    let decoded =
        decode_revision_status_subscription(&request, FieldPath::root("subscribe_task_status"))
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let ownership =
        ownership.ok_or_else(|| Status::internal("missing status subscription ingress"))?;
    let deadline = deadline.min(ownership.deadline());
    let response_max_bytes = ownership.response_max_bytes();
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Status::deadline_exceeded(
            "the original status subscription admission deadline elapsed",
        ));
    }
    let generation = decoded.generation.get();
    let node_execution = decoded.node_execution;
    let resume_revision = decoded.resume_revision;
    #[cfg(novarocks_dev_controls)]
    let interval = ingress.observe_request(node_execution, &ownership, "status")?;
    // Observation RPCs carry no wire operation id. This local correlation id
    // is not a Work, source, capacity or replay authority.
    let operation = novarocks_execution_types::TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
        .expect("fresh UUIDv7 is a valid TaskOperationId");
    let stream = control
        .begin_status_subscription(
            node_execution,
            operation,
            control.now().saturating_add(remaining),
            generation,
            resume_revision,
        )
        .map_err(crate::worker_node_ingress::request_status)?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    node_execution.hash(&mut hasher);
    let stagger = Duration::from_millis(hasher.finish() % 750);
    let first = tokio::time::Instant::now() + Duration::from_millis(250) + stagger;
    // The real outer Observation lane stream guard remains with the HTTP
    // response body. Holding the ordinary setup gate here would starve Task
    // operations behind long-lived status streams.
    let connection_id = ownership.listener_connection.map(|connection| connection.0);
    drop(ownership);
    Ok(Box::pin(NodeObservationStream {
        #[cfg(novarocks_dev_controls)]
        _interval: interval,
        response_max_bytes,
        connection_id,
        #[cfg(novarocks_dev_controls)]
        held_delivery: None,
        #[cfg(novarocks_dev_controls)]
        counter_deliveries: std::collections::HashMap::new(),
        stream,
        generation,
        resume_revision,
        bookmark_timer: Box::pin(tokio::time::sleep_until(first)),
        catch_up_complete: false,
        ended: false,
        node_execution,
        diagnostic: ObservationDiagnostic::default(),
        #[cfg(novarocks_dev_controls)]
        test_controls,
        #[cfg(novarocks_dev_controls)]
        initial_fault_checked: false,
    }))
}

struct NodeObservationStream {
    #[cfg(novarocks_dev_controls)]
    _interval: Option<crate::worker_node_ingress::RequestInterval>,
    response_max_bytes: usize,
    connection_id: Option<u64>,
    // Drop a still-selected frame before retiring its stream. Neither drop
    // acknowledges coverage.
    #[cfg(novarocks_dev_controls)]
    held_delivery: Option<HeldDelivery>,
    #[cfg(novarocks_dev_controls)]
    counter_deliveries: std::collections::HashMap<novarocks_execution_types::TaskIdentity, bool>,
    // The same original R is bounded by the outer Observation stream lane.
    stream: WorkerObservationStream,
    generation: u64,
    resume_revision: u64,
    bookmark_timer: Pin<Box<tokio::time::Sleep>>,
    catch_up_complete: bool,
    ended: bool,
    diagnostic: ObservationDiagnostic,
    node_execution: novarocks_execution_types::NodeExecutionRef,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    initial_fault_checked: bool,
}
#[cfg(novarocks_dev_controls)]
struct HeldDelivery {
    delivery: WorkerObservationFrameDelivery,
    end: Pin<Box<dyn Future<Output = Result<(), String>> + Send>>,
}

// The diagnostic prefix follows actual finite initial source frames, then at
// most one replacement pass of the same size. It never gates delivery or ACK.
#[derive(Default)]
struct ObservationDiagnostic {
    initial_frames: usize,
    live_remaining: usize,
    pending_logged: bool,
    bookmark_logged: bool,
    last_bookmark: Option<NodeCoveredObservationBookmark>,
}
struct FrameDiagnostic {
    phase: &'static str,
    fact: &'static str,
    revision: Option<u64>,
    task: Option<novarocks_execution_types::TaskIdentity>,
    status: Option<(u64, novarocks_execution_types::TaskState, bool)>,
    stop_version: Option<u64>,
    initial_cut: Option<u64>,
}
impl FrameDiagnostic {
    fn from_original(frame: &NodeCoveredObservationFrame) -> Self {
        use novarocks_worker::NodeCoveredObservationFact as F;
        let mut diagnostic = Self {
            phase: "catch_up",
            fact: "catch_up_complete",
            revision: None,
            task: None,
            status: None,
            stop_version: None,
            initial_cut: None,
        };
        let fact = match frame {
            NodeCoveredObservationFrame::CatchUp(fact) => fact,
            NodeCoveredObservationFrame::Live { revision, fact } => {
                diagnostic.phase = "live";
                diagnostic.revision = Some(*revision);
                fact
            }
            NodeCoveredObservationFrame::CatchUpComplete { initial_cut } => {
                diagnostic.initial_cut = Some(*initial_cut);
                return diagnostic;
            }
        };
        match fact {
            F::Status(status) => {
                diagnostic.fact = "status";
                diagnostic.task = Some(status.identity());
                diagnostic.status =
                    Some((status.version().get(), status.state(), status.installed()));
            }
            F::FinalCounters(receipt) => {
                diagnostic.fact = "actual_stopped";
                diagnostic.task = Some(receipt.identity());
                diagnostic.stop_version = Some(receipt.version().get());
            }
        }
        diagnostic
    }
}
impl NodeObservationStream {
    fn trace_delivery(
        &mut self,
        delivery: u64,
        fact: FrameDiagnostic,
        bookmark: NodeCoveredObservationBookmark,
    ) {
        let log = if fact.initial_cut.is_some() {
            self.diagnostic.live_remaining = self.diagnostic.initial_frames;
            true
        } else if fact.phase == "catch_up" {
            self.diagnostic.initial_frames = self.diagnostic.initial_frames.saturating_add(1);
            true
        } else if self.diagnostic.live_remaining > 0 {
            self.diagnostic.live_remaining -= 1;
            true
        } else {
            false
        };
        self.diagnostic.last_bookmark = Some(bookmark);
        if log {
            tracing::debug!(pid = std::process::id(), connection_id=self.connection_id,node_execution = ?self.node_execution, generation = self.generation, resume_revision = self.resume_revision,
                delivery, phase = fact.phase, fact = fact.fact, revision = ?fact.revision,
                task = ?fact.task, status = ?fact.status, stop_version = ?fact.stop_version,
                initial_cut = ?fact.initial_cut,
                sequence = bookmark.sequence, covered_prefix = bookmark.covered_prefix, source_cut = bookmark.source_cut,
                "Original covered frame reached ordered RPC delivery");
        }
    }
    fn bookmark(&mut self) -> Result<proto::TaskStatusStreamEvent, Status> {
        let bookmark = self.stream.bookmark().map_err(observation_status)?;
        let changed = self.diagnostic.last_bookmark.is_none_or(|old| {
            (old.covered_prefix, old.source_cut) != (bookmark.covered_prefix, bookmark.source_cut)
        });
        let log =
            !self.diagnostic.bookmark_logged || (changed && self.diagnostic.live_remaining > 0);
        if log {
            if self.diagnostic.bookmark_logged {
                self.diagnostic.live_remaining -= 1;
            }
            self.diagnostic.bookmark_logged = true;
            tracing::debug!(pid = std::process::id(), connection_id=self.connection_id,node_execution = ?self.node_execution, generation = bookmark.generation, resume_revision = self.resume_revision,
                sequence = bookmark.sequence, covered_prefix = bookmark.covered_prefix, source_cut = bookmark.source_cut,
                "Original covered source emitted an RPC bookmark");
        }
        self.diagnostic.last_bookmark = Some(bookmark);
        encode_revision_status_event(&CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: bookmark.generation,
                sequence: bookmark.sequence,
                covered_prefix: bookmark.covered_prefix,
                source_cut: bookmark.source_cut,
            }),
            source_revision: None,
        })
        .map_err(|error| Status::internal(error.to_string()))
    }
    fn end(&mut self, error: Status) -> Poll<Option<Result<proto::TaskStatusStreamEvent, Status>>> {
        tracing::debug!(pid=std::process::id(),connection_id=self.connection_id,node_execution=?self.node_execution,generation=self.generation,code=?error.code(),"Covered RPC stream ended with a status");
        self.stream.end();
        self.ended = true;
        Poll::Ready(Some(Err(error)))
    }

    #[cfg(novarocks_dev_controls)]
    fn poll_held_delivery(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<proto::TaskStatusStreamEvent, Status>>> {
        let original = self.held_delivery.as_mut().expect("held observation");
        let Poll::Ready(end) = original.end.as_mut().poll(cx) else {
            return Poll::Pending;
        };
        let held = self.held_delivery.take().expect("selected observation");
        match end {
            Ok(()) => self.deliver(held.delivery),
            Err(error) => {
                drop(held);
                self.end(Status::failed_precondition(error))
            }
        }
    }

    #[cfg(novarocks_dev_controls)]
    fn final_counters_hold(
        &mut self,
        frame: &NodeCoveredObservationFrame,
    ) -> Result<Option<novarocks_worker_execution::test_controls::RpcFaultClaim>, Status> {
        use novarocks_worker::NodeCoveredObservationFact as Fact;
        let Some(controls) = &self.test_controls else {
            return Ok(None);
        };
        let fact = match frame {
            NodeCoveredObservationFrame::CatchUp(fact)
            | NodeCoveredObservationFrame::Live { fact, .. } => fact,
            _ => return Ok(None),
        };
        // A stream is ordered. Holding the first stop can hide another
        // Task's terminal status and prevent Release itself. Gate only
        // the last outstanding counter, keeping the original delivery.
        let receipt = match fact {
            Fact::Status(status) => {
                if controls.has_counter_gate() {
                    self.counter_deliveries
                        .entry(status.identity())
                        .or_insert(false);
                }
                return Ok(None);
            }
            Fact::FinalCounters(receipt) => receipt,
        };
        if controls.has_counter_gate() {
            self.counter_deliveries.insert(receipt.identity(), true);
            if self.counter_deliveries.values().all(|done| *done)
                && let Some(claim) = crate::task_protocol_fault::node_execution_fault(
                    controls,
                    self.node_execution,
                    novarocks_dev_controls::QueryLifecycleFaultKind::TaskFinalCountersHold,
                    novarocks_observation_markers::TASK_FINAL_COUNTERS_HELD,
                )?
            {
                return Ok(Some(claim));
            }
        }
        let claim = controls
            .claimed_final_counters_hold(receipt.identity())
            .map_err(Status::failed_precondition)?;
        if let Some(claim) = &claim {
            let identity = receipt.identity();
            let execution = identity.query_execution_id();
            eprintln!(
                "{} execution_id={}:{}:{} stage={} task={} backend={} version={} token={}",
                novarocks_observation_markers::FAILED_TASK_FINAL_COUNTERS_HELD,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                identity.stage_id().get(),
                identity.task_id().get(),
                identity.worker_process_id(),
                receipt.version().get(),
                claim.token,
            );
        }
        Ok(claim)
    }
}
impl Stream for NodeObservationStream {
    type Item = Result<proto::TaskStatusStreamEvent, Status>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        if this.bookmark_timer.as_mut().poll(cx).is_ready() {
            this.bookmark_timer
                .as_mut()
                .reset(tokio::time::Instant::now() + BOOKMARK_INTERVAL);
            // CatchUpComplete is the real source boundary; an intake Accepted
            // is never projected as completed initial coverage.
            if this.catch_up_complete {
                let bookmark = this.bookmark().and_then(|wire| {
                    check_status_frame(&wire, this.response_max_bytes)?;
                    Ok(wire)
                });
                return match bookmark {
                    Ok(wire) => Poll::Ready(Some(Ok(wire))),
                    Err(error) => this.end(error),
                };
            }
        }
        // Real bookmarks remain valid during a held delivery. Its revision
        // is still uncovered and cannot be skipped by a resumed subscriber.
        #[cfg(novarocks_dev_controls)]
        if this.held_delivery.is_some() {
            return this.poll_held_delivery(cx);
        }
        let delivery = match this.stream.poll_next(cx) {
            Poll::Pending => {
                if !this.diagnostic.pending_logged {
                    this.diagnostic.pending_logged = true;
                    tracing::debug!(pid = std::process::id(), connection_id=this.connection_id,node_execution = ?this.node_execution, generation = this.generation,
                        catch_up_complete = this.catch_up_complete,
                        "Original covered stream is awaiting its first unavailable frame");
                }
                return Poll::Pending;
            }
            Poll::Ready(Err(error)) => return this.end(observation_status(error)),
            Poll::Ready(Ok(delivery)) => delivery,
        };
        #[cfg(novarocks_dev_controls)]
        if !this.initial_fault_checked {
            this.initial_fault_checked = true;
            if let Some(controls) = &this.test_controls {
                match crate::task_protocol_fault::task_status_subscription_dropped(controls, this.node_execution, this.generation) {
                    Ok(true) => return this.end(Status::unavailable("runner-owned task status stream dropped after the subscription was established")),
                    Err(error) => return this.end(error),
                    Ok(false) => {}
                }
            }
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &this.test_controls
            && let NodeCoveredObservationFrame::CatchUp(
                novarocks_worker::NodeCoveredObservationFact::Status(status),
            )
            | NodeCoveredObservationFrame::Live {
                fact: novarocks_worker::NodeCoveredObservationFact::Status(status),
                ..
            } = &delivery.selected().frame
            && status.is_terminal()
            && let Some(end) = controls.terminal_status_hold(status.identity())
        {
            this.held_delivery = Some(HeldDelivery {
                delivery,
                end: Box::pin(end),
            });
            return this.poll_held_delivery(cx);
        }
        #[cfg(novarocks_dev_controls)]
        match this.final_counters_hold(&delivery.selected().frame) {
            Ok(Some(claim)) => {
                this.held_delivery = Some(HeldDelivery {
                    delivery,
                    end: Box::pin(claim.wait_for_action_end()),
                });
                return this.poll_held_delivery(cx);
            }
            Err(error) => return this.end(error),
            Ok(None) => {}
        }
        this.deliver(delivery)
    }
}

impl NodeObservationStream {
    fn deliver(
        &mut self,
        delivery: WorkerObservationFrameDelivery,
    ) -> Poll<Option<Result<proto::TaskStatusStreamEvent, Status>>> {
        let this = self;
        let catch_up_complete = matches!(
            delivery.selected().frame,
            NodeCoveredObservationFrame::CatchUpComplete { .. }
        );
        let wire = match encode_frame(&delivery.selected().frame, this.generation) {
            Ok(wire) => wire,
            Err(error) => return this.end(error),
        };
        #[cfg(novarocks_dev_controls)]
        let wire = {
            let mut wire = wire;
            if let (Some(identity), Some(controls)) = (
                frame_task(&delivery.selected().frame),
                this.test_controls.as_ref(),
            ) {
                crate::task_protocol_fault::task_status_foreign_process(
                    controls, identity, &mut wire,
                );
            }
            wire
        };
        if let Err(error) = check_status_frame(&wire, this.response_max_bytes) {
            return this.end(error);
        }
        let diagnostic = FrameDiagnostic::from_original(&delivery.selected().frame);
        let delivery_id = delivery.selected().delivery_id;
        // Returning this ordered item is the existing RPC transport
        // acceptance boundary. Encoding, selection and Drop never ACK it.
        match delivery.delivered() {
            Ok(bookmark) => {
                this.trace_delivery(delivery_id, diagnostic, bookmark);
                #[cfg(novarocks_dev_controls)]
                // Only this actual delivery may witness recovery. A selected,
                // encoded or abandoned catch-up frame is still unconfirmed.
                if !this.catch_up_complete
                    && let Some(controls) = &this.test_controls
                {
                    observe_delivered_frame(controls, this.node_execution, &wire, bookmark);
                }
                this.catch_up_complete |= catch_up_complete;
                Poll::Ready(Some(Ok(wire)))
            }
            Err((error, original)) => {
                drop(original);
                this.end(observation_status(error))
            }
        }
    }
}

impl Drop for NodeObservationStream {
    fn drop(&mut self) {
        // Read only the last actual receipt; requesting a fresh bookmark here
        // would change source sequence during diagnostic teardown.
        tracing::debug!(pid = std::process::id(), connection_id=self.connection_id,node_execution = ?self.node_execution, generation = self.generation, resume_revision = self.resume_revision,
            catch_up_complete = self.catch_up_complete, ended = self.ended,
            initial_frames = self.diagnostic.initial_frames,
            last_bookmark = ?self.diagnostic.last_bookmark,
            "Original covered RPC stream owner is dropping");
    }
}

pub(crate) fn check_status_frame(
    wire: &proto::TaskStatusStreamEvent,
    limit: usize,
) -> Result<(), Status> {
    let bytes = wire.encoded_len();
    if bytes > limit {
        return Err(Status::out_of_range(format!(
            "covered observation frame is {bytes} bytes, response limit is {limit}"
        )));
    }
    Ok(())
}

fn observation_status(error: WorkerObservationError) -> Status {
    use NodeCoveredSubscriptionError as E;
    if let Some(refusal) = error.source_refusal() {
        return match refusal {
            E::FrameTooLarge { .. } => Status::out_of_range(refusal.to_string()),
            E::DuplicateSubscription
            | E::InvalidGeneration
            | E::MismatchedNodeExecution
            | E::FutureResumeRevision => Status::invalid_argument(refusal.to_string()),
            _ => Status::internal(refusal.to_string()),
        };
    }
    match error.kind() {
        WorkerObservationErrorKind::NodeExecutionRemoved => Status::failed_precondition(
            "the original status subscription NodeExecution was removed",
        ),
        WorkerObservationErrorKind::OwnerFailed => {
            Status::internal("the original status subscription owner failed")
        }
        WorkerObservationErrorKind::FrameOutstanding => {
            Status::internal("the original status frame is still in delivery")
        }
        WorkerObservationErrorKind::IntakeRejected
            if error.intake_reply().is_some_and(|body| {
                body.matches(novarocks_worker::WorkerRequestResult::Outcome(
                    novarocks_execution_types::OperationOutcome::InvalidStateOrRequest,
                ))
            }) =>
        {
            Status::invalid_argument(E::InvalidGeneration.to_string())
        }
        WorkerObservationErrorKind::IntakeRejected => {
            Status::failed_precondition("the original Worker refused status subscription intake")
        }
        WorkerObservationErrorKind::SourceRejected => {
            Status::internal("the original status subscription source failed")
        }
    }
}

#[cfg(novarocks_dev_controls)]
fn frame_task(
    frame: &NodeCoveredObservationFrame,
) -> Option<novarocks_execution_types::TaskIdentity> {
    use novarocks_worker::NodeCoveredObservationFact as Fact;
    let fact = match frame {
        NodeCoveredObservationFrame::CatchUp(fact)
        | NodeCoveredObservationFrame::Live { fact, .. } => fact,
        NodeCoveredObservationFrame::CatchUpComplete { .. } => return None,
    };
    match fact {
        Fact::Status(status) => Some(status.identity()),
        Fact::FinalCounters(receipt) => Some(receipt.identity()),
    }
}

#[cfg(novarocks_dev_controls)]
fn observe_delivered_frame(
    controls: &novarocks_worker_execution::test_controls::RpcTestControls,
    node: novarocks_execution_types::NodeExecutionRef,
    wire: &proto::TaskStatusStreamEvent,
    receipt: NodeCoveredObservationBookmark,
) {
    if matches!(
        wire.event,
        Some(proto::task_status_stream_event::Event::CatchUpComplete(_))
    ) {
        controls.observe_stream_recovery(node, receipt.generation);
    }
}

#[cfg(all(test, novarocks_dev_controls))]
mod tests;
