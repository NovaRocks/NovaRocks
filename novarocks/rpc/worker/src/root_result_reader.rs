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

//! Owned, transport-independent RPC root reads. No RPC is installed here.
//!
//! The consumer retains the returned delivery and metadata owner through
//! the response body and the last physical DATA alias.
//! Pure protobuf projection or handler return is not a send-exit receipt.

use std::alloc::Layout;
use std::sync::Arc;

use novarocks_execution_types::root_result::{
    RootReadDeferral, RootReadDeferred, RootReadRefusal, RootResultRead, RootResultReply,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_worker::root_result_channel::{
    RootChannelError, RootDeliveryOwner, RootMetadataReservation,
};
use novarocks_worker::{
    TaskRootDrainOutcome, WorkerRootRead, WorkerRootReadError, WorkerTaskControl,
};

/// Closed-route responses carry domain facts without admitting a new context read.
pub enum RpcRootReadResponse {
    Owned(RpcRootResultReply),
    AwaitTerminalControl { accepted_consumed: u64 },
    Deferred(RootReadDeferred),
    Refused(Box<RootReadRefusal>),
}

/// The original delivery position and fixed metadata follow the send owner.
pub struct RpcRootSendOwnership {
    resources: Option<Arc<RpcRootSendResources>>,
}

struct RpcRootSendResources {
    // Physical wire backings live in the caller's wrapper, before this owner.
    // Delivery exits before the fixed wrapper metadata reservation.
    _delivery: RootDeliveryOwner,
    metadata: RootMetadataReservation,
}

impl RpcRootSendOwnership {
    pub(crate) fn run_owned<T>(
        &self,
        create: impl FnOnce() -> T,
    ) -> Result<T, novarocks_memory::lane::CoverageError> {
        let resources = self.resources.as_ref().expect("live root send owner");
        match resources.metadata.memory_context() {
            Some(scope) => scope.run(create),
            None => Ok(create()),
        }
    }
}

impl Clone for RpcRootSendOwnership {
    fn clone(&self) -> Self {
        Self {
            resources: Some(Arc::clone(
                self.resources.as_ref().expect("live root send owner"),
            )),
        }
    }
}

impl Drop for RpcRootSendOwnership {
    fn drop(&mut self) {
        // No Weak, raw Arc, or Deref escapes this strong-only handle. Pinned
        // std Arc::into_inner drops its implicit Weak (freeing the allocation)
        // before returning the last Resources value. Only then can its
        // delivery position and metadata reservation physically exit.
        let resources = Arc::into_inner(self.resources.take().expect("live root send owner"));
        drop(resources);
    }
}

/// Declaration order destroys the actual reply/Bytes before its send grant.
/// Exporting ownership is for the future physical transport wrapper; this
/// module neither constructs a Tonic response nor allocates encoded bytes.
pub struct RpcRootResultReply {
    reply: RootResultReply,
    ownership: RpcRootSendOwnership,
}

impl RpcRootResultReply {
    pub fn reply(&self) -> &RootResultReply {
        &self.reply
    }

    /// Clones no payload. Keep this owner until every backing using its
    /// pregrant has actually dropped; a response future is not that proof.
    pub fn ownership(&self) -> RpcRootSendOwnership {
        self.ownership.clone()
    }
}

/// One shared ownership record and one response per sending position.
/// Worker separately covers the delivery position.
pub fn rpc_root_send_metadata_bytes() -> usize {
    Layout::new::<RpcRootSendResources>()
        .size()
        .checked_add(Layout::new::<RpcRootReadResponse>().size())
        .expect("fixed root reply layout fits usize")
}

/// A composition handle over the same original Worker Node. The Context
/// result holder survives Task retirement without a second registry lookup.
pub struct RpcRootResultReader {
    control: WorkerTaskControl,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observation_controls: Option<
        Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
    >,
}

impl RpcRootResultReader {
    pub fn new(control: WorkerTaskControl) -> Self {
        Self {
            control,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Option<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
    ) -> Self {
        self.test_controls = controls;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_observation_controls(
        mut self,
        controls: Option<
            Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
        >,
    ) -> Self {
        self.observation_controls = controls;
        self
    }

    /// Observe original replies without spending the finite stream grant on
    /// ACK-only requests.
    #[cfg(novarocks_dev_controls)]
    fn observe_read(&self, request: &RootResultRead, response: &RpcRootReadResponse) {
        use novarocks_observation_markers::{ObservationAction, ROOT_ACK_ACCEPTED};

        let RpcRootReadResponse::Owned(reply) = response else {
            return;
        };
        let reply = reply.reply();
        let identity = request.root_task();
        if request.wanted().is_none()
            && request.consumed() > 0
            && reply.accepted_consumed >= request.consumed()
        {
            self.observe_read_marker(identity, ObservationAction::RootAcknowledgement, || {
                Some(format!(
                    "{ROOT_ACK_ACCEPTED} root={identity} attempt={} requested={} accepted_consumed={}",
                    identity.query_execution_id().attempt_id().get(),
                    request.consumed(),
                    reply.accepted_consumed,
                ))
            });
        }
        self.observe_read_marker(identity, ObservationAction::TaskProtocol, || {
            root_reply_marker(reply)
        });
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_read_marker(
        &self,
        identity: novarocks_execution_types::task_execution::identity::TaskIdentity,
        action: novarocks_observation_markers::ObservationAction,
        marker: impl FnOnce() -> Option<String>,
    ) {
        let Some(controls) = &self.observation_controls else {
            return;
        };
        if !controls.owns_backend(identity.worker_process_id()) {
            return;
        }
        match controls.observation_for(action.as_str(), identity.query_execution_id()) {
            Ok(Some(observer)) if observer.is_active() => {
                if let Some(marker) = marker() {
                    observer.observe(&marker);
                }
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%error, task = %identity, "root read observation refused");
            }
        }
    }

    /// A finite original-role action holds only the second read, before any
    /// additional Data offer. The runner enables it after parsing the first
    /// complete client row; that observation does not invent a Backend ACK.
    #[cfg(novarocks_dev_controls)]
    async fn fail_after_visible_prefix(
        &self,
        request: &RootResultRead,
        admitted: &WorkerRootRead,
    ) -> bool {
        if request.wanted().map(|sequence| sequence.get()) != Some(2) {
            return false;
        }
        let Some(controls) = self.test_controls.as_ref() else {
            return false;
        };
        let identity = request.root_task();
        let Some(control) = self.control.live_task_execution_control_for_test(identity) else {
            return false;
        };
        let claim = match controls.claim_dormant_after_visible_prefix(
            identity.query_execution_id(),
            identity.worker_process_id(),
        ) {
            Ok(Some(claim)) => claim,
            Ok(None) => return false,
            Err(error) => {
                tracing::error!(%error, "visible-prefix failure action could not be claimed");
                return false;
            }
        };
        let cancellation = claim.cancellation();
        loop {
            if !cancellation.is_active() || control.is_stopped() {
                return false;
            }
            match claim.action_ended() {
                Ok(false) => {}
                Ok(true) => return false,
                Err(error) => {
                    tracing::error!(%error, "visible-prefix failure action end could not be observed");
                    return false;
                }
            }
            match controls.after_visible_prefix_enabled(&claim) {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(%error, "visible-prefix failure activation could not be observed");
                    return false;
                }
            }
            // Only this finite role-granted read is suspended. Its original
            // scope lifetime and the caller's future remain the owners of
            // cancellation; no Task failure or ACK is synthesized on exit.
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return false,
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
            }
        }
        if !cancellation.is_active() || control.is_stopped() {
            return false;
        }
        // This finite action borrows the original read R while waiting. The
        // subscription is only a readiness callback and is removed with this
        // future; it grants no new settlement registration or Task authority.
        let ready = Arc::new(tokio::sync::Notify::new());
        let notice = ready.clone();
        let observable = control.stop_observable();
        let _subscription = match observable.try_subscribe(Arc::new(move || {
            notice.notify_one();
        })) {
            Ok(subscription) => subscription,
            Err(error) => {
                tracing::error!(%error, "visible-prefix action could not observe the original Task");
                return false;
            }
        };
        let original =
            novarocks_worker_execution::execution_fault::injected_task_execution_failure();
        control.report_failure(original.clone());
        let consumed = admitted.accepted_consumed();
        loop {
            let changed = ready.notified();
            if let Some(accepted) = control.accepted() {
                if accepted
                    .originating_failure()
                    .is_some_and(|cause| std::ptr::eq(cause.cause(), original.cause()))
                {
                    if let Err(error) =
                        novarocks_worker_execution::execution_fault::record_task_execution_failure(
                            identity, &claim,
                        )
                    {
                        control.report_cleanup(&error);
                        return true;
                    }
                    let execution = identity.query_execution_id();
                    eprintln!(
                        "{} execution_id={}:{}:{} stage={} task={} backend={} token={} accepted_consumed={}", novarocks_observation_markers::TASK_EXECUTION_FAILURE_AFTER_VISIBLE_PREFIX_ACCEPTED,
                        execution.query_id().high(),
                        execution.query_id().low(),
                        execution.attempt_id().get(),
                        identity.stage_id().get(),
                        identity.task_id().get(),
                        identity.worker_process_id(),
                        claim.token,
                        consumed
                    );
                }
                return true;
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return true,
                _ = changed => {},
            }
        }
    }

    pub async fn read(&self, request: &RootResultRead) -> RpcRootReadResponse {
        self.read_with_transport_metadata(request, 0).await
    }

    /// Pregrant the transport's exact post-admission allocation inventory
    /// from the same fixed root metadata envelope, before ACK or projection.
    /// Pre-decode lane/stream allocations remain the caller's responsibility.
    pub(crate) async fn read_with_transport_metadata(
        &self,
        request: &RootResultRead,
        transport_metadata_bytes: usize,
    ) -> RpcRootReadResponse {
        let response = self
            .read_owned_with_transport_metadata(request, transport_metadata_bytes)
            .await;
        #[cfg(novarocks_dev_controls)]
        self.observe_read(request, &response);
        response
    }

    async fn read_owned_with_transport_metadata(
        &self,
        request: &RootResultRead,
        transport_metadata_bytes: usize,
    ) -> RpcRootReadResponse {
        let deadline = self.control.now().saturating_add(request.max_wait());
        let admitted = match self.control.begin_task_root_read(
            novarocks_execution_types::TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid TaskOperationId"),
            deadline,
            request,
        ) {
            Ok(read) => read,
            Err(error) => return worker_refusal(request, error, "begin"),
        };
        tracing::debug!(task = ?request.root_task(), wanted = ?request.wanted(), consumed = request.consumed(), data_wait = ?request.max_wait(), deadline = ?deadline, "Root admitted original read");
        // Reserve the Root-owned metadata before ACK and reply/Arc projection.
        // Encoding buffers belong to the transport.
        let metadata_bytes = rpc_root_send_metadata_bytes().checked_add(transport_metadata_bytes);
        let Some(metadata_bytes) = metadata_bytes else {
            use novarocks_execution_types::failure::{
                FailureClass, FailureFact, FailureReason, domain,
            };
            let reason = FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9698).unwrap());
            return RpcRootReadResponse::Refused(Box::new(RootReadRefusal::for_request(
                request,
                FailureFact::new(FailureClass::Invariant, reason),
                SafeDetail::truncating("Root read transport metadata size overflow"),
            )));
        };
        let metadata = match admitted.try_reserve_send_metadata(metadata_bytes) {
            Ok(metadata) => metadata,
            Err(RootChannelError::Closed) => {
                return RpcRootReadResponse::AwaitTerminalControl {
                    accepted_consumed: admitted.accepted_consumed(),
                };
            }
            Err(RootChannelError::Capacity(cause)) => {
                return deferred(
                    request,
                    RootReadDeferral::SendMetadataBusy(cause.resource_facts()),
                );
            }
            Err(error) => return refusal(request, error),
        };
        if let Err(error) = admitted.apply_consumed() {
            tracing::debug!(task = ?request.root_task(), consumed = request.consumed(), error = ?error, "Root cumulative ACK refused");
            return if error == RootChannelError::Closed {
                RpcRootReadResponse::AwaitTerminalControl {
                    accepted_consumed: admitted.accepted_consumed(),
                }
            } else {
                refusal(request, error)
            };
        }
        #[cfg(novarocks_dev_controls)]
        if self.fail_after_visible_prefix(request, &admitted).await {
            return RpcRootReadResponse::AwaitTerminalControl {
                accepted_consumed: admitted.accepted_consumed(),
            };
        }
        let delivery = match admitted.read().await {
            Ok(delivery) => delivery,
            Err(error) => return worker_refusal(request, error, "read"),
        };
        let (mut reply, guard, drain) = delivery.into_parts();
        tracing::debug!(task = ?request.root_task(), consumed = request.consumed(), accepted = reply.accepted_consumed, drain = drain.is_some(), "Root read returned original delivery");
        if let Some(drain) = drain {
            // The original R already owns the channel's accepted End fact.
            // This observer waits for its verdict; cancellation cannot revoke it.
            tracing::debug!(task = ?request.root_task(), consumed = request.consumed(), "Root awaits acknowledged End verdict");
            let outcome = drain.submit().await;
            tracing::debug!(task = ?request.root_task(), outcome = ?outcome, "Root received original End verdict");
            match outcome {
                TaskRootDrainOutcome::OwnerFailed { fact } => {
                    return RpcRootReadResponse::Refused(Box::new(RootReadRefusal::for_request(
                        request,
                        fact,
                        SafeDetail::truncating("the original Worker Root drain owner failed"),
                    )));
                }
                TaskRootDrainOutcome::EndPublished { .. }
                | TaskRootDrainOutcome::AlreadyTerminal {
                    state: novarocks_execution_types::TaskState::Finished,
                } => {}
                TaskRootDrainOutcome::AlreadyTerminal { .. }
                | TaskRootDrainOutcome::AwaitTerminalControl
                | TaskRootDrainOutcome::Refused(_) => {
                    reply.outcome = novarocks_execution_types::root_result::RootReadOutcome::AwaitTerminalControl;
                }
            }
        }
        #[cfg(novarocks_dev_controls)]
        let reply = {
            let mut reply = reply;
            match write_root_read_fault(self.test_controls.as_deref(), request, &mut reply) {
                Ok(Some(failure)) => return RpcRootReadResponse::Refused(Box::new(failure)),
                Ok(None) => {}
                Err(_) => return refusal(request, RootChannelError::Identity),
            }
            reply
        };
        // Construct the Root-owned response under its original scope. The
        // transport's encoding buffers retain their own attribution.
        let scope = metadata.memory_context().cloned();
        let create = || {
            RpcRootReadResponse::Owned(RpcRootResultReply {
                reply,
                ownership: RpcRootSendOwnership {
                    resources: Some(Arc::new(RpcRootSendResources {
                        _delivery: guard,
                        metadata,
                    })),
                },
            })
        };
        match scope {
            Some(scope) => scope.run(create).unwrap_or_else(|cause| {
                refusal(
                    request,
                    RootChannelError::Execution(
                        novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                            novarocks_memory_failure::CoverageFailure(cause),
                        ),
                    ),
                )
            }),
            None => create(),
        }
    }
}

#[cfg(any(test, novarocks_dev_controls))]
fn root_marker_identity(
    identity: novarocks_execution_types::task_execution::identity::TaskIdentity,
) -> String {
    let execution = identity.query_execution_id();
    format!(
        "{} query_hi={} query_lo={} attempt={} stage={} task={} backend={} protocol=root-v1",
        novarocks_observation_markers::GRPC_FETCH_TYPED,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        identity.worker_process_id(),
    )
}

#[cfg(any(test, novarocks_dev_controls))]
fn root_reply_marker(reply: &RootResultReply) -> Option<String> {
    use novarocks_execution_types::root_result::RootReadOutcome;
    let prefix = || root_marker_identity(reply.root_task);
    match &reply.outcome {
        RootReadOutcome::Data(data)
            if data.sequence().get() == 1 || data.end_after_data().is_some() =>
        {
            let mut marker = format!(
                "{} outcome=data sequence={} eos={} payload_bytes={}",
                prefix(),
                data.sequence(),
                data.end_after_data().is_some(),
                data.body().len(),
            );
            if let Some(end) = data.end_after_data() {
                use std::fmt::Write;
                write!(
                    marker,
                    " end_sequence={} output_rows={}",
                    end.sequence, end.output_rows
                )
                .expect("writing to String cannot fail");
            }
            Some(marker)
        }
        RootReadOutcome::End(end) => Some(format!(
            "{} outcome=end sequence={} eos=true output_rows={} payload_bytes=0",
            prefix(),
            end.sequence,
            end.output_rows,
        )),
        RootReadOutcome::AwaitTerminalControl
        | RootReadOutcome::AckOnly
        | RootReadOutcome::NotReady
        | RootReadOutcome::Retired
        | RootReadOutcome::Data(_) => None,
    }
}

fn refusal(request: &RootResultRead, cause: RootChannelError) -> RpcRootReadResponse {
    let fact = cause.failure_fact();
    let detail = match cause {
        RootChannelError::Execution(cause)
            if fact.reason() == novarocks_execution_types::failure::memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT =>
            cause.safe_detail_for_fact(fact),
        _ => SafeDetail::truncating("root read was refused by its owning channel"),
    };
    RpcRootReadResponse::Refused(Box::new(RootReadRefusal::for_request(
        request, fact, detail,
    )))
}
fn worker_refusal(
    request: &RootResultRead,
    cause: WorkerRootReadError,
    phase: &'static str,
) -> RpcRootReadResponse {
    if let Some(accepted_consumed) = cause.closed_frontier() {
        return RpcRootReadResponse::AwaitTerminalControl { accepted_consumed };
    }
    if let Some(reason) = cause.deferral() {
        return deferred(request, reason);
    }
    let fact = cause.failure_fact();
    if fact.reason()
        == novarocks_execution_types::failure::memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
        && let Some(error) = cause.channel_error()
    {
        return refusal(request, error);
    }
    // Worker Display contains its neutral error kind, never retained payloads.
    tracing::info!(
        pid = std::process::id(),
        phase,
        task = ?request.root_task(),
        wanted = ?request.wanted(),
        consumed = request.consumed(),
        data_wait = ?request.max_wait(),
        kind = ?cause.kind(),
        error = %cause,
        failure = ?fact,
        "Root read refused by original Worker owner"
    );
    RpcRootReadResponse::Refused(Box::new(RootReadRefusal::for_request(
        request,
        fact,
        SafeDetail::truncating(match cause.kind() {
            novarocks_worker::WorkerRootReadErrorKind::ForeignProcess => {
                "root read was refused by its owning channel"
            }
            _ => "root read was refused by its original Worker owner",
        }),
    )))
}
fn deferred(request: &RootResultRead, reason: RootReadDeferral) -> RpcRootReadResponse {
    RpcRootReadResponse::Deferred(RootReadDeferred::for_request(request, reason))
}

/// This finite action withholds the second write reply until the original FE
/// acknowledges its first consumed Data. It neither depends on a live Task nor
/// manufactures an ACK, Task failure, successful End or resource deferral.
#[cfg(novarocks_dev_controls)]
fn write_root_read_fault(
    controls: Option<&novarocks_worker_execution::test_controls::RpcTestControls>,
    request: &RootResultRead,
    reply: &mut RootResultReply,
) -> Result<Option<RootReadRefusal>, String> {
    use novarocks_execution_types::root_result::RootReadOutcome;
    use novarocks_result_types::{InternalResultDomain, RootOutputKind};
    if request.kind() != RootOutputKind::InternalFacts(InternalResultDomain::PreparedWriteCommitV1)
        || !matches!(request.wanted().map(|sequence| sequence.get()), Some(1 | 2))
    {
        return Ok(None);
    }
    let Some(controls) = controls else {
        return Ok(None);
    };
    let root = request.root_task();
    if request.wanted().unwrap().get() == 1
        && matches!(&reply.outcome, RootReadOutcome::Data(_))
        && let Some(claim) = controls.claim(
            novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadBeforeDataFailure,
            root.query_execution_id(),
            root.worker_process_id(),
            true,
        )?
    {
        if let RootReadOutcome::Data(data) = &reply.outcome
            && (data.sequence().get() != 1 || data.end_after_data().is_some())
        {
            return Err("write before-data action requires a nonterminal first Data".into());
        }
        claim.record_hit()?;
        return Ok(Some(RootReadRefusal::for_request(
            request,
            novarocks_worker_execution::execution_fault::injected_task_execution_failure().failure_fact(),
            SafeDetail::truncating("injected write Root read failure before first Data"),
        )));
    }
    let Some(claim) = controls.claim(
        novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadAfterPrefixFailure,
        root.query_execution_id(),
        root.worker_process_id(),
        true,
    )?
    else {
        return Ok(None);
    };
    if request.wanted().unwrap().get() == 1 {
        if let RootReadOutcome::Data(data) = &reply.outcome
            && data.end_after_data().is_some()
        {
            return Err("write prefix action requires a nonterminal first Data".into());
        }
        return Ok(None);
    }
    if !matches!(
        &reply.outcome,
        RootReadOutcome::Data(_) | RootReadOutcome::End(_) | RootReadOutcome::NotReady
    ) {
        return Ok(None);
    }
    if reply.accepted_consumed == 0 {
        // The ordinary relay can prefetch before the domain CPU's receipt.
        // Keep the channel's retained item and original identity/ACK frontier;
        // only this granted response withholds its body. The next original
        // request carries any real consumption completed in the meantime.
        reply.outcome = RootReadOutcome::NotReady;
        return Ok(None);
    }
    claim.record_hit()?;
    Ok(Some(RootReadRefusal::for_request(
        request,
        novarocks_worker_execution::execution_fault::injected_task_execution_failure()
            .failure_fact(),
        SafeDetail::truncating("injected write Root read failure after accepted prefix"),
    )))
}

/// Supplies the transport footprint without allocating a response body.
#[cfg(novarocks_dev_controls)]
#[doc(hidden)]
pub mod testkit {
    use super::*;

    pub async fn read_with_transport_metadata(
        reader: &RpcRootResultReader,
        request: &RootResultRead,
        bytes: usize,
    ) -> RpcRootReadResponse {
        reader.read_with_transport_metadata(request, bytes).await
    }
}

#[cfg(all(test, novarocks_dev_controls))]
mod write_prefix_tests {
    use super::*;
    use novarocks_execution_types::root_result::{RootReadOutcome, RootResultData, RootResultEnd};
    use novarocks_result_types::{InternalResultDomain, RootOutputKind, RootProfileId};
    use novarocks_worker_execution::test_controls::testkit::{
        bind_fixture, controlled, end_fixture, task,
    };
    use std::{num::NonZeroU64, time::Duration};

    fn event_count(
        fixture: &novarocks_worker_execution::test_controls::testkit::Controlled,
        event: &str,
    ) -> usize {
        fixture
            .role
            .scope()
            .observations()
            .iter()
            .filter(|observation| observation.event == event)
            .count()
    }

    fn reply(
        fixture: &novarocks_worker_execution::test_controls::testkit::Controlled,
        wanted: u64,
        consumed: u64,
    ) -> (RootResultRead, RootResultReply) {
        let root = task(fixture, 1);
        let kind = RootOutputKind::InternalFacts(InternalResultDomain::PreparedWriteCommitV1);
        let request = RootResultRead::try_new(
            root,
            RootProfileId::V1,
            kind,
            NonZeroU64::new(wanted),
            consumed,
            Duration::from_millis(1),
        )
        .unwrap();
        let reply = RootResultReply {
            root_task: root,
            profile: RootProfileId::V1,
            kind,
            accepted_consumed: consumed,
            outcome: RootReadOutcome::Data(
                RootResultData::try_new(
                    kind,
                    NonZeroU64::new(wanted).unwrap(),
                    bytes::Bytes::from_static(b"original body"),
                    None,
                )
                .unwrap(),
            ),
        };
        (request, reply)
    }

    #[test]
    fn real_first_data_is_refused_before_offer_without_any_task_control() {
        let kind =
            novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadBeforeDataFailure;
        let fixture = controlled(kind.as_str());
        bind_fixture(&fixture, kind);
        let (request, mut original) = reply(&fixture, 1, 0);
        let before = original.clone();
        let failure = write_root_read_fault(Some(&fixture.controls), &request, &mut original)
            .unwrap()
            .unwrap();
        assert_eq!(
            failure.fact(),
            novarocks_worker_execution::execution_fault::injected_task_execution_failure()
                .failure_fact()
        );
        assert_eq!(
            failure.detail().as_str(),
            "injected write Root read failure before first Data"
        );
        assert_eq!(original, before);
        assert_eq!(event_count(&fixture, "claimed"), 1);
        assert_eq!(event_count(&fixture, "hit"), 1);
    }

    #[test]
    fn exact_role_claim_withholds_prefetch_then_refuses_only_after_original_ack() {
        let kind =
            novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadAfterPrefixFailure;
        let fixture = controlled(kind.as_str());
        let binding = bind_fixture(&fixture, kind);
        // No Task registry/control is created: the original Root channel may
        // outlive a normally terminal Task.
        let (first, mut original) = reply(&fixture, 1, 0);
        let before = original.clone();
        assert!(
            write_root_read_fault(Some(&fixture.controls), &first, &mut original)
                .unwrap()
                .is_none()
        );
        assert_eq!(original, before);
        for _ in 0..2 {
            let (prefetch, mut original) = reply(&fixture, 2, 0);
            assert!(
                write_root_read_fault(Some(&fixture.controls), &prefetch, &mut original)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(original.outcome, RootReadOutcome::NotReady);
            assert_eq!(original.accepted_consumed, 0);
            assert_eq!(event_count(&fixture, "claimed"), 1);
            assert_eq!(event_count(&fixture, "hit"), 0);
        }
        let (acked, mut original) = reply(&fixture, 2, 1);
        let failure = write_root_read_fault(Some(&fixture.controls), &acked, &mut original)
            .unwrap()
            .unwrap();
        assert_eq!(
            failure.fact(),
            novarocks_worker_execution::execution_fault::injected_task_execution_failure()
                .failure_fact()
        );
        assert_eq!(
            failure.detail().as_str(),
            "injected write Root read failure after accepted prefix"
        );
        assert_eq!(event_count(&fixture, "claimed"), 1);
        assert_eq!(event_count(&fixture, "hit"), 1);
        end_fixture(&fixture, kind, &binding);
        let (ended, mut original) = reply(&fixture, 2, 1);
        let before = original.clone();
        assert!(
            write_root_read_fault(Some(&fixture.controls), &ended, &mut original)
                .unwrap()
                .is_none()
        );
        assert_eq!(original, before);
    }

    #[test]
    fn unbound_foreign_and_client_reads_cannot_spend_the_write_action() {
        let kind =
            novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadAfterPrefixFailure;
        let fixture = controlled(kind.as_str());
        let (request, mut original) = reply(&fixture, 2, 1);
        let before = original.clone();
        assert!(
            write_root_read_fault(Some(&fixture.controls), &request, &mut original)
                .unwrap()
                .is_none()
        );
        assert_eq!(original, before);
        bind_fixture(&fixture, kind);
        let foreign = controlled(kind.as_str());
        let (request, mut original) = reply(&foreign, 2, 1);
        let before = original.clone();
        assert!(
            write_root_read_fault(Some(&fixture.controls), &request, &mut original)
                .unwrap()
                .is_none()
        );
        assert_eq!(original, before);
        let root = task(&fixture, 1);
        let client = RootResultRead::try_new(
            root,
            RootProfileId::V1,
            RootOutputKind::ClientRows,
            NonZeroU64::new(2),
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        assert!(
            write_root_read_fault(Some(&fixture.controls), &client, &mut original)
                .unwrap()
                .is_none()
        );
        assert!(fixture.role.scope().observations().is_empty());
    }

    #[test]
    fn fused_first_end_cannot_masquerade_as_an_incomplete_prefix() {
        let kind =
            novarocks_dev_controls::QueryLifecycleFaultKind::ConnectorWriteRootReadAfterPrefixFailure;
        let fixture = controlled(kind.as_str());
        bind_fixture(&fixture, kind);
        let (request, mut original) = reply(&fixture, 1, 0);
        let RootReadOutcome::Data(data) = &mut original.outcome else {
            unreachable!()
        };
        *data = RootResultData::try_new(
            data.kind(),
            data.sequence(),
            data.body().clone(),
            Some(RootResultEnd {
                sequence: NonZeroU64::new(2).unwrap(),
                output_rows: 1,
            }),
        )
        .unwrap();
        assert!(write_root_read_fault(Some(&fixture.controls), &request, &mut original).is_err());
        assert_eq!(event_count(&fixture, "claimed"), 1);
        assert_eq!(event_count(&fixture, "hit"), 0);
    }
}

#[cfg(test)]
mod observation_marker_tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_execution_types::root_result::{RootReadOutcome, RootResultData, RootResultEnd};
    use novarocks_execution_types::task_execution::identity::TaskIdentity;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_result_types::{RootOutputKind, RootProfileId};
    use std::num::NonZeroU64;

    fn sequence(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }

    fn reply(outcome: RootReadOutcome) -> RootResultReply {
        RootResultReply {
            root_task: TaskIdentity::new(
                QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(2).unwrap()).unwrap(),
                StageId::new(3).unwrap(),
                TaskId::new(4).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            profile: RootProfileId::V1,
            kind: RootOutputKind::ClientRows,
            accepted_consumed: 0,
            outcome,
        }
    }

    #[test]
    fn empty_end_observation_retains_exact_root_identity_and_original_row_count() {
        let reply = reply(RootReadOutcome::End(RootResultEnd {
            sequence: sequence(1),
            output_rows: 0,
        }));
        let marker = root_reply_marker(&reply).unwrap();
        assert!(marker.contains("query_hi=7 query_lo=9 attempt=2 stage=3 task=4"));
        assert!(marker.contains(&format!("backend={}", reply.root_task.worker_process_id())));
        assert!(marker.contains(
            "protocol=root-v1 outcome=end sequence=1 eos=true output_rows=0 payload_bytes=0"
        ));
        assert!(!marker.contains("packet_seq="));
        assert!(!marker.contains("status="));
    }

    #[test]
    fn data_observation_reports_eos_only_for_an_original_attached_end() {
        for end in [
            None,
            Some(RootResultEnd {
                sequence: sequence(2),
                output_rows: 17,
            }),
        ] {
            let reply = reply(RootReadOutcome::Data(
                RootResultData::try_new(
                    RootOutputKind::ClientRows,
                    sequence(1),
                    Bytes::from_static(b"original rows"),
                    end,
                )
                .unwrap(),
            ));
            let marker = root_reply_marker(&reply).unwrap();
            assert!(marker.contains("outcome=data sequence=1"));
            assert!(marker.contains("payload_bytes=13"));
            assert_eq!(marker.contains("eos=true"), end.is_some());
            assert_eq!(marker.contains("eos=false"), end.is_none());
            assert_eq!(
                marker.contains("end_sequence=2 output_rows=17"),
                end.is_some()
            );
        }
        let later = reply(RootReadOutcome::Data(
            RootResultData::try_new(
                RootOutputKind::ClientRows,
                sequence(2),
                Bytes::from_static(b"later rows"),
                None,
            )
            .unwrap(),
        ));
        assert!(root_reply_marker(&later).is_none());
    }

    #[test]
    fn control_outcomes_do_not_consume_finite_root_observations() {
        for outcome in [
            RootReadOutcome::AwaitTerminalControl,
            RootReadOutcome::AckOnly,
            RootReadOutcome::NotReady,
            RootReadOutcome::Retired,
        ] {
            assert!(root_reply_marker(&reply(outcome)).is_none());
        }
    }
}
