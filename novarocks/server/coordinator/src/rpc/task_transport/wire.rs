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

//! Pure coordinator RPC wire projections. No scheduling, metrics or logging.

use super::*;
use novarocks_proto::catalog::ParticipationCatalogAssignment;

/// Encodes one intent, projecting its own payloads back to the wire.
///
/// Nothing is handed in from outside: an intent carries its payloads behind a
/// fingerprint, and the codec that produced them is the only thing that can
/// recover them. Query options come from the immutable creation header.
pub fn encode_operation(intent: &OperationIntent) -> Result<proto::TaskOperation, String> {
    match intent {
        OperationIntent::CreationHeader(_) => {
            Err("creation header belongs to the Apply envelope".into())
        }
        // The two carriers were frozen once; a send only wraps them in this
        // operation's envelope.
        OperationIntent::CreateTask(request) => Ok(encode_create_task(
            request.envelope(),
            request.parts().fragment().content(),
            request.parts().metadata(),
        )),
        OperationIntent::UpdateTask(request) => {
            let domains = encode_task_domains(request.domains())?;
            Ok(encode_update_task(request, domains))
        }
        OperationIntent::AdvanceParticipationDomain(request) => {
            encode_participation_operation(request)
        }
        OperationIntent::CancelTask(request) => Ok(encode_cancel_task(*request)),
        OperationIntent::AbortParticipation(request) => Ok(encode_abort_participation(*request)),
        OperationIntent::ReleaseParticipation(request) => {
            Ok(encode_release_participation(*request))
        }
        // This read is its own RPC with its own response shape, so it has no
        // batch receipt to be answered by and can never be encoded as a batch item.
        #[cfg(test)]
        OperationIntent::FetchTaskDynamicFilters(_) => Err(format!(
            "{} is a separate RPC and has no operation-batch encoding",
            intent.kind()
        )),
    }
}

pub fn encode_task_domains(
    domains: &[novarocks_execution::task_execution::operation::TaskDomainUpdate],
) -> Result<Vec<proto::TaskDomainUpdate>, String> {
    domains
        .iter()
        .map(|domain| {
            codec_domain::encode_neutral_task_domain(domain, FieldPath::root("initial_domains"))
                .map_err(|error| error.to_string())
        })
        .collect()
}

pub fn encode_participation_operation(
    advance: &AdvanceParticipationDomain,
) -> Result<proto::TaskOperation, String> {
    let domain = codec_domain::encode_neutral_participation_domain(
        advance.domain(),
        FieldPath::root("advance_domain"),
    )
    .map_err(|error| error.to_string())?;
    Ok(encode_advance_participation_domain(advance, domain))
}

pub fn encode_header(
    header: &ParticipationCreationHeader,
) -> Result<proto::ParticipationCreationHeader, String> {
    let assignment =
        stored_message::<ParticipationCatalogAssignment>(header.catalog_binding().as_ref())
            .ok_or("header catalog assignment is not codec-produced")?;
    let filter = stored_message::<proto::RuntimeFilterContribution>(
        header.initial_runtime_filter().as_ref(),
    )
    .ok_or("header runtime filter is not a codec-produced contribution")?;
    let query_options = stored_message::<proto::QueryOptions>(header.query_options().as_ref())
        .ok_or("header query options are not codec-produced")?;
    let credential = stored_credential(header.initial_credential().material().as_ref())
        .ok_or("header credential is not codec-produced material")?;
    Ok(codec::encode_creation_header(
        header,
        assignment,
        filter.clone(),
        proto::ParticipationCredentialDomain {
            credential_domain_id: header.initial_credential().credential_domain_id().get(),
            epoch: header.initial_credential().epoch().get(),
            descriptors: credential.descriptors().to_vec(),
        },
        *query_options,
        std::time::Instant::now(),
    ))
}

/// Whether an owner consumes this kind's acknowledgement body.
///
/// `CancelTask` is deliberately absent even though its receipt carries a task
/// status on the wire. Per-task snapshots have exactly one publisher — the
/// status subscription — and reading the same fact from a second path would
/// let two producers publish status with no ordering between them, so a
/// cancel's status is observed through the subscription like every other.
pub(super) const fn consumes_ack_body(kind: OperationKind) -> bool {
    matches!(
        kind,
        OperationKind::CreationHeader
            | OperationKind::CreateTask
            | OperationKind::UpdateTask
            | OperationKind::UpdateParticipation
            | OperationKind::AbortParticipation
            | OperationKind::ReleaseParticipation
    )
}

pub(super) const fn is_applied(outcome: OperationOutcome) -> bool {
    matches!(
        outcome,
        OperationOutcome::Accepted | OperationOutcome::Idempotent
    )
}

/// Whether this exact operation result must carry its typed acknowledgement.
///
/// Abort differs from the other mutations: losing to an already-closing
/// participation is a successful stand-down observation even when the operation was
/// not newly applied. Its participation state is therefore part of the mandatory
/// receipt for every legal closing outcome.
pub(super) const fn consumes_ack_body_for_outcome(
    kind: OperationKind,
    outcome: OperationOutcome,
) -> bool {
    if matches!(kind, OperationKind::AbortParticipation) {
        return matches!(
            outcome,
            OperationOutcome::Accepted
                | OperationOutcome::Idempotent
                | OperationOutcome::ParticipationTerminalReceipt
                | OperationOutcome::Gone
        );
    }
    is_applied(outcome) && consumes_ack_body(kind)
}

/// One item this transport actually put on the wire.
#[derive(Copy, Clone, Debug)]
pub struct SentOperation {
    pub operation_id: TaskOperationId,
    pub kind: OperationKind,
    pub address: AckAddress,
}

/// What an acknowledgement body must be addressed to.
///
/// A receipt that agrees with itself proves nothing. This is the address the
/// coordinator actually sent to, so a body naming a different task or participation is
/// refused rather than read as this request's proof.
#[derive(Clone, Copy, Debug)]
pub enum AckAddress {
    Task(TaskIdentity),
    Participation(ParticipationRef),
    /// The kind carries no acknowledgement body.
    None,
}

impl AckAddress {
    pub fn of(intent: &OperationIntent) -> Self {
        match intent {
            OperationIntent::CreationHeader(request) => {
                Self::Participation(request.participation())
            }
            OperationIntent::CreateTask(request) => Self::Task(request.identity()),
            OperationIntent::UpdateTask(request) => Self::Task(request.identity()),
            OperationIntent::CancelTask(request) => Self::Task(request.identity()),
            OperationIntent::AdvanceParticipationDomain(request) => {
                Self::Participation(request.participation())
            }
            OperationIntent::AbortParticipation(request) => {
                Self::Participation(request.participation())
            }
            OperationIntent::ReleaseParticipation(request) => {
                Self::Participation(request.participation())
            }
            #[cfg(test)]
            OperationIntent::FetchTaskDynamicFilters(_) => Self::None,
        }
    }
}

/// Reads one applied receipt's acknowledgement body.
///
/// Called only for an applied outcome of a kind whose owner consumes a
/// receipt. A body that does not match its kind, or that is addressed
/// elsewhere, is an error and never a silently empty payload: an applied
/// create with no receipt is a protocol violation, not a create that carried
/// nothing.
pub fn project_ack_payload(
    kind: OperationKind,
    address: AckAddress,
    receipt: &proto::TaskOperationReceipt,
) -> Result<AckPayloadProjection, String> {
    let path = || FieldPath::root("apply_task_operations").field("receipts");
    let Some(proto::task_operation_receipt::Result::Verdict(verdict)) = &receipt.result else {
        return Err(format!(
            "{kind} requires a protocol verdict acknowledgement"
        ));
    };
    let body = verdict
        .ack
        .as_ref()
        .ok_or_else(|| format!("{kind} requires an acknowledgement body for this outcome"))?;
    let mut termination = None;
    let payload = match (kind, body, address) {
        (
            OperationKind::CreateTask,
            proto::task_operation_verdict::Ack::CreateTask(ack),
            AckAddress::Task(identity),
        ) => codec::decode_create_task_ack(ack, identity, path())
            .map(|receipt| AckPayload::Create(Box::new(receipt)))
            .map_err(|error| error.to_string()),
        (
            OperationKind::UpdateTask,
            proto::task_operation_verdict::Ack::UpdateTask(ack),
            AckAddress::Task(identity),
        ) => codec::decode_update_task_ack(ack, identity, path())
            .map(AckPayload::Update)
            .map_err(|error| error.to_string()),
        (
            OperationKind::CreationHeader
            | OperationKind::UpdateParticipation
            | OperationKind::AbortParticipation,
            proto::task_operation_verdict::Ack::Participation(ack),
            AckAddress::Participation(participation),
        ) => codec::decode_participation_ack(ack, participation, path())
            .map(|(receipt, cause)| {
                termination = cause.map(|cause| AckTerminationDiagnostic {
                    participation,
                    cause,
                    release: false,
                });
                AckPayload::Participation(receipt)
            })
            .map_err(|error| error.to_string()),
        (
            OperationKind::ReleaseParticipation,
            proto::task_operation_verdict::Ack::ReleaseParticipation(ack),
            AckAddress::Participation(participation),
        ) => {
            let decoded =
                codec::decode_release_ack(ack, path()).map_err(|error| error.to_string())?;
            termination = decoded
                .termination_cause
                .map(|cause| AckTerminationDiagnostic {
                    participation,
                    cause,
                    release: true,
                });
            release_payload(decoded, participation)
        }

        (kind, _, _) => Err(format!(
            "an applied {kind} carries an acknowledgement body of another kind"
        )),
    }?;
    Ok(AckPayloadProjection {
        payload,
        termination,
    })
}

pub(super) fn release_payload(
    decoded: codec::DecodedReleaseAck,
    participation: ParticipationRef,
) -> Result<AckPayload, String> {
    if decoded.participation != participation {
        return Err(
            "a release acknowledgement names a different participation than the request".to_owned(),
        );
    }
    Ok(AckPayload::Release {
        receipt: ParticipationReceipt::new(decoded.participation, decoded.state),
        outcome: decoded.outcome,
    })
}
impl SentOperation {
    pub fn of(intent: &OperationIntent) -> Self {
        Self {
            operation_id: intent.operation_id(),
            kind: intent.kind(),
            address: AckAddress::of(intent),
        }
    }
}
pub fn classify_apply_status(status: &tonic::Status) -> OperationDispatchResult {
    if novarocks_native_adapter::rpc_codec::is_operation_reply_preflight_failure(status) {
        // A reply arrived but its generated tree exceeded the original reply
        // grammar. This is a local refusal, never a Worker verdict or proof
        // of no remote effect. It must not authorize another dispatch.
        return OperationDispatchResult::ApplyReplyContractViolation;
    }
    // Remote NO_ERROR GOAWAY leaves this immutable operation's outcome unknown.
    if status.code() == tonic::Code::Internal
        && task_operation_h2_source(status).is_some_and(|source| {
            source.is_go_away
                && source.is_remote
                && source.reason == Some(u32::from(h2::Reason::NO_ERROR))
        })
    {
        return OperationDispatchResult::TransportUnknown;
    }
    match status.code() {
        tonic::Code::OutOfRange => OperationDispatchResult::ApplyReplyContractViolation,
        tonic::Code::Unavailable
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Cancelled
        | tonic::Code::Unknown => OperationDispatchResult::TransportUnknown,
        // A gRPC failure is never a Worker receipt. RPC ingress marks its
        // pre-admission category in metadata; an unmarked limit fails closed.
        tonic::Code::ResourceExhausted => OperationDispatchResult::IngressRejected(
            match status
                .metadata()
                .get("x-novarocks-ingress-rejection")
                .and_then(|value| value.to_str().ok())
            {
                Some("waiting_capacity") => {
                    crate::task_execution::operation::IngressRejection::WaitingCapacity
                }
                Some("body_limit") => crate::task_execution::operation::IngressRejection::BodyLimit,
                _ => crate::task_execution::operation::IngressRejection::UnclassifiedCapacity,
            },
        ),
        _ => OperationDispatchResult::NonWorkerRejected,
    }
}

pub(super) struct TaskOperationH2Source {
    pub(super) reason: Option<u32>,
    pub(super) is_go_away: bool,
    pub(super) is_reset: bool,
    pub(super) is_remote: bool,
    pub(super) is_library: bool,
    pub(super) is_io: bool,
    pub(super) io_kind: Option<std::io::ErrorKind>,
    pub(super) io_raw_os_error: Option<i32>,
}

impl fmt::Debug for TaskOperationH2Source {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskOperationH2Source")
            .field("reason", &self.reason)
            .field("is_go_away", &self.is_go_away)
            .field("is_reset", &self.is_reset)
            .field("is_remote", &self.is_remote)
            .field("is_library", &self.is_library)
            .field("is_io", &self.is_io)
            .field("io_kind", &self.io_kind)
            .field("io_raw_os_error", &self.io_raw_os_error)
            .finish()
    }
}

// Diagnostics borrow only the original typed source; messages grant no facts.
pub(super) fn task_operation_h2_source(status: &tonic::Status) -> Option<TaskOperationH2Source> {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<h2::Error>() {
            let io = error.get_io();
            return Some(TaskOperationH2Source {
                reason: error.reason().map(u32::from),
                is_go_away: error.is_go_away(),
                is_reset: error.is_reset(),
                is_remote: error.is_remote(),
                is_library: error.is_library(),
                is_io: error.is_io(),
                io_kind: io.map(std::io::Error::kind),
                io_raw_os_error: io.and_then(std::io::Error::raw_os_error),
            });
        }
        source = error.source();
    }
    None
}

/// Whether a status stream rejection is fatal to the attempt.
///
/// A subscription is an observation channel: a lost stream is recovered by
/// resubscribing from the applied revision, and only a typed rejection saying the
/// subscription itself is illegal or unauthorized can never be repaired that
/// way.
pub fn subscription_rejection_is_fatal(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::InvalidArgument
            | tonic::Code::DataLoss
            | tonic::Code::Unimplemented
            | tonic::Code::PermissionDenied
            | tonic::Code::Unauthenticated
            | tonic::Code::FailedPrecondition
            | tonic::Code::NotFound
    )
}

pub(crate) fn apply_method(control: bool) -> RpcMethod {
    if control {
        RpcMethod::ApplyTaskControlOperations
    } else {
        RpcMethod::ApplyTaskOperations
    }
}

pub enum EncodedMethodRequest {
    Ordinary(proto::ApplyTaskOperationsRequest),
    Control(proto::ApplyTaskControlOperationsRequest),
}

impl EncodedMethodRequest {
    pub(crate) fn response_max_bytes(&self) -> u64 {
        match self {
            Self::Ordinary(value) => value.response_max_bytes,
            Self::Control(value) => value.response_max_bytes,
        }
    }
}

pub struct EncodedMethodBatch {
    pub request: EncodedMethodRequest,
    pub items: usize,
    pub deadline: Duration,
}

impl EncodedMethodBatch {
    #[cfg(test)]
    pub(super) fn expires_at(&self, submitted_at: tokio::time::Instant) -> tokio::time::Instant {
        submitted_at + self.deadline
    }
}

/// A dispatch batch is a single physical request. A creation header has
/// its own budget and reply slot, even when no Task can share the request.
pub fn encode_apply_batch(
    intents: &[OperationIntent],
    budget: TransportBudget,
) -> Result<EncodedMethodBatch, String> {
    let first = intents.first().ok_or("empty Apply request")?;
    let method = first.method();
    let control = method == RpcMethod::ApplyTaskControlOperations;
    if method != apply_method(control) || intents.iter().any(|i| i.method() != method) {
        return Err("Apply batch crosses RPC methods".into());
    }
    let (header, items) = match first {
        OperationIntent::CreationHeader(header) => (Some(encode_header(header)?), &intents[1..]),
        _ => (None, intents),
    };
    let operations = items
        .iter()
        .map(encode_operation)
        .collect::<Result<Vec<_>, _>>()?;
    let wait = header
        .iter()
        .map(|h| h.envelope.as_ref())
        .chain(operations.iter().map(|op| op.envelope.as_ref()))
        .try_fold(u64::MAX, |n, envelope| {
            Ok::<_, String>(n.min(envelope.ok_or("missing Apply envelope")?.max_wait_millis))
        })?;
    if wait == 0 {
        return Err("expired Apply budget".into());
    }
    let response = crate::rpc::transport::apply_response_limit(budget.message_limits(), method);
    let request = match (control, header) {
        (true, None) => EncodedMethodRequest::Control(
            encode_control_operation_batch_with_response_limit(operations, budget, response)
                .map_err(|e| e.to_string())?,
        ),
        (false, None) => EncodedMethodRequest::Ordinary(
            encode_operation_batch_with_response_limit(operations, budget, response)
                .map_err(|e| e.to_string())?,
        ),
        (false, Some(header)) => EncodedMethodRequest::Ordinary(
            codec::encode_creation_batch(header, operations, budget, response)
                .map_err(|e| e.to_string())?,
        ),
        (true, Some(_)) => return Err("creation header cannot use the control method".into()),
    };
    Ok(EncodedMethodBatch {
        request,
        items: intents.len(),
        deadline: Duration::from_millis(wait),
    })
}
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CoveredEventValidationError {
    ProcessMismatch,
    QueryMismatch,
    Protocol(&'static str),
}

impl fmt::Display for CoveredEventValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProcessMismatch => {
                formatter.write_str("covered observation addresses another backend process")
            }
            Self::QueryMismatch => {
                formatter.write_str("covered observation addresses another participation")
            }
            Self::Protocol(detail) => formatter.write_str(detail),
        }
    }
}

pub(super) fn validate_covered_task_participation(
    identity: TaskIdentity,
    participation: ParticipationRef,
) -> Result<(), CoveredEventValidationError> {
    if identity.query_execution_id() != participation.query_execution_id() {
        return Err(CoveredEventValidationError::QueryMismatch);
    }
    if identity.worker_process_id() != participation.worker_process_id() {
        return Err(CoveredEventValidationError::ProcessMismatch);
    }
    Ok(())
}

pub fn validate_covered_event_participation(
    request: &RevisionStatusSubscription,
    event: &CoveredStatusStreamEvent,
) -> Result<(), CoveredEventValidationError> {
    let participation = request.participation;
    match &event.fact {
        CoveredStatusStreamFact::Status(status) => {
            validate_covered_task_participation(status.identity(), participation)?
        }
        CoveredStatusStreamFact::FinalCounters(receipt) => {
            validate_covered_task_participation(receipt.identity(), participation)?
        }
        CoveredStatusStreamFact::CatchUpComplete(_) | CoveredStatusStreamFact::Bookmark(_) => {}
    }
    match &event.fact {
        CoveredStatusStreamFact::CatchUpComplete(marker)
            if marker.generation != request.generation.get() =>
        {
            return Err(CoveredEventValidationError::Protocol(
                "covered catch-up names another stream generation",
            ));
        }
        CoveredStatusStreamFact::Bookmark(marker)
            if marker.generation != request.generation.get() =>
        {
            return Err(CoveredEventValidationError::Protocol(
                "covered bookmark names another stream generation",
            ));
        }
        _ => {}
    }
    Ok(())
}

/// A passive diagnostic fact; only the executor logs it.
#[derive(Clone, Debug)]
pub struct AckTerminationDiagnostic {
    pub participation: ParticipationRef,
    pub cause: novarocks_execution_types::task_execution::status::AbortCause,
    pub release: bool,
}
pub struct AckPayloadProjection {
    pub payload: AckPayload,
    pub termination: Option<AckTerminationDiagnostic>,
}
/// Decode one covered frame with the same strict shared codec as production.
pub use novarocks_rpc_codec::operation::decode_revision_status_event as decode_covered_status_event;
/// Return exactly one settlement per original position. The strict codec
/// validates order and multiplicity. On a malformed batch, keep independently
/// provable effects by their original IDs, without accepting the batch.
pub fn project_apply_response(
    sent: &[SentOperation],
    response: &proto::ApplyTaskOperationsResponse,
) -> Vec<AcknowledgementProjection> {
    let header = sent
        .first()
        .filter(|s| s.kind == OperationKind::CreationHeader);
    let items = &sent[usize::from(header.is_some())..];
    let ids = items.iter().map(|s| s.operation_id).collect::<Vec<_>>();
    let path = FieldPath::root("apply_task_operations_response");
    let mut projected = Vec::with_capacity(sent.len());
    let mut violation = false;
    match decode_receipt_batch(response, &ids, header.map(|s| s.operation_id), path.clone()) {
        Ok(decoded) => {
            if let (Some(s), Some(h), Some(r)) = (
                header,
                decoded.header_receipt.as_ref(),
                response.header_receipt.as_ref(),
            ) {
                projected.push(project_acknowledgement(s, h, r));
            }
            for ((s, h), r) in items.iter().zip(&decoded.receipts).zip(&response.receipts) {
                projected.push(project_acknowledgement(s, h, r));
            }
        }
        Err(_) => {
            violation = true;
            if let Some(s) = header {
                let exact = response.header_receipt.as_ref().and_then(|r| {
                    let h = codec::decode_receipt_header(r, path.clone().field("header_receipt"))
                        .ok()?;
                    (h.operation_id() == s.operation_id).then(|| project_acknowledgement(s, &h, r))
                });
                projected
                    .push(exact.unwrap_or_else(|| invalid(s, "unusable creation header receipt")));
            }
            let mut by_id = std::collections::HashMap::new();
            for (index, r) in response.receipts.iter().enumerate() {
                if let Ok(h) =
                    codec::decode_receipt_header(r, path.clone().field("receipts").index(index))
                {
                    by_id
                        .entry(h.operation_id())
                        .and_modify(|entry| *entry = None)
                        .or_insert(Some((h, r)));
                }
            }
            for s in items {
                projected.push(match by_id.remove(&s.operation_id).flatten() {
                    Some((h, r)) => project_acknowledgement(s, &h, r),
                    None => invalid(s, "missing or ambiguous Apply receipt"),
                });
            }
        }
    }
    if let Some(h) = header
        && projected[0]
            .acknowledgement
            .worker_outcome()
            .is_some_and(|v| !is_applied(v))
        && projected[1..]
            .iter()
            .any(|p| p.acknowledgement.is_applied())
    {
        // A positive Task receipt contradicts a rejected header. A rejection
        // cannot clear the caller's responsibility for this participation.
        projected[0] = invalid(h, "rejected creation header with an admitted Task");
    }
    if violation || projected.iter().any(|p| p.unreadable_ack.is_some()) {
        for p in &mut projected {
            p.reply_contract_violation = true;
        }
    }
    projected
}
fn invalid(item: &SentOperation, detail: &str) -> AcknowledgementProjection {
    AcknowledgementProjection {
        acknowledgement: OperationAcknowledgement::from_dispatch_result(
            item.operation_id,
            item.kind,
            OperationDispatchResult::ApplyReplyContractViolation,
            AckPayload::None,
        ),
        termination: None,
        unreadable_ack: Some(detail.to_owned()),
        reply_contract_violation: true,
    }
}
pub struct AcknowledgementProjection {
    pub acknowledgement: OperationAcknowledgement,
    pub termination: Option<AckTerminationDiagnostic>,
    pub reply_contract_violation: bool,
    pub unreadable_ack: Option<String>,
}
impl AcknowledgementProjection {
    fn plain(acknowledgement: OperationAcknowledgement) -> Self {
        Self {
            acknowledgement,
            termination: None,
            reply_contract_violation: false,
            unreadable_ack: None,
        }
    }
}
/// Builds one acknowledgement from one receipt, in its request item's order.
pub fn project_acknowledgement(
    item: &SentOperation,
    header: &ReceiptHeader,
    receipt: &proto::TaskOperationReceipt,
) -> AcknowledgementProjection {
    project_acknowledgement_with(item, header, || {
        project_ack_payload(item.kind, item.address, receipt)
    })
}
fn project_acknowledgement_with(
    item: &SentOperation,
    header: &ReceiptHeader,
    decode: impl FnOnce() -> Result<AckPayloadProjection, String>,
) -> AcknowledgementProjection {
    if let novarocks_execution_types::operation::OperationResult::DomainFailure {
        outcome,
        failure,
    } = header.result()
    {
        return AcknowledgementProjection::plain(OperationAcknowledgement::worker_domain_failure(
            item.operation_id,
            item.kind,
            *outcome,
            failure.clone(),
        ));
    }
    let outcome = header.outcome();
    if !consumes_ack_body_for_outcome(item.kind, outcome) {
        return AcknowledgementProjection::plain(
            OperationAcknowledgement::worker_receipt(
                item.operation_id,
                item.kind,
                outcome,
                AckPayload::None,
            )
            .with_detail(header.detail().cloned()),
        );
    }
    match decode() {
        Ok(projected) => AcknowledgementProjection {
            acknowledgement: OperationAcknowledgement::worker_receipt(
                item.operation_id,
                item.kind,
                outcome,
                projected.payload,
            )
            .with_detail(header.detail().cloned()),
            termination: projected.termination,
            reply_contract_violation: false,
            unreadable_ack: None,
        },
        Err(detail) => AcknowledgementProjection {
            acknowledgement: OperationAcknowledgement::from_dispatch_result(
                item.operation_id,
                item.kind,
                OperationDispatchResult::ApplyReplyContractViolation,
                AckPayload::None,
            ),
            termination: None,
            reply_contract_violation: true,
            unreadable_ack: Some(detail),
        },
    }
}
