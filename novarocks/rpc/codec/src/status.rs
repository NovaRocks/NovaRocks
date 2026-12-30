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

//! Task status and final task info codec.

use novarocks_execution_types::failure::{
    FailureClass, FailureEvidence, FailureFact, FailureReason, FailureRowPosition,
    RepresentationBoundary, RepresentationFacts, RepresentationLayout, ResourceDimension,
    ResourceFacts, ResourceScope,
};
use novarocks_execution_types::{
    MAX_SPLIT_PROGRESS_NODES, PlanNodeId, SplitProgress, TaskExecutionCounters,
};
use std::time::Duration;

use novarocks_execution_types::task_execution::domain::DomainVersion;
use novarocks_execution_types::task_execution::status::{
    AbortCause, CancelReason, DriverStats, DynamicFilterAdvertisement, FinalTaskInfo,
    LaneInputStats, OPERATOR_COUNTER_BUDGET, OperatorCounter, OperatorPosition, OperatorStats,
    OperatorTime, OperatorTimes, SAFE_DETAIL_MAX_BYTES, SafeDetail, TaskDiagnostics, TaskFailure,
    TaskFailurePhase, TaskInfo, TaskInfoUnavailable, TaskOutputFacts, TaskResourceFacts, TaskState,
    TaskStatus, TaskStatusVersion, TaskWriterFacts, TerminationDetail, UnixMillis,
};
use novarocks_execution_types::{FinalTaskInfoKey, TaskIdentity, TaskStopVersion};
use novarocks_proto::novarocks;

use crate::{FieldPath, ProtocolError};

use crate::identity::{decode_task_identity, encode_task_identity};
use crate::{inconsistent, invalid, invalid_enum, missing, out_of_range};

fn decode_state(value: i32, path: FieldPath) -> Result<TaskState, ProtocolError> {
    match novarocks::TaskState::try_from(value) {
        Ok(novarocks::TaskState::Planned) => Ok(TaskState::Planned),
        Ok(novarocks::TaskState::Running) => Ok(TaskState::Running),
        Ok(novarocks::TaskState::Finished) => Ok(TaskState::Finished),
        Ok(novarocks::TaskState::Canceling) => Ok(TaskState::Canceling),
        Ok(novarocks::TaskState::Canceled) => Ok(TaskState::Canceled),
        Ok(novarocks::TaskState::Aborting) => Ok(TaskState::Aborting),
        Ok(novarocks::TaskState::Aborted) => Ok(TaskState::Aborted),
        Ok(novarocks::TaskState::Failing) => Ok(TaskState::Failing),
        Ok(novarocks::TaskState::Failed) => Ok(TaskState::Failed),
        Ok(novarocks::TaskState::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "task state must be a known non-default value",
        )),
    }
}

fn encode_state(value: TaskState) -> i32 {
    let encoded = match value {
        TaskState::Planned => novarocks::TaskState::Planned,
        TaskState::Running => novarocks::TaskState::Running,
        TaskState::Finished => novarocks::TaskState::Finished,
        TaskState::Canceling => novarocks::TaskState::Canceling,
        TaskState::Canceled => novarocks::TaskState::Canceled,
        TaskState::Aborting => novarocks::TaskState::Aborting,
        TaskState::Aborted => novarocks::TaskState::Aborted,
        TaskState::Failing => novarocks::TaskState::Failing,
        TaskState::Failed => novarocks::TaskState::Failed,
    };
    encoded as i32
}

pub(crate) fn decode_cancel_reason(
    value: i32,
    path: FieldPath,
) -> Result<CancelReason, ProtocolError> {
    match novarocks::TaskCancelReason::try_from(value) {
        Ok(novarocks::TaskCancelReason::UpstreamNoLongerNeeded) => {
            Ok(CancelReason::UpstreamNoLongerNeeded)
        }
        Ok(novarocks::TaskCancelReason::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "cancel reason must be a known non-default value",
        )),
    }
}

pub(crate) fn encode_cancel_reason(value: CancelReason) -> i32 {
    let encoded = match value {
        CancelReason::UpstreamNoLongerNeeded => novarocks::TaskCancelReason::UpstreamNoLongerNeeded,
    };
    encoded as i32
}

pub(crate) fn decode_abort_cause(value: i32, path: FieldPath) -> Result<AbortCause, ProtocolError> {
    match novarocks::NodeExecutionAbortCause::try_from(value) {
        Ok(novarocks::NodeExecutionAbortCause::QueryFailed) => Ok(AbortCause::QueryFailed),
        Ok(novarocks::NodeExecutionAbortCause::Abandoned) => Ok(AbortCause::Abandoned),
        Ok(novarocks::NodeExecutionAbortCause::PeerTaskFailed) => Ok(AbortCause::PeerTaskFailed),
        Ok(novarocks::NodeExecutionAbortCause::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "abort cause must be a known non-default value",
        )),
    }
}

pub(crate) fn encode_abort_cause(value: AbortCause) -> i32 {
    let encoded = match value {
        AbortCause::QueryFailed => novarocks::NodeExecutionAbortCause::QueryFailed,
        AbortCause::Abandoned => novarocks::NodeExecutionAbortCause::Abandoned,
        AbortCause::PeerTaskFailed => novarocks::NodeExecutionAbortCause::PeerTaskFailed,
    };
    encoded as i32
}

use std::num::NonZeroU16;

fn decode_failure_class(value: i32, path: FieldPath) -> Result<FailureClass, ProtocolError> {
    match novarocks::FailureClass::try_from(value) {
        Ok(novarocks::FailureClass::Data) => Ok(FailureClass::Data),
        Ok(novarocks::FailureClass::Dependency) => Ok(FailureClass::Dependency),
        Ok(novarocks::FailureClass::Resource) => Ok(FailureClass::Resource),
        Ok(novarocks::FailureClass::Representation) => Ok(FailureClass::Representation),
        Ok(novarocks::FailureClass::Invariant) => Ok(FailureClass::Invariant),
        Ok(novarocks::FailureClass::Unexpected) => Ok(FailureClass::Unexpected),
        Ok(novarocks::FailureClass::Control) => Ok(FailureClass::Control),
        Ok(novarocks::FailureClass::Unsupported) => Ok(FailureClass::Unsupported),
        _ => Err(invalid_enum(
            path,
            "failure_class must be a known non-default value",
        )),
    }
}
fn encode_failure_class(value: FailureClass) -> i32 {
    match value {
        FailureClass::Data => novarocks::FailureClass::Data as i32,
        FailureClass::Dependency => novarocks::FailureClass::Dependency as i32,
        FailureClass::Resource => novarocks::FailureClass::Resource as i32,
        FailureClass::Representation => novarocks::FailureClass::Representation as i32,
        FailureClass::Invariant => novarocks::FailureClass::Invariant as i32,
        FailureClass::Unexpected => novarocks::FailureClass::Unexpected as i32,
        FailureClass::Control => novarocks::FailureClass::Control as i32,
        FailureClass::Unsupported => novarocks::FailureClass::Unsupported as i32,
    }
}
fn decode_failure_evidence(value: i32, path: FieldPath) -> Result<FailureEvidence, ProtocolError> {
    match novarocks::FailureEvidence::try_from(value) {
        Ok(novarocks::FailureEvidence::Originating) => Ok(FailureEvidence::Originating),
        Ok(novarocks::FailureEvidence::StopObservation) => Ok(FailureEvidence::StopObservation),
        _ => Err(invalid_enum(
            path,
            "failure_evidence must be a known non-default value",
        )),
    }
}
fn encode_failure_evidence(value: FailureEvidence) -> i32 {
    match value {
        FailureEvidence::Originating => novarocks::FailureEvidence::Originating as i32,
        FailureEvidence::StopObservation => novarocks::FailureEvidence::StopObservation as i32,
    }
}
fn decode_resource_scope(value: i32, path: FieldPath) -> Result<ResourceScope, ProtocolError> {
    match novarocks::FailureResourceScope::try_from(value) {
        Ok(novarocks::FailureResourceScope::Request) => Ok(ResourceScope::Request),
        Ok(novarocks::FailureResourceScope::Operator) => Ok(ResourceScope::Operator),
        Ok(novarocks::FailureResourceScope::Driver) => Ok(ResourceScope::Driver),
        Ok(novarocks::FailureResourceScope::Task) => Ok(ResourceScope::Task),
        Ok(novarocks::FailureResourceScope::Query) => Ok(ResourceScope::Query),
        Ok(novarocks::FailureResourceScope::Process) => Ok(ResourceScope::Process),
        _ => Err(invalid_enum(
            path,
            "resource_scope must be a known non-default value",
        )),
    }
}
fn encode_resource_scope(value: ResourceScope) -> i32 {
    match value {
        ResourceScope::Request => novarocks::FailureResourceScope::Request as i32,
        ResourceScope::Operator => novarocks::FailureResourceScope::Operator as i32,
        ResourceScope::Driver => novarocks::FailureResourceScope::Driver as i32,
        ResourceScope::Task => novarocks::FailureResourceScope::Task as i32,
        ResourceScope::Query => novarocks::FailureResourceScope::Query as i32,
        ResourceScope::Process => novarocks::FailureResourceScope::Process as i32,
    }
}
fn decode_resource_dimension(
    value: i32,
    path: FieldPath,
) -> Result<ResourceDimension, ProtocolError> {
    match novarocks::FailureResourceDimension::try_from(value) {
        Ok(novarocks::FailureResourceDimension::Bytes) => Ok(ResourceDimension::Bytes),
        Ok(novarocks::FailureResourceDimension::Items) => Ok(ResourceDimension::Items),
        Ok(novarocks::FailureResourceDimension::Positions) => Ok(ResourceDimension::Positions),
        _ => Err(invalid_enum(
            path,
            "resource_dimension must be a known non-default value",
        )),
    }
}
fn encode_resource_dimension(value: ResourceDimension) -> i32 {
    match value {
        ResourceDimension::Bytes => novarocks::FailureResourceDimension::Bytes as i32,
        ResourceDimension::Items => novarocks::FailureResourceDimension::Items as i32,
        ResourceDimension::Positions => novarocks::FailureResourceDimension::Positions as i32,
    }
}
fn decode_representation_boundary(
    value: i32,
    path: FieldPath,
) -> Result<RepresentationBoundary, ProtocolError> {
    match novarocks::FailureRepresentationBoundary::try_from(value) {
        Ok(novarocks::FailureRepresentationBoundary::MinimumUnit) => {
            Ok(RepresentationBoundary::MinimumUnit)
        }
        Ok(novarocks::FailureRepresentationBoundary::SingleOutput) => {
            Ok(RepresentationBoundary::SingleOutput)
        }
        _ => Err(invalid_enum(
            path,
            "representation_boundary must be a known non-default value",
        )),
    }
}
fn encode_representation_boundary(value: RepresentationBoundary) -> i32 {
    match value {
        RepresentationBoundary::MinimumUnit => {
            novarocks::FailureRepresentationBoundary::MinimumUnit as i32
        }
        RepresentationBoundary::SingleOutput => {
            novarocks::FailureRepresentationBoundary::SingleOutput as i32
        }
    }
}
fn decode_nonzero_u16(value: u32, path: FieldPath) -> Result<NonZeroU16, ProtocolError> {
    u16::try_from(value)
        .ok()
        .and_then(NonZeroU16::new)
        .ok_or_else(|| out_of_range(path, "identifier must be a nonzero u16"))
}
/// Decode the canonical neutral failure vocabulary without a Task envelope.
pub fn decode_failure_fact(
    src: &novarocks::FailureFact,
    path: FieldPath,
) -> Result<FailureFact, ProtocolError> {
    let class = decode_failure_class(src.class, path.clone().field("class"))?;
    let evidence = decode_failure_evidence(src.evidence, path.clone().field("evidence"))?;
    let reason = src.reason.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("reason"),
            "failure fact requires a reason",
        )
    })?;
    let reason = FailureReason::new(
        decode_nonzero_u16(reason.domain, path.clone().field("reason").field("domain"))?,
        decode_nonzero_u16(reason.code, path.clone().field("reason").field("code"))?,
    );
    let mut fact = match evidence {
        FailureEvidence::Originating => FailureFact::new(class, reason),
        FailureEvidence::StopObservation => {
            if class != FailureClass::Control {
                return Err(inconsistent(
                    path.clone().field("class"),
                    "stop observation requires Control class",
                ));
            }
            FailureFact::stop_observation(reason)
        }
    };
    if let Some(row) = &src.row_position {
        fact = fact.with_row_position(FailureRowPosition {
            selected_ordinal: row.selected_ordinal,
            batch_row: row.batch_row,
        });
    }
    if let Some(r) = &src.resource {
        fact = fact.with_resource(decode_resource_facts(r, path.clone().field("resource"))?);
    }
    if let Some(r) = &src.representation {
        let p = path.field("representation");
        let layout = r.layout.as_ref().ok_or_else(|| {
            missing(
                p.clone().field("layout"),
                "representation requires a layout",
            )
        })?;
        fact = fact.with_representation(RepresentationFacts {
            boundary: decode_representation_boundary(r.boundary, p.clone().field("boundary"))?,
            layout: RepresentationLayout {
                domain: decode_nonzero_u16(
                    layout.domain,
                    p.clone().field("layout").field("domain"),
                )?,
                code: decode_nonzero_u16(layout.code, p.field("layout").field("code"))?,
            },
            required: r.required,
            extent_limit: r.extent_limit,
            representable_prefix: r.representable_prefix,
        });
    }
    Ok(fact)
}
pub(crate) fn decode_resource_facts(
    r: &novarocks::FailureResourceFacts,
    p: FieldPath,
) -> Result<ResourceFacts, ProtocolError> {
    Ok(ResourceFacts {
        request_scope: r
            .request_scope
            .map(|v| decode_resource_scope(v, p.clone().field("request_scope")))
            .transpose()?,
        constraint_scope: r
            .constraint_scope
            .map(|v| decode_resource_scope(v, p.clone().field("constraint_scope")))
            .transpose()?,
        dimension: decode_resource_dimension(r.dimension, p.field("dimension"))?,
        requested: r.requested,
        required_growth: r.required_growth,
        limit: r.limit,
        live: r.live,
        committed: r.committed,
    })
}
pub(crate) fn encode_resource_facts(r: ResourceFacts) -> novarocks::FailureResourceFacts {
    novarocks::FailureResourceFacts {
        request_scope: r.request_scope.map(encode_resource_scope),
        constraint_scope: r.constraint_scope.map(encode_resource_scope),
        dimension: encode_resource_dimension(r.dimension),
        requested: r.requested,
        required_growth: r.required_growth,
        limit: r.limit,
        live: r.live,
        committed: r.committed,
    }
}

/// Encode the canonical neutral failure vocabulary without reclassification.
pub fn encode_failure_fact(fact: FailureFact) -> novarocks::FailureFact {
    novarocks::FailureFact {
        class: encode_failure_class(fact.class()),
        evidence: encode_failure_evidence(fact.evidence()),
        reason: Some(novarocks::FailureReason {
            domain: u32::from(fact.reason().domain()),
            code: u32::from(fact.reason().code()),
        }),
        row_position: fact
            .row_position()
            .map(|row| novarocks::FailureRowPosition {
                selected_ordinal: row.selected_ordinal,
                batch_row: row.batch_row,
            }),
        resource: fact.resource().map(encode_resource_facts),
        representation: fact
            .representation()
            .map(|r| novarocks::FailureRepresentationFacts {
                boundary: encode_representation_boundary(r.boundary),
                layout: Some(novarocks::FailureRepresentationLayout {
                    domain: u32::from(r.layout.domain.get()),
                    code: u32::from(r.layout.code.get()),
                }),
                required: r.required,
                extent_limit: r.extent_limit,
                representable_prefix: r.representable_prefix,
            }),
    }
}

fn decode_failure_phase(value: i32, path: FieldPath) -> Result<TaskFailurePhase, ProtocolError> {
    match novarocks::TaskFailurePhase::try_from(value) {
        Ok(novarocks::TaskFailurePhase::Preparation) => Ok(TaskFailurePhase::Preparation),
        Ok(novarocks::TaskFailurePhase::Execution) => Ok(TaskFailurePhase::Execution),
        Ok(novarocks::TaskFailurePhase::Unspecified) | Err(_) => {
            Err(invalid_enum(path, "task failure phase must be specified"))
        }
    }
}

fn encode_failure_phase(value: TaskFailurePhase) -> i32 {
    match value {
        TaskFailurePhase::Preparation => novarocks::TaskFailurePhase::Preparation as i32,
        TaskFailurePhase::Execution => novarocks::TaskFailurePhase::Execution as i32,
    }
}

/// Decodes bounded, already-redacted diagnostic text.
pub(crate) fn decode_safe_detail(
    value: &str,
    path: FieldPath,
) -> Result<SafeDetail, ProtocolError> {
    if value.len() > SAFE_DETAIL_MAX_BYTES {
        return Err(out_of_range(
            path,
            "safe detail exceeds the redacted text limit",
        ));
    }
    SafeDetail::new(value).map_err(|error| out_of_range(path, error.to_string()))
}

fn decode_termination(
    src: &novarocks::TaskTermination,
    path: FieldPath,
) -> Result<TerminationDetail, ProtocolError> {
    let cause = src
        .cause
        .as_ref()
        .ok_or_else(|| missing(path.clone(), "task termination requires a cause"))?;
    Ok(match cause {
        novarocks::task_termination::Cause::Canceled(value) => {
            TerminationDetail::Canceled(decode_cancel_reason(*value, path.field("canceled"))?)
        }
        novarocks::task_termination::Cause::Aborted(value) => {
            TerminationDetail::Aborted(decode_abort_cause(*value, path.field("aborted"))?)
        }
        novarocks::task_termination::Cause::Failed(failure) => {
            let failure_path = path.field("failed");
            let fact = failure.fact.as_ref().ok_or_else(|| {
                missing(
                    failure_path.clone().field("fact"),
                    "task failure requires producer facts",
                )
            })?;
            let fact = decode_failure_fact(fact, failure_path.clone().field("fact"))?;
            let detail = decode_safe_detail(
                &failure.safe_detail,
                failure_path.clone().field("safe_detail"),
            )?;
            let phase = decode_failure_phase(failure.phase, failure_path.field("phase"))?;
            TerminationDetail::Failed(TaskFailure::new_in_phase(fact, detail, phase))
        }
    })
}

fn encode_termination(value: &TerminationDetail) -> novarocks::TaskTermination {
    let cause = match value {
        TerminationDetail::Canceled(reason) => {
            novarocks::task_termination::Cause::Canceled(encode_cancel_reason(*reason))
        }
        TerminationDetail::Aborted(cause) => {
            novarocks::task_termination::Cause::Aborted(encode_abort_cause(*cause))
        }
        TerminationDetail::Failed(failure) => {
            novarocks::task_termination::Cause::Failed(novarocks::TaskFailure {
                fact: Some(encode_failure_fact(failure.fact())),
                safe_detail: failure.detail().as_str().to_owned(),
                phase: encode_failure_phase(failure.phase()),
            })
        }
    };
    novarocks::TaskTermination { cause: Some(cause) }
}

/// Decodes one immutable status snapshot.
pub fn decode_task_status(
    src: &novarocks::TaskStatus,
    path: FieldPath,
) -> Result<TaskStatus, ProtocolError> {
    let identity = src.identity.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("identity"),
            "task status requires an identity",
        )
    })?;
    let identity = decode_task_identity(identity, path.clone().field("identity"))?;
    let version = TaskStatusVersion::new(src.status_version)
        .map_err(|error| invalid(path.clone().field("status_version"), error.to_string()))?;
    let state = decode_state(src.state, path.clone().field("state"))?;
    let termination = match src.termination.as_ref() {
        Some(termination) => Some(decode_termination(
            termination,
            path.clone().field("termination"),
        )?),
        None => None,
    };
    let output = src.output.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("output"),
            "task status requires output facts",
        )
    })?;
    let mut facts = TaskOutputFacts::new(output.responsibility_complete);
    if let (Some(rows), Some(bytes)) = (output.buffered_rows, output.buffered_bytes) {
        facts = facts.with_buffered(rows, bytes);
    } else if output.buffered_rows.is_some() != output.buffered_bytes.is_some() {
        return Err(inconsistent(
            path.field("output"),
            "buffered rows and buffered bytes must be reported together",
        ));
    }

    let installed = src.installed.ok_or_else(|| {
        missing(
            path.clone().field("installed"),
            "task status requires an installed history fact",
        )
    })?;
    let status =
        TaskStatus::try_new_with_installed(identity, version, state, termination, facts, installed)
            .map_err(|error| inconsistent(path.clone(), error.to_string()))?;

    if src.split_progress.len() > MAX_SPLIT_PROGRESS_NODES
        || (!installed && !src.split_progress.is_empty())
    {
        return Err(inconsistent(
            path.clone().field("split_progress"),
            "split progress exceeds the installed fragment",
        ));
    }
    let mut progress = Vec::<SplitProgress>::with_capacity(src.split_progress.len());
    for item in &src.split_progress {
        let node = PlanNodeId::new(item.plan_node_id)
            .map_err(|error| invalid(path.clone().field("split_progress"), error.to_string()))?;
        if progress
            .last()
            .is_some_and(|last| last.plan_node_id >= node)
            || item.dequeued_through > item.received_through
            || item.window_bytes == 0
            || (item.closed && item.queued_items != 0)
            || (item.queued_items == 0 && item.queued_bytes != 0)
            || (!item.closed
                && (item.queued_items == 0) != (item.dequeued_through == item.received_through))
        {
            return Err(inconsistent(
                path.clone().field("split_progress"),
                "inconsistent split queue snapshot",
            ));
        }
        progress.push(SplitProgress {
            plan_node_id: node,
            received_through: item.received_through,
            dequeued_through: item.dequeued_through,
            queued_items: item.queued_items,
            queued_bytes: item.queued_bytes,
            window_bytes: item.window_bytes,
            closed: item.closed,
        });
    }
    let status = status.with_split_progress(progress.into());
    let status = match (src.dynamic_filter_version, src.dynamic_filter_domain_count) {
        (Some(version), Some(count)) => {
            let version = DomainVersion::new(version).map_err(|error| {
                invalid(
                    path.clone().field("dynamic_filter_version"),
                    error.to_string(),
                )
            })?;
            status.with_dynamic_filters(DynamicFilterAdvertisement::new(version, count))
        }
        (None, None) => status,
        _ => {
            return Err(inconsistent(
                path.clone(),
                "dynamic filter version and domain count must be reported together",
            ));
        }
    };

    let status = match src.resources.as_ref() {
        Some(resources) => {
            status.with_resources(decode_resources(resources, path.field("resources"))?)
        }
        None => status,
    };
    let status = match src.writer.as_ref() {
        Some(writer) => status.with_writer(decode_writer(writer)),
        None => status,
    };
    let status = match &src.diagnostics {
        Some(diagnostics) => status.with_diagnostics(decode_diagnostics(diagnostics)),
        None => status,
    };
    Ok(match &src.execution_counters {
        Some(counters) => status.with_execution_counters(decode_execution_counters(counters)),
        None => status,
    })
}

fn decode_diagnostics(src: &novarocks::TaskDiagnostics) -> TaskDiagnostics {
    TaskDiagnostics {
        created_at: src.created_unix_millis.map(UnixMillis),
        first_start_at: src.first_start_unix_millis.map(UnixMillis),
        last_start_at: src.last_start_unix_millis.map(UnixMillis),
        last_end_at: src.last_end_unix_millis.map(UnixMillis),
        ended_at: src.ended_unix_millis.map(UnixMillis),
        blocked: src.blocked_nanos.map(Duration::from_nanos),
        buffered_bytes: src.buffered_bytes,
    }
}

fn encode_diagnostics(value: TaskDiagnostics) -> novarocks::TaskDiagnostics {
    novarocks::TaskDiagnostics {
        created_unix_millis: value.created_at.map(|time| time.0),
        first_start_unix_millis: value.first_start_at.map(|time| time.0),
        last_start_unix_millis: value.last_start_at.map(|time| time.0),
        last_end_unix_millis: value.last_end_at.map(|time| time.0),
        ended_unix_millis: value.ended_at.map(|time| time.0),
        blocked_nanos: value.blocked.map(nanos),
        buffered_bytes: value.buffered_bytes,
    }
}

/// A nanosecond count that fills 64 bits stands for more than five centuries.
fn nanos(value: Duration) -> u64 {
    u64::try_from(value.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn decode_execution_counters(
    src: &novarocks::TaskExecutionCounters,
) -> TaskExecutionCounters {
    TaskExecutionCounters {
        total_drivers: src.total_drivers,
        queued_drivers: src.queued_drivers,
        running_drivers: src.running_drivers,
        completed_drivers: src.completed_drivers,
        processed_rows: src.processed_rows,
        physical_input_bytes: src.physical_input_bytes,
        internal_network_input_bytes: src.internal_network_input_bytes,
        physical_written_bytes: src.physical_written_bytes,
        committed_write_rows: src.committed_write_rows,
        unknown_write_rows: src.unknown_write_rows,
        cpu_time_nanos: src.cpu_time_nanos,
        blocked_drivers: src.blocked_drivers,
        waiting_for_memory: src.waiting_for_memory,
        scheduled_nanos: src.scheduled_nanos,
        physical_input_read_nanos: src.physical_input_read_nanos,
        physical_input_rows: src.physical_input_rows,
        internal_network_input_rows: src.internal_network_input_rows,
        processed_bytes: src.processed_bytes,
        output_rows: src.output_rows,
        output_bytes: src.output_bytes,
        written_rows: src.written_rows,
        logical_written_bytes: src.logical_written_bytes,
    }
}

pub(crate) fn encode_execution_counters(
    value: TaskExecutionCounters,
) -> novarocks::TaskExecutionCounters {
    novarocks::TaskExecutionCounters {
        total_drivers: value.total_drivers,
        queued_drivers: value.queued_drivers,
        running_drivers: value.running_drivers,
        completed_drivers: value.completed_drivers,
        processed_rows: value.processed_rows,
        physical_input_bytes: value.physical_input_bytes,
        internal_network_input_bytes: value.internal_network_input_bytes,
        physical_written_bytes: value.physical_written_bytes,
        committed_write_rows: value.committed_write_rows,
        unknown_write_rows: value.unknown_write_rows,
        cpu_time_nanos: value.cpu_time_nanos,
        blocked_drivers: value.blocked_drivers,
        waiting_for_memory: value.waiting_for_memory,
        scheduled_nanos: value.scheduled_nanos,
        physical_input_read_nanos: value.physical_input_read_nanos,
        physical_input_rows: value.physical_input_rows,
        internal_network_input_rows: value.internal_network_input_rows,
        processed_bytes: value.processed_bytes,
        output_rows: value.output_rows,
        output_bytes: value.output_bytes,
        written_rows: value.written_rows,
        logical_written_bytes: value.logical_written_bytes,
    }
}

fn decode_resources(
    src: &novarocks::TaskResourceFacts,
    path: FieldPath,
) -> Result<TaskResourceFacts, ProtocolError> {
    let mut facts = TaskResourceFacts::empty();
    if let Some(value) = src.memory_reservation_bytes {
        facts = facts.with_memory_reservation_bytes(value);
    }
    if let Some(value) = src.peak_memory_reservation_bytes {
        facts = facts.with_peak_memory_reservation_bytes(value);
    }
    if let Some(value) = src.cumulative_user_memory_byte_millis {
        facts = facts
            .try_with_cumulative_user_memory_byte_millis(value)
            .map_err(|error| {
                invalid(
                    path.field("cumulative_user_memory_byte_millis"),
                    error.to_string(),
                )
            })?;
    }
    Ok(facts)
}

fn decode_writer(src: &novarocks::TaskWriterFacts) -> TaskWriterFacts {
    match src.prepared_write_entries {
        Some(value) => TaskWriterFacts::empty().with_prepared_write_entries(value),
        None => TaskWriterFacts::empty(),
    }
}

pub fn encode_task_status(value: &TaskStatus) -> novarocks::TaskStatus {
    let filters = value.dynamic_filters();
    let resources = value.resources();
    novarocks::TaskStatus {
        identity: Some(encode_task_identity(value.identity())),
        status_version: value.version().get(),
        state: encode_state(value.state()),
        termination: value.termination().map(encode_termination),
        dynamic_filter_version: filters.map(|filters| filters.version().get()),
        dynamic_filter_domain_count: filters.map(DynamicFilterAdvertisement::domain_count),
        output: Some(novarocks::TaskOutputFacts {
            responsibility_complete: value.output().responsibility_complete(),
            buffered_rows: value.output().buffered_rows(),
            buffered_bytes: value.output().buffered_bytes(),
        }),
        resources: Some(novarocks::TaskResourceFacts {
            memory_reservation_bytes: resources.memory_reservation_bytes(),
            peak_memory_reservation_bytes: resources.peak_memory_reservation_bytes(),
            cumulative_user_memory_byte_millis: resources.cumulative_user_memory_byte_millis(),
        }),
        writer: value.writer().map(|writer| novarocks::TaskWriterFacts {
            prepared_write_entries: writer.prepared_write_entries(),
        }),
        installed: Some(value.installed()),
        split_progress: value
            .split_progress()
            .iter()
            .map(|item| novarocks::SplitProgress {
                plan_node_id: item.plan_node_id.get(),
                received_through: item.received_through,
                dequeued_through: item.dequeued_through,
                queued_items: item.queued_items,
                queued_bytes: item.queued_bytes,
                window_bytes: item.window_bytes,
                closed: item.closed,
            })
            .collect(),
        execution_counters: value.execution_counters().map(encode_execution_counters),
        diagnostics: value.diagnostics().map(encode_diagnostics),
    }
}

pub(crate) fn decode_final_task_info_key(
    identity: Option<&novarocks::TaskIdentity>,
    actual_stop_version: u64,
    path: FieldPath,
) -> Result<FinalTaskInfoKey, ProtocolError> {
    let identity_path = path.clone().field("identity");
    let identity =
        identity.ok_or_else(|| missing(identity_path.clone(), "task identity required"))?;
    let identity = decode_task_identity(identity, identity_path)?;
    let version = TaskStopVersion::new(actual_stop_version)
        .map_err(|error| invalid(path.field("actual_stop_version"), error.to_string()))?;
    Ok(FinalTaskInfoKey::new(identity, version))
}

fn decode_lane_inputs(
    value: &novarocks::TaskLaneInputs,
    path: FieldPath,
) -> Result<LaneInputStats, ProtocolError> {
    use novarocks::task_lane_inputs::State;
    let join = |low: u64, high: u64| u128::from(low) | (u128::from(high) << 64);
    let instances = value.instances;
    let nonempty = value.nonempty;
    let sum = join(value.sum_low, value.sum_high);
    let sum_squares = join(value.sum_squares_low, value.sum_squares_high);
    let empty = instances == 0 && nonempty == 0 && sum == 0 && sum_squares == 0;
    match State::try_from(value.state) {
        Ok(State::NotApplicable) if empty => Ok(LaneInputStats::NotApplicable),
        Ok(State::Incomplete) if empty => Ok(LaneInputStats::Incomplete),
        Ok(State::Complete)
            if instances > 0
                && nonempty <= instances
                && (nonempty == 0) == (sum == 0)
                && (sum == 0) == (sum_squares == 0)
                && u128::from(nonempty) <= sum
                && sum <= sum_squares =>
        {
            Ok(LaneInputStats::Complete {
                instances,
                nonempty,
                sum,
                sum_squares,
            })
        }
        Ok(State::Unspecified) | Err(_) => Err(invalid_enum(
            path.field("state"),
            "lane input state must be a known non-default value",
        )),
        _ => Err(inconsistent(
            path,
            "lane input statistics do not match the reported state",
        )),
    }
}

fn encode_lane_inputs(value: LaneInputStats) -> novarocks::TaskLaneInputs {
    use novarocks::task_lane_inputs::State;
    let mut wire = novarocks::TaskLaneInputs::default();
    wire.state = match value {
        LaneInputStats::NotApplicable => State::NotApplicable,
        LaneInputStats::Incomplete => State::Incomplete,
        LaneInputStats::Complete {
            instances,
            nonempty,
            sum,
            sum_squares,
        } => {
            wire.instances = instances;
            wire.nonempty = nonempty;
            wire.sum_low = sum as u64;
            wire.sum_high = (sum >> 64) as u64;
            wire.sum_squares_low = sum_squares as u64;
            wire.sum_squares_high = (sum_squares >> 64) as u64;
            State::Complete
        }
    } as i32;
    wire
}

/// Decode only the requested Task and first actual-stop version.
pub fn decode_final_task_info(
    expected: FinalTaskInfoKey,
    src: &novarocks::FinalTaskInfo,
    path: FieldPath,
) -> Result<FinalTaskInfo, ProtocolError> {
    let key =
        decode_final_task_info_key(src.identity.as_ref(), src.actual_stop_version, path.clone())?;
    expected
        .identity()
        .verify_matches(key.identity())
        .map_err(|error| inconsistent(path.clone().field("identity"), error.to_string()))?;
    if key.stop_version() != expected.stop_version() {
        return Err(inconsistent(
            path.clone().field("actual_stop_version"),
            "final task info does not answer the requested actual-stop version",
        ));
    }
    let operator_stats = decode_operator_rows(&src.operator_stats, &path)?;
    Ok(FinalTaskInfo::new(
        key,
        operator_stats,
        src.operator_stats_truncated,
    ))
}

fn decode_operator_rows(
    rows: &[novarocks::TaskOperatorStats],
    path: &FieldPath,
) -> Result<Vec<OperatorStats>, ProtocolError> {
    let path = path.clone().field("operator_stats");
    rows.iter()
        .enumerate()
        .map(|(index, row)| decode_operator_stats(row, path.clone().index(index)))
        .collect()
}

fn decode_operator_stats(
    entry: &novarocks::TaskOperatorStats,
    path: FieldPath,
) -> Result<OperatorStats, ProtocolError> {
    let operator = decode_safe_detail(&entry.operator, path.clone().field("operator"))?;
    let mut stats = OperatorStats::new(entry.plan_node_id, operator);
    match (entry.pipeline_id, entry.operator_id) {
        (Some(pipeline_id), Some(operator_id)) => {
            stats = stats.with_position(OperatorPosition {
                pipeline_id,
                operator_id,
            });
        }
        (None, None) => {}
        _ => {
            return Err(inconsistent(
                path,
                "a pipeline and an operator position must be reported together",
            ));
        }
    }
    if let Some(bytes) = entry.input_bytes {
        stats = stats.with_input_bytes(bytes);
    }
    if let Some(bytes) = entry.output_bytes {
        stats = stats.with_output_bytes(bytes);
    }
    if let Some(instances) = entry.instances {
        stats = stats.with_instances(instances);
    }
    if let Some(times) = &entry.times {
        let time = |cpu, wall| OperatorTime {
            cpu: Duration::from_nanos(cpu),
            wall: Duration::from_nanos(wall),
        };
        stats = stats.with_times(OperatorTimes {
            add_input: time(times.add_input_cpu_nanos, times.add_input_wall_nanos),
            get_output: time(times.get_output_cpu_nanos, times.get_output_wall_nanos),
            finish: time(times.finish_cpu_nanos, times.finish_wall_nanos),
            blocked: Duration::from_nanos(times.blocked_wall_nanos),
        });
    }
    // The two row counts are decoded independently because the wire, the
    // domain type and the producing profile all model them independently.
    // Requiring both would drop a counter the producer did observe and
    // report it as never observed.
    if let Some(input) = entry.input_rows {
        stats = stats.with_input_rows(input);
    }
    if let Some(output) = entry.output_rows {
        stats = stats.with_output_rows(output);
    }
    if let Some(millis) = entry.wall_time_millis {
        stats = stats.with_wall_time(Duration::from_millis(millis));
    }
    if let Some(peak) = entry.peak_memory_bytes {
        stats = stats.with_peak_memory_bytes(peak);
    }
    if let Some(inputs) = &entry.lane_inputs {
        stats = stats.with_lane_inputs(decode_lane_inputs(
            inputs,
            path.clone().field("lane_inputs"),
        )?);
    }
    if entry.counters.len() > OPERATOR_COUNTER_BUDGET {
        return Err(out_of_range(
            path.clone().field("counters"),
            "operator counter count exceeds the hard limit",
        ));
    }
    if !entry.counters.is_empty() {
        let mut counters = Vec::with_capacity(entry.counters.len());
        for (counter_index, counter) in entry.counters.iter().enumerate() {
            let counter_path = path.clone().field("counters").index(counter_index);
            let name = decode_safe_detail(&counter.name, counter_path.field("name"))?;
            counters.push(OperatorCounter::new(name, counter.value));
        }
        stats = stats.with_counters(counters);
    }
    // Preserved rather than recomputed: the producer is the only owner
    // that knows whether its subtree had more counters than fitted, and a
    // set that arrives exactly at the budget is indistinguishable from one
    // that was cut to it.
    if entry.counters_truncated {
        stats = stats.with_counters_truncated();
    }
    Ok(stats)
}

fn encode_operator_stats(entry: &OperatorStats) -> novarocks::TaskOperatorStats {
    novarocks::TaskOperatorStats {
        plan_node_id: entry.plan_node_id(),
        operator: entry.operator().as_str().to_owned(),
        input_rows: entry.input_rows(),
        output_rows: entry.output_rows(),
        wall_time_millis: entry.wall_time().map(|value| value.as_millis() as u64),
        counters: entry
            .counters()
            .iter()
            .map(|counter| novarocks::TaskOperatorCounter {
                name: counter.name().as_str().to_owned(),
                value: counter.value(),
            })
            .collect(),
        counters_truncated: entry.counters_truncated(),
        peak_memory_bytes: entry.peak_memory_bytes(),
        lane_inputs: entry.lane_inputs().map(encode_lane_inputs),
        pipeline_id: entry.position().map(|position| position.pipeline_id),
        operator_id: entry.position().map(|position| position.operator_id),
        input_bytes: entry.input_bytes(),
        output_bytes: entry.output_bytes(),
        instances: entry.instances(),
        times: entry.times().map(|times| novarocks::TaskOperatorTimes {
            add_input_cpu_nanos: nanos(times.add_input.cpu),
            add_input_wall_nanos: nanos(times.add_input.wall),
            get_output_cpu_nanos: nanos(times.get_output.cpu),
            get_output_wall_nanos: nanos(times.get_output.wall),
            finish_cpu_nanos: nanos(times.finish.cpu),
            finish_wall_nanos: nanos(times.finish.wall),
            blocked_wall_nanos: nanos(times.blocked),
        }),
    }
}

pub fn encode_final_task_info(value: &FinalTaskInfo) -> novarocks::FinalTaskInfo {
    novarocks::FinalTaskInfo {
        identity: Some(encode_task_identity(value.key().identity())),
        actual_stop_version: value.key().stop_version().get(),
        operator_stats: value
            .operator_stats()
            .iter()
            .map(encode_operator_stats)
            .collect(),
        operator_stats_truncated: value.operator_stats_truncated(),
    }
}

/// The inner result is the worker's answer about exactly this Task.
pub fn decode_task_info_response(
    expected: TaskIdentity,
    src: &novarocks::GetTaskInfoResponse,
    path: FieldPath,
) -> Result<Result<TaskInfo, TaskInfoUnavailable>, ProtocolError> {
    use novarocks::get_task_info_response::Result as Reply;
    let info = match &src.result {
        Some(Reply::Info(info)) => info,
        Some(Reply::Unavailable(reason)) => {
            use novarocks::TaskInfoUnavailable as Wire;
            return Ok(Err(match Wire::try_from(*reason) {
                Ok(Wire::NotFound) => TaskInfoUnavailable::NotFound,
                Ok(Wire::NotReadable) => TaskInfoUnavailable::NotReadable,
                Ok(Wire::ReplyCapacityExceeded) => TaskInfoUnavailable::ReplyCapacityExceeded,
                Ok(Wire::Unspecified) | Err(_) => {
                    return Err(invalid_enum(
                        path.field("unavailable"),
                        "the reason must be a known non-default value",
                    ));
                }
            }));
        }
        None => return Err(missing(path, "a Task info reply requires a result")),
    };
    let path = path.field("info");
    let status_path = path.clone().field("status");
    let status = info
        .status
        .as_ref()
        .ok_or_else(|| missing(status_path.clone(), "Task info requires a status"))?;
    let status = decode_task_status(status, status_path.clone())?;
    expected
        .verify_matches(status.identity())
        .map_err(|error| inconsistent(status_path.field("identity"), error.to_string()))?;
    let drivers = info
        .drivers
        .iter()
        .enumerate()
        .map(|(index, driver)| {
            Ok(DriverStats {
                pipeline_id: driver.pipeline_id,
                started_at: driver.started_unix_millis.map(UnixMillis),
                cpu: Duration::from_nanos(driver.cpu_nanos),
                scheduled: Duration::from_nanos(driver.scheduled_nanos),
                blocked: Duration::from_nanos(driver.blocked_nanos),
                operators: decode_operator_rows(
                    &driver.operator_stats,
                    &path.clone().field("drivers").index(index),
                )?,
            })
        })
        .collect::<Result<_, ProtocolError>>()?;
    Ok(Ok(TaskInfo {
        status,
        operators: decode_operator_rows(&info.operator_stats, &path)?,
        drivers,
    }))
}

pub fn encode_task_info_response(
    value: Result<&TaskInfo, TaskInfoUnavailable>,
) -> novarocks::GetTaskInfoResponse {
    use novarocks::get_task_info_response::Result as Reply;
    let result = match value {
        Ok(info) => Reply::Info(novarocks::TaskInfo {
            status: Some(encode_task_status(&info.status)),
            operator_stats: info.operators.iter().map(encode_operator_stats).collect(),
            drivers: info
                .drivers
                .iter()
                .map(|driver| novarocks::TaskDriverStats {
                    pipeline_id: driver.pipeline_id,
                    started_unix_millis: driver.started_at.map(|time| time.0),
                    cpu_nanos: nanos(driver.cpu),
                    scheduled_nanos: nanos(driver.scheduled),
                    blocked_nanos: nanos(driver.blocked),
                    operator_stats: driver.operators.iter().map(encode_operator_stats).collect(),
                })
                .collect(),
        }),
        Err(reason) => {
            use novarocks::TaskInfoUnavailable as Wire;
            Reply::Unavailable(match reason {
                TaskInfoUnavailable::NotFound => Wire::NotFound,
                TaskInfoUnavailable::NotReadable => Wire::NotReadable,
                TaskInfoUnavailable::ReplyCapacityExceeded => Wire::ReplyCapacityExceeded,
            } as i32)
        }
    };
    novarocks::GetTaskInfoResponse {
        result: Some(result),
    }
}
