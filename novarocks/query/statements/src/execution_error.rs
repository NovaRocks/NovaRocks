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
//! Query-owned decisions over immutable producer-authored execution facts.
//!
//! A failure site is evidence, not a second Task conclusion or a recovery
//! instruction. Transport loss must be authored where it was actually observed;
//! capacity, a local timeout and an answered remote refusal cannot manufacture it.

#[cfg(test)]
use novarocks_coordination_types::AttemptFailureClass;
use novarocks_execution_types::{QueryExecutionId, StageId};
use novarocks_execution_types::{
    TaskFailurePhase,
    failure::{FailureClass, FailureProjection, ResourceScope, memory_reason},
    local_memory::{
        LocalMemoryConsumer, LocalMemoryConsumers, LocalMemoryLimitFacts, ProcessMemoryLimitFacts,
    },
};
#[cfg(test)]
use novarocks_execution_types::{
    TaskIdentity,
    failure::{FailureFact, FailureReason, domain},
};
use novarocks_user_error::{
    ErrorCodeDescriptor, ErrorCodeId, ErrorCodeStatus, ErrorPhase, RetryClass, UserError,
};
#[cfg(test)]
use std::num::NonZeroU16;

pub use novarocks_coordination_types::{
    ClusterMemoryFailure, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
    TASK_PROTOCOL_IDENTITY_MISMATCH_REASON,
};

/// Scan admission is shared by queries and write sources. Relation preparation
/// preserves the original domain cause, without the outer connector wrapper.
pub fn scan_admission_detail(source: &novarocks_failure_types::SharedFailureCause) -> Option<&str> {
    use novarocks_failure_types::connector_reason::{
        InvalidColumnProperty, PartitionFilterRequired,
    };
    if let Some(failure) = source.downcast_ref::<PartitionFilterRequired>() {
        return Some(&failure.0);
    }
    source
        .downcast_ref::<InvalidColumnProperty>()
        .map(|failure| failure.0.as_str())
        .or_else(|| {
            source
                .downcast_ref::<novarocks_connector_types::ConnectorError>()?
                .public_failure_detail()
        })
}

/// The connector explicitly approved its bounded diagnostic for protocol use.
pub fn has_explicit_connector_detail(error: &crate::session_error::QueryServiceError) -> bool {
    use novarocks_connector_api::connector::ConnectorMutationFailure;
    use novarocks_connector_types::ConnectorError;
    let Some(cause) = selected_cause(error) else {
        return false;
    };
    cause
        .downcast_ref::<ConnectorError>()
        .or_else(|| {
            cause
                .downcast_ref::<ConnectorMutationFailure>()?
                .connector_source()
        })
        .and_then(ConnectorError::public_failure_detail)
        .is_some()
}

/// Borrow a Connector's opted-in public rendering from the original retained
/// source. The selected failure still owns its class, reason and disposition.
pub fn prefixed_connector_failure_detail(
    error: &crate::session_error::QueryServiceError,
) -> Option<&str> {
    use novarocks_connector_api::connector::ConnectorMutationFailure;
    use novarocks_connector_types::ConnectorError;
    use novarocks_failure_types::SharedFailureCause;

    let selected = error.execution_failure()?.fact();
    let cause = error
        .failure_cause()
        .filter(|cause| cause.failure_fact() == selected)?;
    if let Some(detail) = cause.prefixed_public_detail() {
        return Some(detail);
    }
    let connector = cause.downcast_ref::<ConnectorError>().or_else(|| {
        cause
            .downcast_ref::<ConnectorMutationFailure>()?
            .connector_source()
    })?;
    let origin = std::error::Error::source(connector)?.downcast_ref::<SharedFailureCause>()?;
    if origin.failure_fact() != selected {
        return None;
    }
    origin.prefixed_public_detail()
}

/// The complete text of an optimizer that used up its own time limit. Error
/// conversion shortens it or puts a general text in its place, and keeps the
/// cause.
pub fn optimizer_timeout_message(
    error: &crate::session_error::QueryServiceError,
) -> Option<String> {
    let selected = error.execution_failure()?.fact();
    if selected.reason() != novarocks_failure_types::sql_reason::OPTIMIZER_TIMEOUT {
        return None;
    }
    let cause = selected_cause(error)?;
    std::error::Error::source(&cause).map(ToString::to_string)
}

/// Compilation keeps its original source in the compile control sidecar.
fn selected_cause(
    error: &crate::session_error::QueryServiceError,
) -> Option<novarocks_failure_types::SharedFailureCause> {
    use novarocks_scalar_types::CompileControlError;

    let selected = error.execution_failure()?.fact();
    let compiler = match error.compile_control_error() {
        Some(CompileControlError::Source(cause)) => Some(cause),
        _ => None,
    };
    error
        .failure_cause()
        .cloned()
        .into_iter()
        .chain(compiler)
        .find(|cause| cause.failure_fact() == selected)
}

/// Project the publication verdict from the original terminal for a specific
/// data mutation. The statement tag is selected at admission, not from SQL text.
pub fn data_mutation_publication_effect(
    error: &crate::session_error::QueryServiceError,
    tag: &str,
) -> Option<crate::api::StatementExternalEffectDisposition> {
    use crate::api::StatementExternalEffectDisposition as Effect;
    use novarocks_connector_types::{LakePublicationDisposition as Verdict, LakePublicationFamily};
    let terminal = error.publication_terminal()?;
    if terminal.header().family() != LakePublicationFamily::DataMutation
        || !terminal
            .client_statement_tag()
            .is_some_and(|actual| actual.as_str() == tag)
    {
        return None;
    }
    Some(match terminal.disposition() {
        Verdict::KnownUncommitted => Effect::KnownUncommitted,
        Verdict::CommitUnknown => Effect::CommitUnknown,
        Verdict::KnownCommitted => Effect::KnownCommitted,
    })
}

pub trait ExecutionFailurePresentation {
    fn descriptor(&self) -> SqlExecutionErrorDescriptor;
    fn user_error(&self) -> UserError;
    fn row_match_violation_message(&self) -> Option<&'static str>;
}

/// Only the coordinator's original admission decision identifies the group failure.
fn admission_kind(input: &ExecutionFailureInput) -> Option<SqlExecutionErrorKind> {
    use SqlExecutionErrorKind as K;
    use novarocks_query_admission as admission;
    let fact = input.fact();
    if fact.evidence() != novarocks_execution_types::failure::FailureEvidence::Originating
        || !matches!(input.site(), ExecutionFailureSite::Coordinator)
    {
        return None;
    }
    Some(match (fact.class(), fact.reason()) {
        (FailureClass::Data, admission::NO_MATCHING_GROUP) => K::NoMatchingGroup,
        (FailureClass::Invariant, admission::MISSING_CAPTURE) => K::MissingGroupCapture,
        (FailureClass::Invariant, admission::EMPTY_SEGMENT) => K::EmptyGroupSegment,
        (FailureClass::Invariant, admission::PARENT_HAS_WAITERS) => K::GroupParentHasWaiters,
        (FailureClass::Invariant, admission::POLICY_CONFLICT) => K::GroupPolicyConflict,
        (FailureClass::Invariant, admission::NON_LEAF) => K::InvalidResourceGroup,
        (FailureClass::Invariant, admission::INVALID_GROUP_CONTEXT) => K::InvalidGroupContext,
        (FailureClass::Resource, admission::QUERY_QUEUE_FULL) => K::QueryQueueFull,
        (FailureClass::Data, admission::NON_POSITIVE_QUERY_PRIORITY) => K::NonPositiveQueryPriority,
        _ => return None,
    })
}

/// Admission renders its public detail before the statement boundary. Group paths
/// are separate, authorized query observations and never part of this message.
pub fn admission_detail(input: &ExecutionFailureInput) -> Option<&str> {
    admission_kind(input).map(|_| input.detail().as_str())
}

impl ExecutionFailurePresentation for ExecutionFailureInput {
    fn descriptor(&self) -> SqlExecutionErrorDescriptor {
        use SqlExecutionErrorKind as K;
        let kind = if let Some(reason) = self.cluster_memory_failure() {
            match reason {
                ClusterMemoryFailure::Pressure => K::ClusterOutOfMemory,
                ClusterMemoryFailure::UserLimit(_) | ClusterMemoryFailure::TotalLimit(_) => K::ExceededGlobalMemoryLimit,
            }
        } else if self.fact().evidence()
            == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site(), ExecutionFailureSite::Coordinator)
            && self.fact().class() == QueryFailureReason::Cancelled.failure_fact().class()
            && self.fact().reason() == QueryFailureReason::Cancelled.failure_fact().reason()
        {
            K::Cancelled
        } else if self.fact().evidence()
            == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site(), ExecutionFailureSite::Coordinator)
            && self.fact().class() == QueryFailureReason::DeadlineExceeded.failure_fact().class()
            && self.fact().reason() == QueryFailureReason::DeadlineExceeded.failure_fact().reason()
        {
            K::DeadlineExceeded
        } else if let Some(kind) = admission_kind(self) {
            kind
        } else if self.fact().evidence()
            == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site(), ExecutionFailureSite::Coordinator)
            && self.fact().class() == QueryFailureReason::CommitUnknown.failure_fact().class()
            && self.fact().reason() == QueryFailureReason::CommitUnknown.failure_fact().reason()
        {
            K::CommitUnknown
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES
        {
            K::MergeTargetRowMultipleMatches
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_failure_types::sql_reason::UPDATE_TARGET_ROW_MULTIPLE_MATCHES
        {
            K::UpdateTargetRowMultipleMatches
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE
        {
            K::NumericOutOfRange
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason() == novarocks_function_types::kernel_failure::DIVISION_BY_ZERO
        {
            K::DivisionByZero
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_function_types::kernel_failure::INVALID_CAST_ARGUMENT
        {
            K::InvalidCastArgument
        } else if self.fact().class() == FailureClass::Data
            && matches!(
                self.fact().reason(),
                novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT
                    | novarocks_failure_types::connector_reason::TABLE_FUNCTION_ARGUMENT_INVALID
            )
        {
            K::InvalidFunctionArgument
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason() == novarocks_function_types::kernel_failure::INVALID_WINDOW_FRAME
        {
            K::InvalidWindowFrame
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason() == novarocks_function_types::kernel_failure::INVALID_ARGUMENTS
        {
            K::InvalidArguments
        } else if self.fact().class() == FailureClass::Data
            && matches!(
                self.fact().reason(),
                novarocks_function_types::kernel_failure::TEMPORAL_INTERNAL
                    | novarocks_failure_types::kernel_reason::INVALID_HYPER_LOG_LOG
                    | novarocks_failure_types::kernel_reason::INVALID_QDIGEST
                    | novarocks_failure_types::kernel_reason::INVALID_QDIGEST_QUANTILE
                    | novarocks_failure_types::kernel_reason::INVALID_SETDIGEST
                    | novarocks_failure_types::kernel_reason::INVALID_TDIGEST
                    | novarocks_failure_types::kernel_reason::INVALID_TDIGEST_QUANTILE
                    | novarocks_failure_types::kernel_reason::INVALID_TDIGEST_SAMPLE)
        {
            K::Unexpected
        } else if self.fact().class() == FailureClass::Data
            && matches!(
                self.fact().reason(),
                novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE
                    | novarocks_function_types::kernel_failure::ARRAY_ELEMENT_COMPARISON_INDETERMINATE
                    | novarocks_function_types::kernel_failure::UNSUPPORTED_TEMPORAL
            )
        {
            K::Unsupported
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_function_types::kernel_failure::EXCEEDED_FUNCTION_MEMORY_LIMIT
        {
            K::ExceededFunctionMemoryLimit
        } else if self.fact().class() == FailureClass::Data
            && self.fact().reason()
                == novarocks_function_types::kernel_failure::UNKNOWN_EPOCH_TIME_ZONE
        {
            K::UnknownEpochTimeZone
        } else if self.fact().class() == FailureClass::Unsupported
            && self.fact().reason()
                == novarocks_failure_types::execution_reason::RECURSION_DEPTH_EXCEEDED
        {
            K::RecursionDepthExceeded
        } else if self.fact().class()==FailureClass::Data && self.fact().reason()==novarocks_failure_types::execution_reason::SUBQUERY_MULTIPLE_ROWS{
            K::SubqueryMultipleRows
        } else if is_local_memory_limit_failure(self) {
            match local_memory_facts(self) {
                Ok(_) => K::ExceededLocalMemoryLimit,
                Err(_) => K::Invariant,
            }
        } else if self.fact().class() == FailureClass::Control
            && self.fact().reason()
                == novarocks_failure_types::execution_reason::DRIVER_DEADLINE_EXCEEDED
        {
            K::DeadlineExceeded
        } else {
            match self.fact().class() {
                FailureClass::Unsupported if is_compiled_capability(self) => {
                    K::UnsupportedCompiledShape
                }
                FailureClass::Unsupported => K::Unsupported,
                FailureClass::Data => K::Data,
                FailureClass::Dependency => K::Dependency,
                FailureClass::Resource => K::ResourceExhausted,
                FailureClass::Representation => K::Representation,
                FailureClass::Invariant => K::Invariant,
                FailureClass::Unexpected => K::Unexpected,
                FailureClass::Control => K::Control,
            }
        };
        SqlExecutionErrorDescriptor::for_kind(kind)
    }
    fn user_error(&self) -> UserError {
        let memory_message;
        let message = if let Some(reason) = self.cluster_memory_failure() {
            memory_message = cluster_memory_message(reason, false);
            &memory_message
        } else if is_local_memory_limit_failure(self) {
            match local_memory_facts(self) {
                Ok(LocalLimit::Process(facts)) => {
                    memory_message = process_memory_message(facts);
                    &memory_message
                }
                // Only the statement's observation owner can supply stage numbers.
                Ok(LocalLimit::Query(_)) => "Query exceeded per-node memory limit",
                Err(invariant) => invariant,
            }
        } else {
            self.row_match_violation_message()
                .unwrap_or(self.detail().as_str())
        };
        UserError::from_descriptor(
            self.descriptor().descriptor,
            message,
            None,
            RetryClass::Never,
        )
    }

    /// A planner-declared SQL identity controls the public message; the original
    /// execution fact, safe diagnostic and site remain available independently.
    fn row_match_violation_message(&self) -> Option<&'static str> {
        if self.fact().class() != FailureClass::Data {
            return None;
        }
        match self.fact().reason() {
            reason
                if reason
                    == novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES =>
            {
                Some(MERGE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE)
            }
            reason
                if reason
                    == novarocks_failure_types::sql_reason::UPDATE_TARGET_ROW_MULTIPLE_MATCHES =>
            {
                Some(UPDATE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE)
            }
            _ => None,
        }
    }
}

pub fn cluster_memory_message(reason: ClusterMemoryFailure, do_not_retry: bool) -> String {
    match reason {
        ClusterMemoryFailure::Pressure => {
            let mut message = String::from("Query killed because the cluster is out of memory.");
            if !do_not_retry {
                message.push_str(" Please try again in a few minutes.");
            }
            message
        }
        ClusterMemoryFailure::UserLimit(bytes) => format!(
            "Query exceeded distributed user memory limit of {}",
            SuccinctBytes(bytes)
        ),
        ClusterMemoryFailure::TotalLimit(bytes) => format!(
            "Query exceeded distributed total memory limit of {}",
            SuccinctBytes(bytes)
        ),
    }
}

pub fn is_local_memory_limit_failure(input: &ExecutionFailureInput) -> bool {
    input.fact().reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
}

enum LocalLimit {
    Query(LocalMemoryLimitFacts),
    Process(ProcessMemoryLimitFacts),
}

fn local_memory_facts(input: &ExecutionFailureInput) -> Result<LocalLimit, &'static str> {
    let fact = input.fact();
    let detail = input.detail().as_str();
    match fact
        .resource()
        .and_then(|resource| resource.constraint_scope)
    {
        Some(ResourceScope::Query) => {
            LocalMemoryLimitFacts::from_failure(fact, detail).map(LocalLimit::Query)
        }
        Some(ResourceScope::Process) => {
            ProcessMemoryLimitFacts::from_failure(fact, detail).map(LocalLimit::Process)
        }
        _ => None,
    }
    .ok_or("Local memory failure has invalid resource facts")
}

fn process_memory_message(facts: ProcessMemoryLimitFacts) -> String {
    format!(
        "Worker process reached its memory limit of {} (jemalloc resident after purge {})",
        SuccinctBytes(facts.limit_bytes),
        SuccinctBytes(facts.resident_after_purge_bytes),
    )
}

pub fn local_memory_limit_message(
    input: &ExecutionFailureInput,
    mut stage_number: impl FnMut(QueryExecutionId, StageId) -> Option<u32>,
) -> Result<String, &'static str> {
    use std::fmt::Write as _;

    let limit = match local_memory_facts(input)? {
        LocalLimit::Query(limit) => limit,
        LocalLimit::Process(facts) => return Ok(process_memory_message(facts)),
    };
    let consumers = LocalMemoryConsumers::decode(input.detail().as_str())
        .ok_or("Local memory failure has invalid consumer facts")?;
    let execution = match input.site() {
        ExecutionFailureSite::Task { identity, .. }
        | ExecutionFailureSite::TaskControl { identity }
        | ExecutionFailureSite::RootRead { root: identity } => Some(identity.query_execution_id()),
        ExecutionFailureSite::Operation { node_execution, .. } => {
            Some(node_execution.query_execution_id())
        }
        ExecutionFailureSite::Backend { .. } | ExecutionFailureSite::Coordinator => None,
    };
    let mut message = format!(
        "Query exceeded per-node memory limit of {} [Allocated: {}{}, Delta: {}",
        SuccinctBytes(limit.limit_bytes),
        if limit.allocated_bytes < 0 { "-" } else { "" },
        SuccinctBytes(limit.allocated_bytes.unsigned_abs()),
        SuccinctBytes(limit.delta_bytes),
    );
    if !consumers.is_empty() {
        message.push_str(", Top Consumers: {");
        for (index, entry) in consumers.into_iter().enumerate() {
            if index != 0 {
                message.push_str(", ");
            }
            match entry.consumer {
                LocalMemoryConsumer::Stage(stage) => {
                    let number = execution
                        .and_then(|execution| stage_number(execution, stage))
                        .ok_or(
                            "Local memory consumer stage is absent from its original query attempt",
                        )?;
                    write!(&mut message, "Stage {number}").expect("writing to String");
                }
                LocalMemoryConsumer::Named(name) => message.push_str(name),
            }
            write!(&mut message, "={}", SuccinctBytes(entry.bytes)).expect("writing to String");
        }
        message.push('}');
    }
    message.push(']');
    Ok(message)
}

struct SuccinctBytes(u64);

impl std::fmt::Display for SuccinctBytes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const UNITS: [&str; 7] = ["B", "kB", "MB", "GB", "TB", "PB", "EB"];
        let unit = self.0.checked_ilog2().unwrap_or_default() / 10;
        if unit == 0 {
            return write!(formatter, "{}B", self.0);
        }
        // Airlift DataSize's display rounds its binary unit value to hundredths.
        let value = self.0 as f64 / (1_u64 << (unit * 10)) as f64;
        let suffix = UNITS[unit as usize];
        if value.fract() == 0.0 {
            return write!(formatter, "{}{suffix}", value as u64);
        }
        let hundredths = (value * 100.0).round() as u64;
        write!(
            formatter,
            "{}.{:02}{suffix}",
            hundredths / 100,
            hundredths % 100
        )
    }
}

fn is_compiled_capability(input: &ExecutionFailureInput) -> bool {
    use novarocks_failure_types::local_compiler_reason as compiler_failure;
    use novarocks_function_types::kernel_failure;
    if input.fact().evidence() != novarocks_execution_types::failure::FailureEvidence::Originating {
        return false;
    }
    let reason = input.fact().reason();
    // These exact reasons are emitted only by the compiled-plan authors.
    if [
        compiler_failure::UNSUPPORTED_FRAGMENT,
        compiler_failure::UNSUPPORTED_EXPRESSION,
        compiler_failure::UNSUPPORTED_CALL,
        novarocks_failure_types::plan_codec_reason::ENCODE_UNSUPPORTED,
        novarocks_failure_types::sql_reason::STRUCTURAL_WAIT_CYCLE,
    ]
    .contains(&reason)
    {
        return true;
    }
    // Function preparation is shared with non-compiler callers. Only the
    // typed Task preparation path establishes compiled use here; every BE
    // Task preparation consumes the original frozen compiled package.
    matches!(
        input.site(),
        ExecutionFailureSite::Task {
            phase: TaskFailurePhase::Preparation,
            ..
        }
    ) && [
        kernel_failure::MISSING_PURE_IMPLEMENTATION,
        kernel_failure::UNSUPPORTED_COMPARISON,
        kernel_failure::UNSUPPORTED_ARITHMETIC,
        kernel_failure::UNSUPPORTED_CAST,
        novarocks_function_types::UNAVAILABLE_IMPLEMENTATION,
    ]
    .contains(&reason)
}

pub const MERGE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE: &str =
    "One MERGE target table row matched more than one source row";
pub const UPDATE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE: &str =
    "One UPDATE target table row matched more than one source row";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlExecutionErrorKind {
    UnsupportedCompiledShape,
    Unsupported,
    ResourceExhausted,
    NoMatchingGroup,
    MissingGroupCapture,
    EmptyGroupSegment,
    GroupParentHasWaiters,
    GroupPolicyConflict,
    InvalidResourceGroup,
    InvalidGroupContext,
    QueryQueueFull,
    NonPositiveQueryPriority,
    ExceededGlobalMemoryLimit,
    ClusterOutOfMemory,
    ExceededLocalMemoryLimit,
    SubqueryMultipleRows,
    RecursionDepthExceeded,
    NumericOutOfRange,
    DivisionByZero,
    InvalidCastArgument,
    InvalidFunctionArgument,
    InvalidWindowFrame,
    ExceededFunctionMemoryLimit,
    UnknownEpochTimeZone,
    InvalidArguments,
    Data,
    MergeTargetRowMultipleMatches,
    UpdateTargetRowMultipleMatches,
    Representation,
    Dependency,
    Invariant,
    Unexpected,
    Control,
    Cancelled,
    DeadlineExceeded,
    CommitUnknown,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SqlExecutionErrorDescriptor {
    pub descriptor: ErrorCodeDescriptor,
    pub errno: u16,
    pub sqlstate: &'static str,
}
impl SqlExecutionErrorDescriptor {
    pub const fn for_kind(kind: SqlExecutionErrorKind) -> Self {
        use SqlExecutionErrorKind::*;
        let (code, errno, sqlstate) = match kind {
            UnsupportedCompiledShape => ("UnsupportedCompiledShape", 1105, "HY000"),
            Unsupported => ("query.execution.unsupported", 1105, "HY000"),
            ResourceExhausted => ("query.execution.resource_exhausted", 1041, "HY000"),
            NoMatchingGroup => ("query.execution.no_matching_resource_group", 1105, "HY000"),
            MissingGroupCapture => (
                "query.execution.missing_resource_group_capture",
                1105,
                "HY000",
            ),
            EmptyGroupSegment => (
                "query.execution.empty_resource_group_segment",
                1105,
                "HY000",
            ),
            GroupParentHasWaiters => (
                "query.execution.resource_group_parent_has_waiters",
                1105,
                "HY000",
            ),
            GroupPolicyConflict => (
                "query.execution.resource_group_policy_conflict",
                1105,
                "HY000",
            ),
            InvalidResourceGroup => ("query.execution.invalid_resource_group", 1105, "HY000"),
            InvalidGroupContext => (
                "query.execution.invalid_resource_group_context",
                1105,
                "HY000",
            ),
            NonPositiveQueryPriority => {
                ("query.execution.non_positive_query_priority", 1105, "HY000")
            }
            QueryQueueFull => ("query.execution.query_queue_full", 1041, "HY000"),
            ExceededGlobalMemoryLimit => (
                "query.execution.exceeded_global_memory_limit",
                1041,
                "HY000",
            ),
            ClusterOutOfMemory => ("query.execution.cluster_out_of_memory", 1041, "HY000"),
            ExceededLocalMemoryLimit => {
                ("query.execution.exceeded_local_memory_limit", 1041, "HY000")
            }
            SubqueryMultipleRows => ("query.execution.subquery_multiple_rows", 1105, "HY000"),
            RecursionDepthExceeded => ("query.execution.recursion_depth_exceeded", 1105, "HY000"),
            NumericOutOfRange => ("query.execution.numeric_out_of_range", 1690, "22003"),
            DivisionByZero => ("query.execution.division_by_zero", 1365, "22012"),
            InvalidCastArgument => ("query.execution.invalid_cast_argument", 1105, "HY000"),
            InvalidFunctionArgument => ("query.execution.invalid_function_argument", 1105, "HY000"),
            InvalidWindowFrame => ("query.execution.invalid_window_frame", 1105, "HY000"),
            ExceededFunctionMemoryLimit => (
                "query.execution.exceeded_function_memory_limit",
                1105,
                "HY000",
            ),
            InvalidArguments => ("query.execution.invalid_arguments", 1105, "HY000"),
            UnknownEpochTimeZone => ("query.execution.unknown_epoch_time_zone", 1105, "HY000"),
            Data => ("query.execution.invalid_data", 1105, "HY000"),
            MergeTargetRowMultipleMatches => (
                "query.execution.merge_target_row_multiple_matches",
                1105,
                "HY000",
            ),
            UpdateTargetRowMultipleMatches => (
                "query.execution.update_target_row_multiple_matches",
                1105,
                "HY000",
            ),
            Representation => ("query.execution.representation", 1105, "HY000"),
            Dependency => ("query.execution.dependency", 1105, "HY000"),
            Invariant => ("query.execution.invariant", 1105, "HY000"),
            Unexpected => ("query.execution.unexpected", 1105, "HY000"),
            Control => ("query.execution.control", 1105, "HY000"),
            Cancelled => ("query.execution.cancelled", 1317, "70100"),
            DeadlineExceeded => ("query.execution.deadline_exceeded", 1317, "70100"),
            CommitUnknown => ("query.execution.commit_unknown", 1105, "HY000"),
        };
        Self {
            descriptor: ErrorCodeDescriptor {
                code: ErrorCodeId::new(code),
                phase: ErrorPhase::Execution,
                status: ErrorCodeStatus::Active,
            },
            errno,
            sqlstate,
        }
    }
}
/// The existing compiled capability identity is registered unchanged. Its
/// historical spelling does not authorize any other EngineErrorCode as a SQL
/// descriptor; consumers still require this exact registered Execution entry.
pub const UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR: ErrorCodeDescriptor =
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::UnsupportedCompiledShape)
        .descriptor;

pub const EXECUTION_ERROR_CODE_DESCRIPTORS: &[ErrorCodeDescriptor] = &[
    UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Unsupported).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::ResourceExhausted).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::NoMatchingGroup).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::MissingGroupCapture).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::EmptyGroupSegment).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::GroupParentHasWaiters).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::GroupPolicyConflict).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidResourceGroup).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidGroupContext).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::QueryQueueFull).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::NonPositiveQueryPriority)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::ExceededGlobalMemoryLimit)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::ClusterOutOfMemory).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::ExceededLocalMemoryLimit)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::SubqueryMultipleRows).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::RecursionDepthExceeded).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::NumericOutOfRange).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::DivisionByZero).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidCastArgument).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidFunctionArgument)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidWindowFrame).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::ExceededFunctionMemoryLimit)
        .descriptor,
    ErrorCodeDescriptor {
        code: ErrorCodeId::new("query.execution.date_result_out_of_range"),
        phase: ErrorPhase::Execution,
        status: ErrorCodeStatus::Deprecated,
    },
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidArguments).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::UnknownEpochTimeZone).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Data).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::MergeTargetRowMultipleMatches)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::UpdateTargetRowMultipleMatches)
        .descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Representation).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Dependency).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Invariant).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Unexpected).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Control).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Cancelled).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::DeadlineExceeded).descriptor,
    SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::CommitUnknown).descriptor,
];
pub fn execution_descriptor_for_code(code: ErrorCodeId) -> Option<SqlExecutionErrorDescriptor> {
    use SqlExecutionErrorKind::*;
    [
        UnsupportedCompiledShape,
        Unsupported,
        ResourceExhausted,
        NoMatchingGroup,
        MissingGroupCapture,
        EmptyGroupSegment,
        GroupParentHasWaiters,
        GroupPolicyConflict,
        InvalidResourceGroup,
        InvalidGroupContext,
        QueryQueueFull,
        NonPositiveQueryPriority,
        ExceededGlobalMemoryLimit,
        ClusterOutOfMemory,
        ExceededLocalMemoryLimit,
        SubqueryMultipleRows,
        RecursionDepthExceeded,
        NumericOutOfRange,
        DivisionByZero,
        InvalidCastArgument,
        InvalidFunctionArgument,
        InvalidWindowFrame,
        ExceededFunctionMemoryLimit,
        UnknownEpochTimeZone,
        InvalidArguments,
        Data,
        MergeTargetRowMultipleMatches,
        UpdateTargetRowMultipleMatches,
        Representation,
        Dependency,
        Invariant,
        Unexpected,
        Control,
        Cancelled,
        DeadlineExceeded,
        CommitUnknown,
    ]
    .into_iter()
    .map(SqlExecutionErrorDescriptor::for_kind)
    .find(|entry| entry.descriptor.code == code)
}

#[cfg(test)]
pub(crate) mod boundary_tests {
    use super::*;
    use crate::api::QueryExecutionError;
    use novarocks_execution_types::failure::{
        FailureEvidence, ResourceDimension, ResourceFacts, ResourceScope,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{SafeDetail, TaskFailure, TerminationDetail};

    fn task(id: u32) -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(61, 21), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(3).unwrap(),
            TaskId::new(id).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }

    pub(crate) fn selected_process_limit(
        execution: QueryExecutionId,
        live: Option<u64>,
    ) -> ExecutionFailureInput {
        let fact = FailureFact::new(
            FailureClass::Resource,
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
        )
        .with_resource(ResourceFacts {
            request_scope: None,
            constraint_scope: Some(ResourceScope::Process),
            dimension: ResourceDimension::Bytes,
            requested: None,
            required_growth: None,
            limit: Some(16 << 30),
            live,
            committed: None,
        });
        let selected = novarocks_coordination_types::SelectedTaskTermination::new(
            TaskIdentity::new(
                execution,
                StageId::new(3).unwrap(),
                TaskId::new(9).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            TerminationDetail::Failed(TaskFailure::new_in_phase(
                fact,
                SafeDetail::truncating("diagnostic only"),
                TaskFailurePhase::Execution,
            )),
        );
        ExecutionFailureInput::from_selected_task(&selected).unwrap()
    }

    #[test]
    fn selected_process_limit_requires_no_query_growth_or_stage_lookup() {
        let origin = task(9);
        for (live, expected) in [
            (
                Some(16 << 30),
                "Worker process reached its memory limit of 16GB (jemalloc resident after purge 16GB)",
            ),
            (
                Some(17 << 30),
                "Worker process reached its memory limit of 16GB (jemalloc resident after purge 17GB)",
            ),
            (None, "Local memory failure has invalid resource facts"),
        ] {
            let input = selected_process_limit(origin.query_execution_id(), live);
            let user = input.user_error();
            assert_eq!(user.retry(), RetryClass::Never);
            assert_eq!(user.message(), expected);
            let message = local_memory_limit_message(&input, |_, _| panic!("no stage consumer"));
            if live.is_none() {
                assert_eq!(user.code().as_str(), "query.execution.invariant");
                assert_eq!(message.unwrap_err(), expected);
                continue;
            }
            assert_eq!(message.unwrap(), expected);
            assert_eq!(
                user.code().as_str(),
                "query.execution.exceeded_local_memory_limit"
            );
            assert_eq!(
                input.attempt_class(),
                AttemptFailureClass::ResourceGovernance
            );
            let service =
                crate::session_error::QueryServiceError::from_execution_failure(input.clone());
            let stream = QueryExecutionError::from_execution(input.clone());
            assert_eq!(service.execution_failure(), Some(&input));
            assert_eq!(stream.execution_failure(), Some(&input));
            assert_eq!(
                crate::session_error::execution_public_message(&stream),
                service.message()
            );
        }
    }

    #[test]
    fn unsupported_fact_keeps_the_registered_engine_identity_at_both_client_exits() {
        use std::num::NonZeroU16;
        let fact = FailureFact::new(
            FailureClass::Unsupported,
            FailureReason::new(domain::LOCAL_COMPILER, NonZeroU16::new(1).unwrap()),
        );
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::new("FULL OUTER hash join").unwrap(),
            ExecutionFailureSite::Task {
                identity: task(9),
                phase: TaskFailurePhase::Preparation,
            },
        );
        assert_eq!(input.fact(), fact);
        assert_eq!(input.attempt_class(), AttemptFailureClass::Unsupported);
        let descriptor = input.descriptor();
        assert_eq!(
            descriptor.descriptor.code.as_str(),
            crate::engine_error::EngineErrorCode::UnsupportedCompiledShape.as_str(),
        );
        assert_eq!(descriptor.descriptor, UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR);
        assert_eq!((descriptor.errno, descriptor.sqlstate), (1105, "HY000"));
        assert_eq!(
            execution_descriptor_for_code(descriptor.descriptor.code),
            Some(descriptor),
        );
        let user = input.user_error();
        assert_eq!(user.phase(), ErrorPhase::Execution);
        assert_eq!(user.location(), None);
        assert_eq!(user.retry(), RetryClass::Never);
        let service =
            crate::session_error::QueryServiceError::from_execution_failure(input.clone());
        let stream = QueryExecutionError::from_execution(input.clone());
        assert_eq!(service.execution_failure(), Some(&input));
        assert_eq!(stream.execution_failure(), Some(&input));
        assert_eq!(
            service.message(),
            "[UnsupportedCompiledShape] FULL OUTER hash join"
        );
        assert_eq!(
            crate::session_error::execution_public_message(&stream),
            service.message(),
        );
        let invalid = ExecutionFailureInput::new(
            QueryFailureReason::ResultProtocol.failure_fact(),
            SafeDetail::new("unsupported diagnostic is not a capability").unwrap(),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(
            invalid.attempt_class(),
            AttemptFailureClass::ContractViolation
        );
        assert_ne!(invalid.descriptor().descriptor, descriptor.descriptor);
    }

    #[test]
    fn sql_wait_cycle_has_compiled_capability_identity_without_text_classification() {
        let reason = novarocks_failure_types::sql_reason::STRUCTURAL_WAIT_CYCLE;
        let fact = FailureFact::new(FailureClass::Unsupported, reason);
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::new("structural wait cycle requires decoupled retained output (B4)")
                .unwrap(),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(input.fact(), fact);
        assert_eq!(input.attempt_class(), AttemptFailureClass::Unsupported);
        assert_eq!(
            input.descriptor().descriptor,
            UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR
        );
        assert_eq!(input.user_error().retry(), RetryClass::Never);
        let service =
            crate::session_error::QueryServiceError::from_execution_failure(input.clone());
        let stream = QueryExecutionError::from_execution(input);
        assert!(service.message().starts_with("[UnsupportedCompiledShape]"));
        assert_eq!(
            crate::session_error::execution_public_message(&stream),
            service.message()
        );
        // A generic SQL capability is not a compiled-shape refusal just
        // because it is in the same domain or repeats the diagnostic.
        let ordinary = ExecutionFailureInput::new(
            FailureFact::new(
                FailureClass::Unsupported,
                FailureReason::new(domain::SQL, std::num::NonZeroU16::new(10).unwrap()),
            ),
            SafeDetail::new("structural wait cycle").unwrap(),
            ExecutionFailureSite::Coordinator,
        );
        assert_ne!(
            ordinary.descriptor().descriptor,
            UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR
        );
        let stop = ExecutionFailureInput::new(
            FailureFact::stop_observation(reason),
            SafeDetail::new("structural wait cycle").unwrap(),
            ExecutionFailureSite::Coordinator,
        );
        assert_ne!(
            stop.descriptor().descriptor,
            UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR
        );
    }

    #[test]
    fn ordinary_connector_unsupported_keeps_its_source_and_generic_sql_identity() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        let source = ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "UnsupportedCompiledShape is only diagnostic text here",
        );
        let cause = novarocks_failure_types::SharedFailureCause::from_static_detail(
            source,
            "connector capability is unavailable",
        );
        let fact = cause.failure_fact();
        let service = crate::session_error::QueryServiceError::from_failure_cause(cause.clone());
        assert_eq!(service.failure_cause(), Some(&cause));
        let input = service.execution_failure().unwrap();
        assert_eq!(input.fact(), fact);
        assert_eq!(input.attempt_class(), AttemptFailureClass::Unsupported);
        let descriptor = input.descriptor();
        assert_eq!(
            descriptor.descriptor.code.as_str(),
            "query.execution.unsupported"
        );
        assert_eq!((descriptor.errno, descriptor.sqlstate), (1105, "HY000"));
        assert_eq!(
            execution_descriptor_for_code(descriptor.descriptor.code),
            Some(descriptor)
        );
        assert!(EXECUTION_ERROR_CODE_DESCRIPTORS.contains(&descriptor.descriptor));
        let stream = QueryExecutionError::from_execution(input.clone());
        assert_eq!(stream.execution_failure(), Some(input));
        assert_eq!(
            crate::session_error::execution_public_message(&stream),
            service.message()
        );
        assert_eq!(input.user_error().retry(), RetryClass::Never);
    }

    #[test]
    fn selected_preparation_keeps_exact_shared_function_capability_reasons() {
        use novarocks_function_types::{FunctionBindingError, kernel_failure};
        let binding = FunctionBindingError::UnavailableImplementation(
            novarocks_scalar_types::FunctionOverloadId::try_new("fixture/missing/pure-v1").unwrap(),
        );
        assert_eq!(
            binding.failure_fact().reason(),
            novarocks_function_types::UNAVAILABLE_IMPLEMENTATION
        );
        let facts = [
            FailureFact::new(
                FailureClass::Unsupported,
                kernel_failure::MISSING_PURE_IMPLEMENTATION,
            ),
            FailureFact::new(
                FailureClass::Unsupported,
                kernel_failure::UNSUPPORTED_COMPARISON,
            ),
            FailureFact::new(
                FailureClass::Unsupported,
                kernel_failure::UNSUPPORTED_ARITHMETIC,
            ),
            FailureFact::new(FailureClass::Unsupported, kernel_failure::UNSUPPORTED_CAST),
            binding.failure_fact(),
        ];
        for fact in facts {
            let selected = novarocks_coordination_types::SelectedTaskTermination::new(
                task(9),
                TerminationDetail::Failed(TaskFailure::new_in_phase(
                    fact,
                    SafeDetail::truncating("original function preparation capability"),
                    TaskFailurePhase::Preparation,
                )),
            );
            let input = ExecutionFailureInput::from_selected_task(&selected).unwrap();
            assert_eq!(input.fact(), fact);
            assert_eq!(
                input.descriptor().descriptor,
                UNSUPPORTED_COMPILED_SHAPE_DESCRIPTOR
            );
            // The same shared producer fact alone does not prove compiled use.
            for site in [
                ExecutionFailureSite::Coordinator,
                ExecutionFailureSite::Task {
                    identity: task(9),
                    phase: TaskFailurePhase::Execution,
                },
            ] {
                let other = ExecutionFailureInput::new(fact, input.detail().clone(), site);
                assert_eq!(other.fact(), fact);
                assert_eq!(
                    other.descriptor().descriptor.code.as_str(),
                    "query.execution.unsupported"
                );
            }
        }
    }

    #[test]
    fn preparation_site_and_diagnostic_do_not_upgrade_foreign_unsupported_facts() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        let connector = ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "compiled shape unavailable",
        );
        for fact in [
            connector.failure_fact(),
            FailureFact::new(
                FailureClass::Unsupported,
                FailureReason::new(domain::LOCAL_COMPILER, NonZeroU16::new(65000).unwrap()),
            ),
            FailureFact::new(
                FailureClass::Unsupported,
                FailureReason::new(domain::KERNEL, NonZeroU16::new(65000).unwrap()),
            ),
        ] {
            let selected = novarocks_coordination_types::SelectedTaskTermination::new(
                task(9),
                TerminationDetail::Failed(TaskFailure::new_in_phase(
                    fact,
                    SafeDetail::truncating("UnsupportedCompiledShape"),
                    TaskFailurePhase::Preparation,
                )),
            );
            let input = ExecutionFailureInput::from_selected_task(&selected).unwrap();
            assert_eq!(input.fact(), fact);
            assert_eq!(
                input.descriptor().descriptor.code.as_str(),
                "query.execution.unsupported"
            );
        }
        let stop = FailureFact::stop_observation(
            novarocks_function_types::kernel_failure::UNSUPPORTED_CAST,
        );
        let input = ExecutionFailureInput::new(
            stop,
            SafeDetail::truncating("original stop"),
            ExecutionFailureSite::Task {
                identity: task(9),
                phase: TaskFailurePhase::Preparation,
            },
        );
        assert_eq!(input.fact(), stop);
        assert_eq!(
            input.descriptor().descriptor.code.as_str(),
            "query.execution.control"
        );
    }

    #[test]
    fn exact_producer_facts_survive_a_non_root_preparation_failure() {
        let origin = task(9);
        let resources = ResourceFacts {
            request_scope: Some(ResourceScope::Request),
            constraint_scope: None,
            dimension: ResourceDimension::Bytes,
            requested: Some(0),
            required_growth: None,
            limit: None,
            live: Some(u64::MAX),
            committed: None,
        };
        let fact = QueryFailureReason::TransportCapacity
            .failure_fact()
            .with_resource(resources);
        let failure = TaskFailure::new_in_phase(
            fact,
            SafeDetail::truncating("finite preparation capacity"),
            TaskFailurePhase::Preparation,
        );
        let selected = novarocks_coordination_types::SelectedTaskTermination::new(
            origin,
            TerminationDetail::Failed(failure),
        );
        let input = ExecutionFailureInput::from_selected_task(&selected).unwrap();
        assert_eq!(input.fact(), fact);
        assert_eq!(
            input.site(),
            ExecutionFailureSite::Task {
                identity: origin,
                phase: TaskFailurePhase::Preparation
            }
        );
        assert_eq!(
            input.attempt_class(),
            AttemptFailureClass::ResourceGovernance
        );
        let sql = input.descriptor();
        assert_eq!((sql.errno, sql.sqlstate), (1041, "HY000"));
        let user = input.user_error();
        assert_eq!(user.phase(), ErrorPhase::Execution);
        assert_eq!(user.location(), None);
    }
    #[test]
    fn backend_loss_and_transport_failures_keep_their_original_site_and_reason() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        for reason in [
            QueryFailureReason::TransportDeadline,
            QueryFailureReason::TransportRefused,
            QueryFailureReason::ObservationLost,
            QueryFailureReason::TaskAbandoned,
        ] {
            let input = ExecutionFailureInput::new(
                reason.failure_fact(),
                SafeDetail::truncating("bounded read failed"),
                ExecutionFailureSite::Backend { process: backend },
            );
            assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
            assert_eq!(input.fact(), reason.failure_fact());
        }
        let input = ExecutionFailureInput::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original connection lost"),
            ExecutionFailureSite::Backend { process: backend },
        );
        assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
        assert_eq!(
            input.site(),
            ExecutionFailureSite::Backend { process: backend }
        );
    }
    #[test]
    fn a_stop_observation_is_neither_an_accepted_cancel_nor_an_invariant() {
        let reason = QueryFailureReason::Cancelled.failure_fact().reason();
        let input = ExecutionFailureInput::new(
            FailureFact::stop_observation(reason),
            SafeDetail::truncating("work observed stop"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(input.fact().evidence(), FailureEvidence::StopObservation);
        assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1105, "HY000")
        );
        let unknown = ExecutionFailureInput::new(
            QueryFailureReason::BackendFuturePanicked.failure_fact(),
            SafeDetail::truncating("attempt future panicked"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(
            unknown.attempt_class(),
            AttemptFailureClass::ExecutionFailure
        );
    }
    #[test]
    fn representation_fact_preserves_nonretryable_execution_identity() {
        // This typed-input test covers application policy; the real List
        // guard condition is tested by Functions without a cross-package API.
        let fact = FailureFact::new(
            FailureClass::Representation,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(320).unwrap()),
        );
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("List output exceeds its format extent"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(input.fact(), fact);
        assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
        assert_eq!(
            input.descriptor().descriptor.code.as_str(),
            "query.execution.representation"
        );
        assert_eq!(input.user_error().retry(), RetryClass::Never);
    }

    #[test]
    fn invalid_cast_argument_requires_the_original_kernel_data_reason() {
        let reason = novarocks_function_types::kernel_failure::INVALID_CAST_ARGUMENT;
        assert_eq!(reason.domain(), domain::KERNEL.get());
        assert_eq!(reason.code(), 44);
        let expected =
            SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidCastArgument);
        assert_eq!(
            expected.descriptor.code.as_str(),
            "query.execution.invalid_cast_argument"
        );
        assert_eq!((expected.errno, expected.sqlstate), (1105, "HY000"));
        assert_eq!(expected.descriptor.phase, ErrorPhase::Execution);
        assert_eq!(expected.descriptor.status, ErrorCodeStatus::Active);
        assert!(EXECUTION_ERROR_CODE_DESCRIPTORS.contains(&expected.descriptor));
        assert_eq!(
            execution_descriptor_for_code(expected.descriptor.code),
            Some(expected)
        );
        for detail in [
            "unrelated numeric overflow",
            "invalid encoding",
            "invalid cast argument",
        ] {
            let fact = FailureFact::new(FailureClass::Data, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            );
            let copied = input.clone();
            assert_eq!(copied.fact(), fact);
            assert_eq!(copied.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(copied.detail(), input.detail());
            assert_eq!(copied.descriptor(), expected);
            assert_eq!(
                copied.attempt_class(),
                AttemptFailureClass::ExecutionFailure
            );
            assert_eq!(copied.user_error().retry(), RetryClass::Never);
        }
        for (class, expected_code) in [
            (
                FailureClass::Representation,
                "query.execution.representation",
            ),
            (FailureClass::Invariant, "query.execution.invariant"),
            (FailureClass::Control, "query.execution.control"),
            (FailureClass::Resource, "query.execution.resource_exhausted"),
            (FailureClass::Unsupported, "query.execution.unsupported"),
        ] {
            let fact = FailureFact::new(class, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("invalid cast argument"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.fact(), fact);
            assert_eq!(input.descriptor().descriptor.code.as_str(), expected_code);
        }
        for (reason, expected_code) in [
            (
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(44).unwrap()),
                "query.execution.invalid_data",
            ),
            (
                FailureReason::new(domain::KERNEL, NonZeroU16::new(40).unwrap()),
                "query.execution.invalid_data",
            ),
            (
                novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE,
                "query.execution.numeric_out_of_range",
            ),
            (
                novarocks_function_types::kernel_failure::DIVISION_BY_ZERO,
                "query.execution.division_by_zero",
            ),
        ] {
            let fact = FailureFact::new(FailureClass::Data, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("invalid cast argument"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.fact(), fact);
            assert_eq!(input.descriptor().descriptor.code.as_str(), expected_code);
        }
    }

    #[test]
    fn temporal_and_window_errors_require_the_original_kernel_data_reason() {
        use novarocks_function_types::kernel_failure::{
            INVALID_ARGUMENTS, NUMERIC_OUT_OF_RANGE, TEMPORAL_INTERNAL, UNKNOWN_EPOCH_TIME_ZONE,
            UNSUPPORTED_TEMPORAL,
        };

        for (reason, kind) in [
            (
                NUMERIC_OUT_OF_RANGE,
                SqlExecutionErrorKind::NumericOutOfRange,
            ),
            (
                UNKNOWN_EPOCH_TIME_ZONE,
                SqlExecutionErrorKind::UnknownEpochTimeZone,
            ),
            (INVALID_ARGUMENTS, SqlExecutionErrorKind::InvalidArguments),
            (
                novarocks_function_types::kernel_failure::INVALID_WINDOW_FRAME,
                SqlExecutionErrorKind::InvalidWindowFrame,
            ),
            (UNSUPPORTED_TEMPORAL, SqlExecutionErrorKind::Unsupported),
            (TEMPORAL_INTERNAL, SqlExecutionErrorKind::Unexpected),
            (
                novarocks_failure_types::kernel_reason::INVALID_HYPER_LOG_LOG,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_QDIGEST,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_QDIGEST_QUANTILE,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_SETDIGEST,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_TDIGEST,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_TDIGEST_QUANTILE,
                SqlExecutionErrorKind::Unexpected,
            ),
            (
                novarocks_failure_types::kernel_reason::INVALID_TDIGEST_SAMPLE,
                SqlExecutionErrorKind::Unexpected,
            ),
        ] {
            let expected = SqlExecutionErrorDescriptor::for_kind(kind);
            let fact = FailureFact::new(FailureClass::Data, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("temporal value failure"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.fact(), fact);
            assert_eq!(input.descriptor(), expected);
            assert!(EXECUTION_ERROR_CODE_DESCRIPTORS.contains(&expected.descriptor));
            assert_eq!(
                execution_descriptor_for_code(expected.descriptor.code),
                Some(expected)
            );

            let invariant = ExecutionFailureInput::new(
                FailureFact::new(FailureClass::Invariant, reason),
                SafeDetail::truncating("temporal value failure"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(
                invariant.descriptor(),
                SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Invariant,)
            );
        }
    }

    #[test]
    fn map_key_indeterminacy_preserves_the_data_fact_and_projects_unsupported() {
        use novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE;
        let fact = FailureFact::new(FailureClass::Data, MAP_KEY_INDETERMINATE);
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("Map key comparison is indeterminate"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(input.fact(), fact);
        assert_eq!(
            input.descriptor(),
            SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::Unsupported)
        );
        assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
    }

    #[test]
    fn invalid_function_argument_requires_an_original_typed_data_reason() {
        let reason = novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
        assert_eq!(reason.domain(), domain::KERNEL.get());
        assert_eq!(reason.code(), 45);
        let expected =
            SqlExecutionErrorDescriptor::for_kind(SqlExecutionErrorKind::InvalidFunctionArgument);
        assert_eq!(
            expected.descriptor.code.as_str(),
            "query.execution.invalid_function_argument"
        );
        assert_eq!((expected.errno, expected.sqlstate), (1105, "HY000"));
        assert_eq!(expected.descriptor.phase, ErrorPhase::Execution);
        assert_eq!(expected.descriptor.status, ErrorCodeStatus::Active);
        assert!(EXECUTION_ERROR_CODE_DESCRIPTORS.contains(&expected.descriptor));
        assert_eq!(
            execution_descriptor_for_code(expected.descriptor.code),
            Some(expected)
        );
        let table_function = ExecutionFailureInput::new(
            FailureFact::new(
                FailureClass::Data,
                novarocks_failure_types::connector_reason::TABLE_FUNCTION_ARGUMENT_INVALID,
            ),
            SafeDetail::truncating("snapshot has expired"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(table_function.descriptor(), expected);
        for detail in [
            "unrelated numeric overflow",
            "invalid encoding",
            "invalid function argument",
        ] {
            let fact = FailureFact::new(FailureClass::Data, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            );
            let copied = input.clone();
            assert_eq!(copied.fact(), fact);
            assert_eq!(copied.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(copied.detail(), input.detail());
            assert_eq!(copied.descriptor(), expected);
            assert_eq!(
                copied.attempt_class(),
                AttemptFailureClass::ExecutionFailure
            );
            assert_eq!(copied.user_error().retry(), RetryClass::Never);
        }
        for (class, expected_code) in [
            (
                FailureClass::Representation,
                "query.execution.representation",
            ),
            (FailureClass::Invariant, "query.execution.invariant"),
            (FailureClass::Control, "query.execution.control"),
            (FailureClass::Dependency, "query.execution.dependency"),
            (FailureClass::Unexpected, "query.execution.unexpected"),
            (FailureClass::Resource, "query.execution.resource_exhausted"),
            (FailureClass::Unsupported, "query.execution.unsupported"),
        ] {
            let fact = FailureFact::new(class, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("invalid function argument"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.fact(), fact);
            assert_eq!(input.descriptor().descriptor.code.as_str(), expected_code);
        }
        for (reason, expected_code) in [
            (
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(45).unwrap()),
                "query.execution.invalid_data",
            ),
            (
                FailureReason::new(domain::KERNEL, NonZeroU16::new(40).unwrap()),
                "query.execution.invalid_data",
            ),
            (
                novarocks_function_types::kernel_failure::INVALID_CAST_ARGUMENT,
                "query.execution.invalid_cast_argument",
            ),
            (
                novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE,
                "query.execution.numeric_out_of_range",
            ),
            (
                novarocks_function_types::kernel_failure::DIVISION_BY_ZERO,
                "query.execution.division_by_zero",
            ),
        ] {
            let fact = FailureFact::new(FailureClass::Data, reason);
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("invalid function argument"),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.fact(), fact);
            assert_eq!(input.descriptor().descriptor.code.as_str(), expected_code);
        }
    }

    #[test]
    fn numeric_sql_code_uses_the_kernel_owned_reason_and_class() {
        let reason = novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE;
        let numeric = ExecutionFailureInput::new(
            FailureFact::new(FailureClass::Data, reason),
            SafeDetail::truncating("numeric value out of range"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(
            (numeric.descriptor().errno, numeric.descriptor().sqlstate),
            (1690, "22003")
        );
        let foreign_class = ExecutionFailureInput::new(
            FailureFact::new(FailureClass::Representation, reason),
            SafeDetail::truncating("unsupported representation"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(
            (
                foreign_class.descriptor().errno,
                foreign_class.descriptor().sqlstate
            ),
            (1105, "HY000")
        );
    }

    #[test]
    fn division_by_zero_requires_the_kernel_data_reason() {
        let reason = novarocks_function_types::kernel_failure::DIVISION_BY_ZERO;
        for (class, detail, expected_code) in [
            (
                FailureClass::Data,
                "numeric overflow",
                "query.execution.division_by_zero",
            ),
            (
                FailureClass::Representation,
                "division by zero",
                "query.execution.representation",
            ),
            (
                FailureClass::Invariant,
                "division by zero",
                "query.execution.invariant",
            ),
        ] {
            let input = ExecutionFailureInput::new(
                FailureFact::new(class, reason),
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            );
            assert_eq!(input.descriptor().descriptor.code.as_str(), expected_code);
            if class == FailureClass::Data {
                assert_eq!(
                    (input.descriptor().errno, input.descriptor().sqlstate),
                    (1365, "22012")
                );
            }
        }
        let ordinary = ExecutionFailureInput::new(
            FailureFact::new(
                FailureClass::Data,
                novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE,
            ),
            SafeDetail::truncating("division by zero"),
            ExecutionFailureSite::Coordinator,
        );
        assert_eq!(ordinary.descriptor().errno, 1690);
    }
}
