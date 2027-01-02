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

//! Typed projection of application failures into the Trino client contract.
use novarocks_query::api::ExecutionFailurePresentation;

use crate::diagnostics::{self, BoundedMessage};
use novarocks_execution_types::failure::connector_reason::{
    CatalogDdlFailure, DDL_CATALOG_ALREADY_EXISTS, DDL_CATALOG_NOT_FOUND, DDL_COLUMN_NOT_FOUND,
    DDL_DROP_MATERIALIZED_VIEW_NOT_FOUND, DDL_MATERIALIZED_VIEW_ALREADY_EXISTS, DDL_NOT_SUPPORTED,
    DDL_RELATION_ALREADY_EXISTS, DDL_RELATION_NOT_FOUND, DDL_SCHEMA_NOT_EMPTY,
    DDL_SCHEMA_NOT_FOUND, HIVE_CORRUPTED_COLUMN_STATISTICS, HIVE_INVALID_METADATA,
    HIVE_INVALID_TIMESTAMP_COERCION, ICEBERG_COMMIT_ERROR, ICEBERG_CREATE_NAMESPACE_NOT_FOUND,
    ICEBERG_DUPLICATE_ROW_FIELD_NAME, ICEBERG_FILESYSTEM_ERROR, ICEBERG_INVALID_METADATA,
    ICEBERG_TABLE_ALREADY_EXISTS, PROCEDURE_ARGUMENT_INVALID, REGISTER_TABLE_DISABLED,
};
use novarocks_execution_types::failure::{
    FailureClass, FailureEvidence, FailureProjection, domain,
};
use novarocks_query::{
    api::{QueryExecutionError, QueryExecutionErrorKind, StatementExternalEffectDisposition},
    cancellation::QueryCancellationReason,
    execution_error::{
        ClusterMemoryFailure, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        cluster_memory_message, is_local_memory_limit_failure, local_memory_limit_message,
    },
    query_control::{
        ABANDONED_QUERY, ADMINISTRATIVELY_KILLED, ClientQueryFailure, ClientQueryRegistration,
        ManagementCancellationReceipt, USER_CANCELED,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
    session_outcome::{cancellation_failure_input, governed_cancellation_failure_input},
    session_value::StatementSessionError,
};
use novarocks_query_admission::CancellationReason as WorkCancellationReason;
use novarocks_user_error::{ErrorPhase, UserError};
use serde::Serialize;
use std::fmt;

/// Each variant records an observed failure; messages never select its class.
pub(crate) enum TrinoErrorSource<'a> {
    Service {
        error: &'a QueryServiceError,
        sql: &'a str,
    },
    Execution {
        error: &'a QueryExecutionError,
        sql: &'a str,
    },
    Session {
        error: &'a StatementSessionError,
        sql: &'a str,
    },
    Cancellation {
        reason: &'a QueryCancellationReason,
        message: &'a str,
    },
    OriginalCancellation(QueryCancellationReason),
    ManagementCancellation(&'a ManagementCancellationReceipt),
    Unsupported {
        message: &'a str,
    },
    QueryTextTooLarge {
        message: &'a str,
    },
    RowTooLarge {
        message: &'a str,
    },
    CoordinatorDraining,
    ImpersonationDenied,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TrinoQueryError {
    pub(crate) message: String,
    pub(crate) error_code: i32,
    pub(crate) error_name: &'static str,
    pub(crate) error_type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error_location: Option<TrinoErrorLocation>,
    pub(crate) sql_state: Option<&'static str>,
    pub(crate) failure_info: Option<serde_json::Value>,
}

impl TrinoQueryError {
    pub(crate) fn failure(&self) -> ClientQueryFailure {
        ClientQueryFailure {
            code: self.error_code,
            name: self.error_name,
            error_type: self.error_type,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TrinoErrorLocation {
    pub(crate) line_number: u32,
    pub(crate) column_number: u32,
}

// Numeric identities and error types are frozen by Trino StandardErrorCode and IcebergErrorCode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Code {
    GenericUser,
    Syntax,
    Abandoned,
    UserCanceled,
    PermissionDenied,
    NotFound,
    FunctionNotFound,
    FunctionImplementationMissing,
    OperatorNotFound,
    AmbiguousFunctionCall,
    AmbiguousName,
    InvalidFunctionArgument,
    ExceededFunctionMemoryLimit,
    DivisionByZero,
    InvalidCastArgument,
    InvalidView,
    AlreadyExists,
    NotSupported,
    UnsupportedSubquery,
    InvalidSessionProperty,
    ConstraintViolation,
    NotInTransaction,
    InvalidAnalyzeProperty,
    InvalidCatalogProperty,
    InvalidDefaultColumnValue,
    InvalidSchemaProperty,
    InvalidTableProperty,
    InvalidMaterializedViewProperty,
    InvalidBranchProperty,

    InvalidWindowFrame,
    NumericOutOfRange,
    QueryTextTooLarge,
    AdministrativelyKilled,
    CatalogNotFound,
    SchemaNotFound,
    SchemaNotEmpty,
    TableRedirection,
    TableNotFound,
    SchemaAlreadyExists,
    TableAlreadyExists,
    ColumnNotFound,
    DuplicateNamedQuery,
    DuplicateColumnName,
    MissingColumnName,
    MissingCatalogName,
    MissingSchemaName,
    TypeMismatch,
    FunctionNotAggregate,
    InvalidRowFilter,
    InvalidColumnMask,
    ExpressionNotScalar,
    ExpressionNotInDistinct,
    NestedWindow,
    InvalidRange,
    InvalidRowPattern,
    InvalidPatternRecognitionFunction,
    InvalidProcessingMode,
    NestedAggregation,
    InvalidNavigationNesting,
    InvalidLabel,
    NestedRowPatternRecognition,
    TableHasNoColumns,
    NullTreatmentNotAllowed,
    ExpressionNotAggregate,
    MissingOrderBy,
    MissingOver,
    InvalidOrderBy,
    InvalidWindowReference,
    TooManyGroupingSets,
    InvalidPartitionBy,
    InvalidParameterUsage,
    TypeNotFound,
    InvalidLiteral,
    DuplicateParameterName,
    DuplicateColumnOrPathName,
    MissingPathName,
    InvalidPlan,
    SubqueryMultipleRows,
    InvalidColumnReference,
    InvalidJsonPath,
    JsonInputConversion,
    JsonOutputConversion,
    PathEvaluation,
    JsonValueResult,
    MissingColumnAliases,
    MismatchedColumnAliases,
    InvalidCopartitioning,
    InvalidTableFunctionInvocation,
    DuplicateRangeVariable,
    InvalidArguments,
    ExpressionNotConstant,
    MissingArgument,
    ProcedureNotFound,
    InvalidProcedureArgument,
    DuplicateProperty,
    TooManyArguments,
    ViewIsStale,
    InvalidGracePeriod,
    ViewIsRecursive,
    DuplicateWindowName,
    MergeTargetRowMultipleMatches,
    IcebergInvalidMetadata,
    IcebergTooManyOpenPartitions,
    HiveExceededSplitBufferingLimit,
    HiveExceededPartitionLimit,
    HivePartitionDroppedDuringQuery,
    HivePartitionSchemaMismatch,
    HiveCorruptedColumnStatistics,
    HiveInvalidMetadata,
    HiveInvalidTimestampCoercion,
    IcebergFilesystemError,
    IcebergCommitError,
    TransactionConflict,
    GenericInternal,
    PageTransportError,
    PageTransportTimeout,
    NoNodesAvailable,
    RemoteTaskError,
    ProcedureCallFailed,
    OptimizerTimeout,
    ServerShuttingDown,
    ServerStartingUp,
    RemoteHostGone,
    CatalogNotAvailable,
    InsufficientResources,
    QueryRejected,
    InvalidColumnProperty,
    InvalidResourceGroup,
    QueryQueueFull,
    ExceededTimeLimit,
    ExceededGlobalMemoryLimit,
    ClusterOutOfMemory,
    ExceededLocalMemoryLimit,
}
impl Code {
    fn uses_iceberg_maintenance_detail(self) -> bool {
        matches!(
            self,
            Self::IcebergInvalidMetadata | Self::IcebergFilesystemError | Self::IcebergCommitError
        )
    }

    fn fields(self) -> (i32, &'static str, &'static str) {
        const EXTERNAL: &str = "EXTERNAL";
        use Code::*;
        match self {
            GenericUser => (0, "GENERIC_USER_ERROR", "USER_ERROR"),
            Syntax => (1, "SYNTAX_ERROR", "USER_ERROR"),
            Abandoned => failure_fields(ABANDONED_QUERY),
            UserCanceled => failure_fields(USER_CANCELED),
            PermissionDenied => (4, "PERMISSION_DENIED", "USER_ERROR"),
            NotFound => (5, "NOT_FOUND", "USER_ERROR"),
            FunctionNotFound => (6, "FUNCTION_NOT_FOUND", "USER_ERROR"),
            OperatorNotFound => (10, "OPERATOR_NOT_FOUND", "USER_ERROR"),
            AmbiguousFunctionCall => (32, "AMBIGUOUS_FUNCTION_CALL", "USER_ERROR"),
            AmbiguousName => (62, "AMBIGUOUS_NAME", "USER_ERROR"),
            InvalidFunctionArgument => (7, "INVALID_FUNCTION_ARGUMENT", "USER_ERROR"),
            ExceededFunctionMemoryLimit => (37, "EXCEEDED_FUNCTION_MEMORY_LIMIT", "USER_ERROR"),
            DivisionByZero => (8, "DIVISION_BY_ZERO", "USER_ERROR"),
            InvalidCastArgument => (9, "INVALID_CAST_ARGUMENT", "USER_ERROR"),
            InvalidView => (11, "INVALID_VIEW", "USER_ERROR"),
            AlreadyExists => (12, "ALREADY_EXISTS", "USER_ERROR"),
            NotSupported => (13, "NOT_SUPPORTED", "USER_ERROR"),
            UnsupportedSubquery => (36, "UNSUPPORTED_SUBQUERY", "USER_ERROR"),
            InvalidSessionProperty => (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
            NotInTransaction => (21, "NOT_IN_TRANSACTION", "USER_ERROR"),
            InvalidWindowFrame => (15, "INVALID_WINDOW_FRAME", "USER_ERROR"),
            ConstraintViolation => (16, "CONSTRAINT_VIOLATION", "USER_ERROR"),
            NumericOutOfRange => (19, "NUMERIC_VALUE_OUT_OF_RANGE", "USER_ERROR"),
            QueryTextTooLarge => (35, "QUERY_TEXT_TOO_LARGE", "USER_ERROR"),
            AdministrativelyKilled => failure_fields(ADMINISTRATIVELY_KILLED),
            InvalidAnalyzeProperty => (42, "INVALID_ANALYZE_PROPERTY", "USER_ERROR"),
            InvalidCatalogProperty => (124, "INVALID_CATALOG_PROPERTY", "USER_ERROR"),
            InvalidDefaultColumnValue => (137, "INVALID_DEFAULT_COLUMN_VALUE", "USER_ERROR"),
            InvalidSchemaProperty => (33, "INVALID_SCHEMA_PROPERTY", "USER_ERROR"),
            InvalidTableProperty => (18, "INVALID_TABLE_PROPERTY", "USER_ERROR"),
            InvalidMaterializedViewProperty => {
                (95, "INVALID_MATERIALIZED_VIEW_PROPERTY", "USER_ERROR")
            }
            InvalidBranchProperty => (136, "INVALID_BRANCH_PROPERTY", "USER_ERROR"),
            CatalogNotFound => (44, "CATALOG_NOT_FOUND", "USER_ERROR"),
            SchemaNotFound => (45, "SCHEMA_NOT_FOUND", "USER_ERROR"),
            SchemaNotEmpty => (34, "SCHEMA_NOT_EMPTY", "USER_ERROR"),
            TableRedirection => (104, "TABLE_REDIRECTION_ERROR", "USER_ERROR"),
            TableNotFound => (46, "TABLE_NOT_FOUND", "USER_ERROR"),
            SchemaAlreadyExists => (49, "SCHEMA_ALREADY_EXISTS", "USER_ERROR"),
            TableAlreadyExists => (50, "TABLE_ALREADY_EXISTS", "USER_ERROR"),
            ColumnNotFound => (47, "COLUMN_NOT_FOUND", "USER_ERROR"),
            DuplicateNamedQuery => (53, "DUPLICATE_NAMED_QUERY", "USER_ERROR"),
            DuplicateColumnName => (54, "DUPLICATE_COLUMN_NAME", "USER_ERROR"),
            MissingColumnName => (55, "MISSING_COLUMN_NAME", "USER_ERROR"),
            MissingCatalogName => (56, "MISSING_CATALOG_NAME", "USER_ERROR"),
            MissingSchemaName => (57, "MISSING_SCHEMA_NAME", "USER_ERROR"),
            TypeMismatch => (58, "TYPE_MISMATCH", "USER_ERROR"),
            FunctionNotAggregate => (72, "FUNCTION_NOT_AGGREGATE", "USER_ERROR"),
            InvalidRowFilter => (84, "INVALID_ROW_FILTER", "USER_ERROR"),
            InvalidColumnMask => (85, "INVALID_COLUMN_MASK", "USER_ERROR"),
            ExpressionNotScalar => (74, "EXPRESSION_NOT_SCALAR", "USER_ERROR"),
            ExpressionNotInDistinct => (69, "EXPRESSION_NOT_IN_DISTINCT", "USER_ERROR"),
            NestedWindow => (68, "NESTED_WINDOW", "USER_ERROR"),
            InvalidRange => (102, "INVALID_RANGE", "USER_ERROR"),
            InvalidRowPattern => (99, "INVALID_ROW_PATTERN", "USER_ERROR"),
            InvalidPatternRecognitionFunction => {
                (103, "INVALID_PATTERN_RECOGNITION_FUNCTION", "USER_ERROR")
            }
            InvalidProcessingMode => (97, "INVALID_PROCESSING_MODE", "USER_ERROR"),
            NestedAggregation => (67, "NESTED_AGGREGATION", "USER_ERROR"),
            InvalidNavigationNesting => (98, "INVALID_NAVIGATION_NESTING", "USER_ERROR"),
            InvalidLabel => (96, "INVALID_LABEL", "USER_ERROR"),
            NestedRowPatternRecognition => (100, "NESTED_ROW_PATTERN_RECOGNITION", "USER_ERROR"),
            TableHasNoColumns => (101, "TABLE_HAS_NO_COLUMNS", "USER_ERROR"),
            NullTreatmentNotAllowed => (83, "NULL_TREATMENT_NOT_ALLOWED", "USER_ERROR"),
            ExpressionNotAggregate => (73, "EXPRESSION_NOT_AGGREGATE", "USER_ERROR"),
            MissingOrderBy => (65, "MISSING_ORDER_BY", "USER_ERROR"),
            MissingOver => (66, "MISSING_OVER", "USER_ERROR"),
            InvalidOrderBy => (91, "INVALID_ORDER_BY", "USER_ERROR"),
            InvalidWindowReference => (93, "INVALID_WINDOW_REFERENCE", "USER_ERROR"),
            TooManyGroupingSets => (70, "TOO_MANY_GROUPING_SETS", "USER_ERROR"),
            InvalidPartitionBy => (94, "INVALID_PARTITION_BY", "USER_ERROR"),
            TypeNotFound => (43, "TYPE_NOT_FOUND", "USER_ERROR"),
            InvalidLiteral => (59, "INVALID_LITERAL", "USER_ERROR"),
            DuplicateParameterName => (112, "DUPLICATE_PARAMETER_NAME", "USER_ERROR"),
            DuplicateColumnOrPathName => (127, "DUPLICATE_COLUMN_OR_PATH_NAME", "USER_ERROR"),
            MissingPathName => (128, "MISSING_PATH_NAME", "USER_ERROR"),
            InvalidPlan => (129, "INVALID_PLAN", "USER_ERROR"),
            SubqueryMultipleRows => (28, "SUBQUERY_MULTIPLE_ROWS", "USER_ERROR"),
            InvalidColumnReference => (63, "INVALID_COLUMN_REFERENCE", "USER_ERROR"),
            InvalidJsonPath => (113, "INVALID_PATH", "USER_ERROR"),
            JsonInputConversion => (114, "JSON_INPUT_CONVERSION_ERROR", "USER_ERROR"),
            JsonOutputConversion => (115, "JSON_OUTPUT_CONVERSION_ERROR", "USER_ERROR"),
            PathEvaluation => (116, "PATH_EVALUATION_ERROR", "USER_ERROR"),
            JsonValueResult => (118, "JSON_VALUE_RESULT_ERROR", "USER_ERROR"),
            MissingColumnAliases => (88, "MISSING_COLUMN_ALIASES", "USER_ERROR"),
            MismatchedColumnAliases => (61, "MISMATCHED_COLUMN_ALIASES", "USER_ERROR"),
            ExpressionNotConstant => (75, "EXPRESSION_NOT_CONSTANT", "USER_ERROR"),
            MissingArgument => (111, "MISSING_ARGUMENT", "USER_ERROR"),
            InvalidCopartitioning => (120, "INVALID_COPARTITIONING", "USER_ERROR"),
            InvalidTableFunctionInvocation => {
                (121, "INVALID_TABLE_FUNCTION_INVOCATION", "USER_ERROR")
            }
            DuplicateRangeVariable => (122, "DUPLICATE_RANGE_VARIABLE", "USER_ERROR"),
            InvalidArguments => (76, "INVALID_ARGUMENTS", "USER_ERROR"),
            ProcedureNotFound => (29, "PROCEDURE_NOT_FOUND", "USER_ERROR"),
            InvalidProcedureArgument => (30, "INVALID_PROCEDURE_ARGUMENT", "USER_ERROR"),
            DuplicateProperty => (79, "DUPLICATE_PROPERTY", "USER_ERROR"),
            InvalidParameterUsage => (80, "INVALID_PARAMETER_USAGE", "USER_ERROR"),
            TooManyArguments => (77, "TOO_MANY_ARGUMENTS", "USER_ERROR"),
            ViewIsStale => (81, "VIEW_IS_STALE", "USER_ERROR"),
            InvalidGracePeriod => (138, "INVALID_GRACE_PERIOD", "USER_ERROR"),
            ViewIsRecursive => (82, "VIEW_IS_RECURSIVE", "USER_ERROR"),
            DuplicateWindowName => (92, "DUPLICATE_WINDOW_NAME", "USER_ERROR"),
            MergeTargetRowMultipleMatches => {
                (119, "MERGE_TARGET_ROW_MULTIPLE_MATCHES", "USER_ERROR")
            }
            IcebergInvalidMetadata => (0x0504_0001, "ICEBERG_INVALID_METADATA", EXTERNAL),
            IcebergFilesystemError => (0x0504_0008, "ICEBERG_FILESYSTEM_ERROR", EXTERNAL),
            IcebergCommitError => (0x0504_000C, "ICEBERG_COMMIT_ERROR", EXTERNAL),
            HiveCorruptedColumnStatistics => {
                (0x0100_0025, "HIVE_CORRUPTED_COLUMN_STATISTICS", EXTERNAL)
            }
            HiveInvalidMetadata => (0x0100_000c, "HIVE_INVALID_METADATA", EXTERNAL),
            HiveInvalidTimestampCoercion => {
                (0x0100_002b, "HIVE_INVALID_TIMESTAMP_COERCION", EXTERNAL)
            }
            HivePartitionSchemaMismatch => {
                (0x0100_0008, "HIVE_PARTITION_SCHEMA_MISMATCH", EXTERNAL)
            }
            HivePartitionDroppedDuringQuery => {
                (0x0100_001f, "HIVE_PARTITION_DROPPED_DURING_QUERY", EXTERNAL)
            }
            HiveExceededSplitBufferingLimit => (
                0x0100_0026,
                "HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT",
                "USER_ERROR",
            ),
            HiveExceededPartitionLimit => {
                (0x0100_001d, "HIVE_EXCEEDED_PARTITION_LIMIT", "USER_ERROR")
            }
            IcebergTooManyOpenPartitions => (
                0x0504_0002,
                "ICEBERG_TOO_MANY_OPEN_PARTITIONS",
                "USER_ERROR",
            ),
            TransactionConflict => (17, "TRANSACTION_CONFLICT", "USER_ERROR"),
            GenericInternal => (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"),
            PageTransportError => (65539, "PAGE_TRANSPORT_ERROR", "INTERNAL_ERROR"),
            PageTransportTimeout => (65540, "PAGE_TRANSPORT_TIMEOUT", "INTERNAL_ERROR"),
            NoNodesAvailable => (65541, "NO_NODES_AVAILABLE", "INTERNAL_ERROR"),
            RemoteTaskError => (65542, "REMOTE_TASK_ERROR", "INTERNAL_ERROR"),
            ServerShuttingDown => (65545, "SERVER_SHUTTING_DOWN", "INTERNAL_ERROR"),
            FunctionImplementationMissing => {
                (65546, "FUNCTION_IMPLEMENTATION_MISSING", "INTERNAL_ERROR")
            }
            ServerStartingUp => (65548, "SERVER_STARTING_UP", "INTERNAL_ERROR"),
            ProcedureCallFailed => (65551, "PROCEDURE_CALL_FAILED", "INTERNAL_ERROR"),
            OptimizerTimeout => (65556, "OPTIMIZER_TIMEOUT", "INTERNAL_ERROR"),
            RemoteHostGone => (65558, "REMOTE_HOST_GONE", "INTERNAL_ERROR"),
            CatalogNotAvailable => (65565, "CATALOG_NOT_AVAILABLE", "INTERNAL_ERROR"),
            InsufficientResources => (
                131072,
                "GENERIC_INSUFFICIENT_RESOURCES",
                "INSUFFICIENT_RESOURCES",
            ),
            InvalidColumnProperty => (39, "INVALID_COLUMN_PROPERTY", "USER_ERROR"),
            QueryRejected => (31, "QUERY_REJECTED", "USER_ERROR"),
            InvalidResourceGroup => (65561, "INVALID_RESOURCE_GROUP", "INTERNAL_ERROR"),
            QueryQueueFull => (131074, "QUERY_QUEUE_FULL", "INSUFFICIENT_RESOURCES"),
            ExceededTimeLimit => (131075, "EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES"),
            ExceededGlobalMemoryLimit => (
                131073,
                "EXCEEDED_GLOBAL_MEMORY_LIMIT",
                "INSUFFICIENT_RESOURCES",
            ),
            ClusterOutOfMemory => (131076, "CLUSTER_OUT_OF_MEMORY", "INSUFFICIENT_RESOURCES"),
            ExceededLocalMemoryLimit => (
                131079,
                "EXCEEDED_LOCAL_MEMORY_LIMIT",
                "INSUFFICIENT_RESOURCES",
            ),
        }
    }
}

fn failure_fields(failure: ClientQueryFailure) -> (i32, &'static str, &'static str) {
    (failure.code, failure.name, failure.error_type)
}

/// Pure projection used by mapping tests. Production callers retain their query ID.
#[cfg(test)]
pub(crate) fn query_error(source: TrinoErrorSource<'_>) -> TrinoQueryError {
    project_source(None, source, None, None)
}

pub(crate) fn query_error_for_query(
    query_id: &str,
    source: TrinoErrorSource<'_>,
) -> TrinoQueryError {
    project_source(Some(query_id), source, None, None)
}

/// Preserve the originating typed source and the original owner's independent
/// cumulative effect fact before applying the protocol's display bound.
pub(crate) fn query_error_for_query_with_effect(
    query_id: &str,
    source: TrinoErrorSource<'_>,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    project_source(Some(query_id), source, effect, None)
}

pub(crate) fn query_error_for_entry(
    entry: &crate::entry::QueryEntry,
    source: TrinoErrorSource<'_>,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    project_source(
        Some(entry.id.as_str()),
        source,
        effect,
        entry.registration.as_ref(),
    )
}

enum PublicMessage<'a> {
    Borrowed(&'a str),
    Namespace {
        message: &'a str,
        location: Option<TrinoErrorLocation>,
    },
    ManagementCancellation(&'a ManagementCancellationReceipt),
    AddFilesUnknown(&'a str),
    Session(&'a StatementSessionError),
    Execution(&'a ExecutionFailureInput),
    OpenPartitionLimit {
        limit: u64,
        opening: u64,
    },
}
impl fmt::Display for PublicMessage<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Borrowed(message) => formatter.write_str(message),
            Self::Namespace { message, location } => {
                if let Some(location) = location {
                    write!(
                        formatter,
                        "line {}:{}: ",
                        location.line_number, location.column_number
                    )?;
                }
                formatter.write_str(message)
            }
            Self::ManagementCancellation(receipt) if receipt.is_user_cancel() => {
                write!(formatter, "Query canceled by user '{}'", receipt.user())
            }
            Self::ManagementCancellation(receipt) => {
                write!(formatter, "Query killed by user '{}'. ", receipt.user())?;
                match receipt.message().filter(|message| !message.is_empty()) {
                    Some(message) => write!(formatter, "Message: {message}"),
                    None => formatter.write_str("No message provided."),
                }
            }
            Self::AddFilesUnknown(message) => write!(formatter, "Failed to add files: {message}"),
            Self::Session(error) => fmt::Display::fmt(error, formatter),
            Self::OpenPartitionLimit { limit, opening } => write!(
                formatter,
                "Exceeded limit of {limit} open writers for partitions: {opening}"
            ),
            // ExecutionFailureInput::user_error has no location and renders
            // exactly this descriptor prefix plus the original safe detail.
            // Borrow both facts instead of cloning the detail into a UserError.
            Self::Execution(input) if input.row_match_violation_message().is_some() => formatter
                .write_str(
                    input
                        .row_match_violation_message()
                        .expect("declared SQL message"),
                ),
            Self::Execution(input) => write!(
                formatter,
                "[{}] {}",
                input.descriptor().descriptor.code,
                input.detail()
            ),
        }
    }
}
fn project_source(
    query_id: Option<&str>,
    source: TrinoErrorSource<'_>,
    effect: Option<StatementExternalEffectDisposition>,
    registration: Option<&ClientQueryRegistration>,
) -> TrinoQueryError {
    let effects = match &source {
        TrinoErrorSource::Service { error, .. } => error.early_writes(),
        TrinoErrorSource::Session {
            error: StatementSessionError::Service(error),
            ..
        } => error.early_writes(),
        _ => None,
    };
    let mut result = project_failure(query_id, source, effect, registration);
    if let Some(e) = effects {
        let suffix = format!(
            " Partial write effects, do not retry (committed_rows={}, unknown_rows={}, lost_tasks={})",
            e.committed_rows, e.unknown_rows, e.lost_tasks
        );
        let mut message = diagnostics::bound_display(format_args!("{}{suffix}", result.message));
        message.preserve_truncated_suffix(&suffix);
        result.message = message.message;
    }
    result
}

fn project_failure(
    query_id: Option<&str>,
    source: TrinoErrorSource<'_>,
    effect: Option<StatementExternalEffectDisposition>,
    registration: Option<&ClientQueryRegistration>,
) -> TrinoQueryError {
    let (input, original_effect) = match &source {
        TrinoErrorSource::Execution { error, .. } => (error.execution_failure(), None),
        TrinoErrorSource::Service { error, .. } => (
            error.execution_failure(),
            error.external_effect_disposition(),
        ),
        TrinoErrorSource::Session {
            error: StatementSessionError::Service(error),
            ..
        } => (
            error.execution_failure(),
            error.external_effect_disposition(),
        ),
        _ => (None, None),
    };
    if let Some(input) = input
        && let Some(message) = novarocks_query::execution_error::admission_detail(input)
    {
        return project_message(
            query_id,
            execution_code(input),
            PublicMessage::Borrowed(message),
            None,
            StatementExternalEffectDisposition::combine(original_effect, effect),
        );
    }
    let memory = match &source {
        TrinoErrorSource::Cancellation {
            reason: QueryCancellationReason::ClusterMemory(reason),
            ..
        }
        | TrinoErrorSource::OriginalCancellation(QueryCancellationReason::ClusterMemory(reason)) => {
            Some(*reason)
        }
        _ => input.and_then(ExecutionFailureInput::cluster_memory_failure),
    };
    if let Some(reason) = memory {
        let effect = StatementExternalEffectDisposition::combine(original_effect, effect);
        let code = cluster_memory_code(reason);
        let message = cluster_memory_message(
            reason,
            effect.is_some_and(StatementExternalEffectDisposition::do_not_retry),
        );
        return project_message(
            query_id,
            code,
            PublicMessage::Borrowed(&message),
            None,
            effect,
        );
    }
    if let Some(input) = input.filter(|input| is_local_memory_limit_failure(input)) {
        let effect = StatementExternalEffectDisposition::combine(original_effect, effect);
        let message = local_memory_limit_message(input, |execution, stage| {
            registration?.stage_output_number(execution, stage)
        });
        return match message {
            Ok(message) => project_message(
                query_id,
                Code::ExceededLocalMemoryLimit,
                PublicMessage::Borrowed(&message),
                None,
                effect,
            ),
            Err(invariant) => project_message(
                query_id,
                Code::GenericInternal,
                PublicMessage::Borrowed(invariant),
                None,
                effect,
            ),
        };
    }
    let (code, message, location) = match source {
        TrinoErrorSource::Service { error, sql } => {
            return service_error(query_id, error, sql, effect);
        }
        TrinoErrorSource::Execution { error, sql: _sql } => {
            let (code, message) = match error.execution_failure() {
                Some(input) => {
                    let code = execution_code(input);
                    (code, execution_message(input, code))
                }
                None => (
                    match error.kind() {
                        QueryExecutionErrorKind::InvalidRequest => Code::GenericUser,
                        QueryExecutionErrorKind::Rejected => Code::InsufficientResources,
                        QueryExecutionErrorKind::Cancelled => Code::UserCanceled,
                        QueryExecutionErrorKind::DeadlineExceeded => Code::ExceededTimeLimit,
                        QueryExecutionErrorKind::Failed => Code::GenericInternal,
                    },
                    PublicMessage::Borrowed(error.message()),
                ),
            };
            // ExecutionFailureInput owns no SQL location. Service UserError
            // locations retain their exact original source boundary below.
            (code, message, None)
        }
        TrinoErrorSource::Session { error, sql } => match error {
            StatementSessionError::Service(error) => {
                return service_error(query_id, error, sql, effect);
            }
            StatementSessionError::InvalidSessionProperty { .. } => (
                Code::InvalidSessionProperty,
                PublicMessage::Session(error),
                None,
            ),
            StatementSessionError::TimeZoneNotSupported { .. } => {
                (Code::NotSupported, PublicMessage::Session(error), None)
            }
        },
        TrinoErrorSource::Cancellation { reason, message } => (
            cancellation_code(reason),
            PublicMessage::Borrowed(message),
            None,
        ),
        TrinoErrorSource::OriginalCancellation(reason) => {
            let code = cancellation_code(&reason);
            let input = match reason {
                // The drain timeout belongs to the coordinator lifecycle.
                QueryCancellationReason::CoordinatorDrainDeadlineExceeded { .. } => {
                    governed_cancellation_failure_input(
                        WorkCancellationReason::CoordinatorDrainDeadlineExceeded,
                    )
                }
                reason => cancellation_failure_input(reason),
            };
            return project_message(
                query_id,
                code,
                PublicMessage::Execution(&input),
                None,
                effect,
            );
        }
        TrinoErrorSource::ManagementCancellation(receipt) => (
            if receipt.is_user_cancel() {
                Code::UserCanceled
            } else {
                Code::AdministrativelyKilled
            },
            PublicMessage::ManagementCancellation(receipt),
            None,
        ),
        TrinoErrorSource::Unsupported { message } => {
            (Code::NotSupported, PublicMessage::Borrowed(message), None)
        }
        TrinoErrorSource::QueryTextTooLarge { message } => (
            Code::QueryTextTooLarge,
            PublicMessage::Borrowed(message),
            None,
        ),
        TrinoErrorSource::RowTooLarge { message } => (
            Code::InsufficientResources,
            PublicMessage::Borrowed(message),
            None,
        ),
        TrinoErrorSource::ImpersonationDenied => (
            Code::PermissionDenied,
            PublicMessage::Borrowed("Access Denied: Cannot impersonate another user"),
            None,
        ),
        TrinoErrorSource::CoordinatorDraining => (
            Code::ServerShuttingDown,
            PublicMessage::Borrowed(QueryServiceError::COORDINATOR_DRAINING_MESSAGE),
            None,
        ),
    };
    project_message(query_id, code, message, location, effect)
}
// Design: ADR-0412 (docs/adr/ADR-0412-publish-development-catalogs-after-materialization.md).
fn project_message(
    query_id: Option<&str>,
    code: Code,
    message: PublicMessage<'_>,
    location: Option<TrinoErrorLocation>,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    if code == Code::MergeTargetRowMultipleMatches {
        return project(code, diagnostics::bound_display(&message), location);
    }
    let effect = if code == Code::TableAlreadyExists {
        // The connector's same-name rejection has a standard public message.
        // Keep any stronger cumulative effect that forbids a statement retry.
        effect.filter(|effect| effect.do_not_retry())
    } else {
        effect
    };
    let public = StatementExternalEffectDisposition::diagnostic(&message, effect);
    project_public_diagnostic(query_id, code, &public, location, effect)
}

fn project_public_diagnostic(
    query_id: Option<&str>,
    code: Code,
    public: &impl fmt::Display,
    location: Option<TrinoErrorLocation>,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    let mut bounded = diagnostics::bound_display(public);
    if bounded.truncated {
        if let Some(effect) = effect.filter(|effect| effect.do_not_retry()) {
            let suffix = StatementExternalEffectDisposition::diagnostic(&"", Some(effect));
            bounded.preserve_truncated_suffix(&suffix.to_string());
        }
        if let Some(query_id) = query_id {
            tracing::warn!(client_query_id = query_id, full_error = %public,
                client_message_json_bytes = bounded.json_bytes,
                max_message_json_bytes = diagnostics::MAX_MESSAGE_JSON_BYTES,
                "Trino client error message truncated; full public diagnostic retained here");
        }
    }
    project(code, bounded, location)
}
fn project(
    code: Code,
    bounded: BoundedMessage,
    error_location: Option<TrinoErrorLocation>,
) -> TrinoQueryError {
    let (error_code, error_name, error_type) = code.fields();
    TrinoQueryError {
        message: bounded.message,
        error_code,
        error_name,
        error_type,
        error_location,
        sql_state: None,
        failure_info: None,
    }
}
fn service_error(
    query_id: Option<&str>,
    error: &QueryServiceError,
    sql: &str,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    let combined_effect =
        StatementExternalEffectDisposition::combine(error.external_effect_disposition(), effect);
    if let Some(input) = error.execution_failure() {
        let publication =
            novarocks_query::execution_error::data_mutation_publication_effect(error, "add_files");
        let public_effect =
            StatementExternalEffectDisposition::combine(combined_effect, publication)
                .filter(|effect| effect.do_not_retry());
        if publication == Some(StatementExternalEffectDisposition::CommitUnknown) {
            let message = if add_files_execution_code(input, publication.is_some())
                == Some(Code::IcebergCommitError)
            {
                PublicMessage::Borrowed(input.detail().as_str())
            } else {
                PublicMessage::AddFilesUnknown(input.detail().as_str())
            };
            return project_message(
                query_id,
                Code::IcebergCommitError,
                message,
                None,
                public_effect,
            );
        }
        if let Some(code) = add_files_execution_code(input, publication.is_some()) {
            return project_message(
                query_id,
                code,
                PublicMessage::Borrowed(input.detail().as_str()),
                None,
                public_effect,
            );
        }
        if input.fact().class() == FailureClass::Unsupported
            && novarocks_query::execution_error::has_explicit_connector_detail(error)
        {
            return project_message(
                query_id,
                Code::NotSupported,
                PublicMessage::Borrowed(input.detail().as_str()),
                None,
                public_effect,
            );
        }
    }
    if let Some(message) = novarocks_query::execution_error::optimizer_timeout_message(error) {
        return project_message(
            query_id,
            Code::OptimizerTimeout,
            PublicMessage::Borrowed(&message),
            None,
            combined_effect,
        );
    }
    let code = if let Some(input) = error.execution_failure() {
        execution_code(input)
    } else if let Some(user) = error.user_error() {
        // Unknown stable identities are explicit internal failures. No message
        // or phase heuristic may turn a newly added code into a user error.
        user_code(user.code().as_str()).unwrap_or(Code::GenericInternal)
    } else {
        match error.kind() {
            QueryServiceErrorKind::Parse => Code::Syntax,
            QueryServiceErrorKind::BadDatabase => Code::SchemaNotFound,
            QueryServiceErrorKind::Unsupported => Code::NotSupported,
            QueryServiceErrorKind::PermissionDenied => Code::PermissionDenied,
            QueryServiceErrorKind::NoSuchSession => Code::NotFound,
            QueryServiceErrorKind::Interrupted => Code::UserCanceled,
            QueryServiceErrorKind::Timeout => Code::ExceededTimeLimit,
            QueryServiceErrorKind::InvalidValue => Code::GenericUser,
            QueryServiceErrorKind::Unavailable => Code::ServerStartingUp,
            QueryServiceErrorKind::CoordinatorDraining => Code::ServerShuttingDown,
            QueryServiceErrorKind::Internal => Code::GenericInternal,
        }
    };
    if code == Code::MergeTargetRowMultipleMatches {
        let message = error
            .execution_failure()
            .and_then(|input| input.row_match_violation_message())
            .or_else(|| {
                error
                    .user_error()
                    .and_then(|user| row_match_message_for_code(user.code().as_str()))
            })
            .expect("declared row match SQL identity has a standard message");
        return project(code, diagnostics::bound_display(message), None);
    }
    if let Some(user) = error.user_error()
        && matches!(
            user.code().as_str(),
            "sql.admit.use_missing_catalog"
                | "sql.admit.use_catalog_not_found"
                | "sql.admit.use_schema_not_found"
                | "sql.analyze.table_reference_catalog_not_found"
                | "sql.analyze.table_reference_schema_not_found"
                | "sql.analyze.table_reference_not_found"
        )
    {
        let location = service_location(error, sql);
        return project_message(
            query_id,
            code,
            PublicMessage::Namespace {
                message: user.message(),
                location,
            },
            location,
            combined_effect,
        );
    }
    if let Some(user) = error.user_error()
        && user.code().as_str() == "sql.admit.procedure_not_found"
    {
        return project_message(
            query_id,
            code,
            PublicMessage::Borrowed(user.message()),
            service_location(error, sql),
            combined_effect,
        );
    }
    if let Some(input) = error.execution_failure() {
        let has_publication_suffix = commit_failure_code(input).is_some();
        let message = if has_publication_suffix || code == Code::IcebergCommitError {
            novarocks_query::execution_error::prefixed_connector_failure_detail(error)
                .map(PublicMessage::Borrowed)
                .unwrap_or_else(|| execution_message(input, code))
        } else if let Some(
            CatalogDdlFailure::CatalogNotFound(detail)
            | CatalogDdlFailure::CatalogAlreadyExists(detail),
        ) = error
            .failure_cause()
            .filter(|cause| cause.failure_fact() == input.fact())
            .and_then(|cause| cause.downcast_ref::<CatalogDdlFailure>())
        {
            // Only these direct causes carry a complete public catalog name.
            // Wrapped connector failures retain their original safe detail.
            PublicMessage::Borrowed(detail)
        } else {
            execution_message(input, code)
        };
        if has_publication_suffix {
            let public = error.diagnostic_with_execution_detail(&message, effect);
            return project_public_diagnostic(query_id, code, &public, None, combined_effect);
        }
        if matches!(
            code,
            Code::IcebergTooManyOpenPartitions
                | Code::HiveExceededSplitBufferingLimit
                | Code::HiveExceededPartitionLimit
                | Code::HivePartitionSchemaMismatch
                | Code::HiveCorruptedColumnStatistics
                | Code::HiveInvalidMetadata
                | Code::HiveInvalidTimestampCoercion
                | Code::TableAlreadyExists
                | Code::NoNodesAvailable
                | Code::CatalogNotAvailable
        ) || input.is_insufficient_workers()
            || connector_admission_code(input).is_some()
            || catalog_ddl_failure_code(input).is_some()
            || code.uses_iceberg_maintenance_detail()
            || is_legacy_interval_key_collision(input)
            || is_insert_row_filter_violation(input)
        {
            return project_message(query_id, code, message, None, combined_effect);
        }
    }
    let public = error.diagnostic_with_external_effect(effect);
    project_public_diagnostic(
        query_id,
        code,
        &public,
        service_location(error, sql),
        combined_effect,
    )
}

fn cluster_memory_code(reason: ClusterMemoryFailure) -> Code {
    match reason {
        ClusterMemoryFailure::Pressure => Code::ClusterOutOfMemory,
        ClusterMemoryFailure::UserLimit(_) | ClusterMemoryFailure::TotalLimit(_) => {
            Code::ExceededGlobalMemoryLimit
        }
    }
}

fn cancellation_code(reason: &QueryCancellationReason) -> Code {
    match reason {
        QueryCancellationReason::ClusterMemory(reason) => cluster_memory_code(*reason),
        QueryCancellationReason::ExecutionCancellationRequested
        | QueryCancellationReason::ClientCancelRequested => Code::UserCanceled,
        QueryCancellationReason::ExecutionOwnerDropped => Code::GenericInternal,
        QueryCancellationReason::ClientDisconnected => Code::Abandoned,
        QueryCancellationReason::ExplicitKill { .. }
        | QueryCancellationReason::ExplicitKillConnection { .. } => Code::AdministrativelyKilled,
        QueryCancellationReason::DeadlineExceeded { .. }
        | QueryCancellationReason::PlanningTimeExceeded { .. }
        | QueryCancellationReason::CoordinatorDrainDeadlineExceeded { .. } => {
            Code::ExceededTimeLimit
        }
        QueryCancellationReason::ServerShutdown => Code::ServerShuttingDown,
    }
}

fn row_match_message_for_code(code: &str) -> Option<&'static str> {
    use novarocks_query::execution_error::{
        MERGE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE, UPDATE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE,
    };
    match code {
        "query.execution.subquery_multiple_rows" => {
            Some("Scalar sub-query has returned multiple rows")
        }
        "query.execution.merge_target_row_multiple_matches" => {
            Some(MERGE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE)
        }
        "query.execution.update_target_row_multiple_matches" => {
            Some(UPDATE_TARGET_ROW_MULTIPLE_MATCHES_MESSAGE)
        }
        _ => None,
    }
}

fn open_partition_limit(input: &ExecutionFailureInput) -> Option<(u64, u64)> {
    use novarocks_execution_types::failure::{
        ResourceDimension, connector_reason::ICEBERG_TOO_MANY_OPEN_PARTITIONS,
    };
    let fact = input.fact();
    if fact.class() != FailureClass::Resource || fact.reason() != ICEBERG_TOO_MANY_OPEN_PARTITIONS {
        return None;
    }
    let resource = fact.resource()?;
    let (limit, opening) = (resource.limit?, resource.requested?);
    (resource.dimension == ResourceDimension::Items && opening > limit).then_some((limit, opening))
}

fn add_files_execution_code(input: &ExecutionFailureInput, registration: bool) -> Option<Code> {
    use novarocks_execution_types::failure::connector_reason::*;
    let fact = input.fact();
    if matches!(fact.class(), FailureClass::Resource | FailureClass::Control) {
        return None;
    }
    Some(match fact.reason() {
        ADD_FILES_DISABLED => Code::PermissionDenied,
        PROCEDURE_ARGUMENT_INVALID => Code::InvalidProcedureArgument,
        LOCATION_NOT_FOUND => Code::NotFound,
        SOURCE_TYPE_MISMATCH => Code::TypeMismatch,
        NOT_NULL_VIOLATION => Code::ConstraintViolation,
        ICEBERG_COMMIT_ERROR | ICEBERG_COMMIT_STATE_UNKNOWN if registration => {
            Code::IcebergCommitError
        }
        COMMIT_TRANSACTION_CONFLICT if registration => Code::TransactionConflict,
        _ => return None,
    })
}

fn commit_failure_code(input: &ExecutionFailureInput) -> Option<Code> {
    use novarocks_execution_types::failure::connector_reason::{
        COMMIT_TRANSACTION_CONFLICT, ICEBERG_COMMIT_STATE_UNKNOWN,
        ICEBERG_COMMIT_VALIDATION_CONFLICT,
    };
    let fact = input.fact();
    if fact.class() != FailureClass::Dependency
        || fact.evidence() != FailureEvidence::Originating
        || !matches!(input.site(), ExecutionFailureSite::Coordinator)
    {
        return None;
    }
    match fact.reason() {
        COMMIT_TRANSACTION_CONFLICT => Some(Code::TransactionConflict),
        ICEBERG_COMMIT_VALIDATION_CONFLICT | ICEBERG_COMMIT_STATE_UNKNOWN => {
            Some(Code::IcebergCommitError)
        }
        _ => None,
    }
}

fn is_legacy_interval_key_collision(input: &ExecutionFailureInput) -> bool {
    let fact = input.fact();
    fact.class() == FailureClass::Unsupported
        && fact.reason() == novarocks_result_render::LEGACY_INTERVAL_MAP_KEY_COLLISION
}

fn is_insert_row_filter_violation(input: &ExecutionFailureInput) -> bool {
    let fact = input.fact();
    fact.class() == FailureClass::Data
        && fact.reason()
            == novarocks_execution_types::failure::kernel_reason::INSERT_ROW_FILTER_VIOLATION
}

fn execution_message(input: &ExecutionFailureInput, code: Code) -> PublicMessage<'_> {
    if matches!(code, Code::SubqueryMultipleRows) {
        return PublicMessage::Borrowed("Scalar sub-query has returned multiple rows");
    }
    if is_insert_row_filter_violation(input) {
        return PublicMessage::Borrowed(
            novarocks_execution_types::failure::kernel_reason::INSERT_ROW_FILTER_MESSAGE,
        );
    }
    if is_legacy_interval_key_collision(input) {
        return PublicMessage::Borrowed(
            "Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL",
        );
    }
    if commit_failure_code(input).is_some()
        || connector_admission_code(input).is_some()
        || catalog_ddl_failure_code(input).is_some()
        || input.is_insufficient_workers()
        || code.uses_iceberg_maintenance_detail()
        || matches!(
            code,
            Code::HiveExceededSplitBufferingLimit
                | Code::HiveExceededPartitionLimit
                | Code::HivePartitionSchemaMismatch
                | Code::HiveCorruptedColumnStatistics
                | Code::HiveInvalidMetadata
                | Code::HiveInvalidTimestampCoercion
                | Code::TableAlreadyExists
                | Code::NoNodesAvailable
                | Code::CatalogNotAvailable
        )
    {
        return PublicMessage::Borrowed(input.detail().as_str());
    }
    match open_partition_limit(input) {
        Some((limit, opening)) => PublicMessage::OpenPartitionLimit { limit, opening },
        None => PublicMessage::Execution(input),
    }
}

fn connector_admission_code(input: &ExecutionFailureInput) -> Option<Code> {
    use novarocks_execution_types::failure::connector_reason as reason;
    let fact = input.fact();
    if fact.class() != FailureClass::Data
        || fact.evidence() != FailureEvidence::Originating
        || !matches!(input.site(), ExecutionFailureSite::Coordinator)
    {
        return None;
    }
    match fact.reason() {
        reason::PARTITION_FILTER_REQUIRED => Some(Code::QueryRejected),
        reason::INVALID_COLUMN_PROPERTY => Some(Code::InvalidColumnProperty),
        _ => None,
    }
}

fn catalog_ddl_failure_code(input: &ExecutionFailureInput) -> Option<Code> {
    let fact = input.fact();
    if fact.class() != FailureClass::Data
        || fact.evidence() != FailureEvidence::Originating
        || !matches!(input.site(), ExecutionFailureSite::Coordinator)
    {
        return None;
    }
    match fact.reason() {
        DDL_RELATION_NOT_FOUND => Some(Code::TableNotFound),
        DDL_RELATION_ALREADY_EXISTS => Some(Code::TableAlreadyExists),
        DDL_CATALOG_NOT_FOUND => Some(Code::CatalogNotFound),
        DDL_CATALOG_ALREADY_EXISTS => Some(Code::AlreadyExists),
        DDL_COLUMN_NOT_FOUND => Some(Code::ColumnNotFound),
        DDL_DROP_MATERIALIZED_VIEW_NOT_FOUND => Some(Code::GenericUser),
        DDL_MATERIALIZED_VIEW_ALREADY_EXISTS => Some(Code::AlreadyExists),
        DDL_NOT_SUPPORTED => Some(Code::NotSupported),
        DDL_SCHEMA_NOT_EMPTY => Some(Code::SchemaNotEmpty),
        DDL_SCHEMA_NOT_FOUND => Some(Code::SchemaNotFound),
        // Trino REST location lookup raises the SPI SchemaNotFoundException,
        // which extends NotFoundException, unlike analyzer schema resolution.
        ICEBERG_CREATE_NAMESPACE_NOT_FOUND => Some(Code::NotFound),
        _ => None,
    }
}

fn execution_code(input: &ExecutionFailureInput) -> Code {
    if is_insert_row_filter_violation(input) {
        return Code::PermissionDenied;
    }
    if is_legacy_interval_key_collision(input) {
        return Code::NotSupported;
    }
    if let Some(code) = commit_failure_code(input) {
        return code;
    }
    if input.fact().evidence() == FailureEvidence::Originating
        && matches!(input.site(), ExecutionFailureSite::Coordinator)
    {
        use novarocks_execution_types::failure::connector_reason::{
            HIVE_EXCEEDED_PARTITION_LIMIT, HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT,
            HIVE_PARTITION_DROPPED_DURING_QUERY, HIVE_PARTITION_SCHEMA_MISMATCH,
        };
        match (input.fact().reason(), input.fact().class()) {
            (HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT, FailureClass::Data) => {
                return Code::HiveExceededSplitBufferingLimit;
            }
            (HIVE_EXCEEDED_PARTITION_LIMIT, FailureClass::Data) => {
                return Code::HiveExceededPartitionLimit;
            }
            (HIVE_PARTITION_SCHEMA_MISMATCH, FailureClass::Data) => {
                return Code::HivePartitionSchemaMismatch;
            }
            (HIVE_PARTITION_DROPPED_DURING_QUERY, FailureClass::Dependency) => {
                return Code::HivePartitionDroppedDuringQuery;
            }
            _ => {}
        }
    }
    if let Some(code) = connector_admission_code(input) {
        return code;
    }
    if let Some(code) = catalog_ddl_failure_code(input) {
        return code;
    }
    if open_partition_limit(input).is_some() {
        return Code::IcebergTooManyOpenPartitions;
    }
    if input.row_match_violation_message().is_some() {
        return Code::MergeTargetRowMultipleMatches;
    }
    if input.is_no_nodes_available() {
        return Code::NoNodesAvailable;
    }
    let fact = input.fact();
    if fact.class() == FailureClass::Dependency
        && fact.evidence() == FailureEvidence::Originating
        && fact.reason() == novarocks_execution_types::descriptor::CATALOG_NOT_AVAILABLE_REASON
        && matches!(
            input.site(),
            ExecutionFailureSite::Task { .. } | ExecutionFailureSite::Operation { .. }
        )
    {
        return Code::CatalogNotAvailable;
    }
    use novarocks_execution_types::failure::kernel_reason::{
        JSON_INPUT_CONVERSION_ERROR, JSON_OUTPUT_CONVERSION_ERROR, JSON_VALUE_RESULT_ERROR,
        PATH_EVALUATION_ERROR,
    };
    use novarocks_execution_types::failure::sql_reason::OPTIMIZER_TIMEOUT;
    match (fact.class(), fact.reason()) {
        (FailureClass::Data, HIVE_CORRUPTED_COLUMN_STATISTICS)
            if fact.evidence() == FailureEvidence::Originating =>
        {
            return Code::HiveCorruptedColumnStatistics;
        }
        (FailureClass::Data, HIVE_INVALID_METADATA)
            if fact.evidence() == FailureEvidence::Originating =>
        {
            return Code::HiveInvalidMetadata;
        }
        (FailureClass::Data, HIVE_INVALID_TIMESTAMP_COERCION)
            if fact.evidence() == FailureEvidence::Originating =>
        {
            return Code::HiveInvalidTimestampCoercion;
        }
        (FailureClass::Data, JSON_INPUT_CONVERSION_ERROR) => return Code::JsonInputConversion,
        (FailureClass::Data, JSON_OUTPUT_CONVERSION_ERROR) => return Code::JsonOutputConversion,
        (FailureClass::Data, JSON_VALUE_RESULT_ERROR) => return Code::JsonValueResult,
        (FailureClass::Data, PATH_EVALUATION_ERROR) => return Code::PathEvaluation,
        (FailureClass::Data, ICEBERG_DUPLICATE_ROW_FIELD_NAME) => return Code::DuplicateColumnName,
        (FailureClass::Data, ICEBERG_TABLE_ALREADY_EXISTS)
            if fact.evidence() == FailureEvidence::Originating
                && matches!(input.site(), ExecutionFailureSite::Coordinator) =>
        {
            return Code::TableAlreadyExists;
        }
        (FailureClass::Data, REGISTER_TABLE_DISABLED) => return Code::PermissionDenied,
        (FailureClass::Data, PROCEDURE_ARGUMENT_INVALID) => return Code::InvalidProcedureArgument,
        (FailureClass::Data, ICEBERG_INVALID_METADATA) => return Code::IcebergInvalidMetadata,
        (FailureClass::Dependency, ICEBERG_FILESYSTEM_ERROR) => {
            return Code::IcebergFilesystemError;
        }
        (FailureClass::Dependency, ICEBERG_COMMIT_ERROR) => return Code::IcebergCommitError,
        (FailureClass::Unexpected, OPTIMIZER_TIMEOUT) => return Code::OptimizerTimeout,
        _ => {}
    }
    let descriptor = input.descriptor().descriptor;
    let code = user_code(descriptor.code.as_str()).unwrap_or(Code::GenericInternal);
    // ConnectorMutationFailureKind::AlreadyExists owns the Data/CONNECTOR/6002
    // fact (spi/connector/mutation.rs). Its entity is unspecified, so the wire
    // uses Trino's general ALREADY_EXISTS rather than guessing a table kind.
    // CatalogApplicationErrorKind::AlreadyExists owns Data/METADATA/902.
    if code == Code::GenericUser
        && fact.class() == FailureClass::Data
        && ((fact.reason().domain() == domain::CONNECTOR.get() && fact.reason().code() == 6002)
            || (fact.reason().domain() == domain::METADATA.get() && fact.reason().code() == 902))
    {
        return Code::AlreadyExists;
    }
    if code != Code::RemoteTaskError {
        return code;
    }
    let reason = input.fact().reason();
    // These refinements require an actual Dependency descriptor. Resource and
    // Control facts retain their authored classes even if their reason matches.
    if [
        QueryFailureReason::BackendLost,
        QueryFailureReason::TaskAbandoned,
        QueryFailureReason::ObservationLost,
    ]
    .iter()
    .any(|candidate| candidate.failure_fact().reason() == reason)
    {
        Code::RemoteHostGone
    } else if reason
        == QueryFailureReason::TransportDeadline
            .failure_fact()
            .reason()
    {
        Code::PageTransportTimeout
    } else if [
        QueryFailureReason::TransportRefused,
        QueryFailureReason::TransportCapacity,
    ]
    .iter()
    .any(|candidate| candidate.failure_fact().reason() == reason)
    {
        Code::PageTransportError
    } else {
        Code::RemoteTaskError
    }
}

fn user_code(code: &str) -> Option<Code> {
    use Code::*;
    Some(match code {
        "query.execution.merge_target_row_multiple_matches"
        | "query.execution.update_target_row_multiple_matches" => MergeTargetRowMultipleMatches,
        "sql.lex.unexpected_character"
        | "sql.lex.unterminated_string"
        | "sql.lex.unterminated_quoted_identifier"
        | "sql.lex.unterminated_comment"
        | "sql.parse.unexpected_token"
        | "sql.validate.invalid_structure" => Syntax,
        "sql.validate.duplicate_cte_name" => DuplicateNamedQuery,
        "sql.validate.duplicate_window_name" => DuplicateWindowName,
        "sql.validate.invalid_window_frame_bounds" | "sql.analyze.invalid_window_frame" => {
            InvalidWindowFrame
        }
        "sql.analyze.unknown_catalog"
        | "sql.analyze.table_reference_catalog_not_found"
        | "sql.admit.show_catalog_not_found"
        | "sql.admit.use_catalog_not_found" => CatalogNotFound,
        "sql.analyze.unknown_schema"
        | "sql.analyze.table_reference_schema_not_found"
        | "sql.admit.show_schema_not_found" => SchemaNotFound,
        "sql.analyze.table_redirection" => TableRedirection,
        "sql.analyze.unknown_table"
        | "sql.analyze.table_reference_not_found"
        | "sql.admit.show_table_not_found" => TableNotFound,
        "sql.admit.use_schema_not_found" => NotFound,
        "sql.admit.show_missing_catalog"
        | "sql.admit.mv_rename_missing_catalog"
        | "sql.admit.use_missing_catalog" => MissingCatalogName,
        "sql.admit.show_missing_schema" | "sql.admit.mv_rename_missing_schema" => MissingSchemaName,
        "sql.admit.show_name_too_long" => Syntax,
        "sql.admit.kill_query_arguments" => InvalidArguments,
        "sql.admit.kill_query_argument_type" => TypeMismatch,
        "sql.admit.kill_query_invalid_argument" => InvalidProcedureArgument,
        "sql.admit.kill_query_target_not_found" => NotFound,
        "sql.admit.kill_query_target_not_running" => NotSupported,
        "sql.admit.kill_query_permission_denied" => PermissionDenied,
        "sql.analyze.unknown_column" => ColumnNotFound,
        "sql.analyze.permission_denied" => PermissionDenied,
        "sql.analyze.unknown_function" => FunctionNotFound,
        "sql.analyze.function_implementation_missing" => FunctionImplementationMissing,
        "sql.analyze.operator_not_found" => OperatorNotFound,
        "sql.analyze.ambiguous_function_call" => AmbiguousFunctionCall,
        "sql.analyze.ambiguous_name" => AmbiguousName,
        "sql.analyze.missing_column_name" => MissingColumnName,
        "sql.analyze.duplicate_column_name" => DuplicateColumnName,
        "sql.analyze.missing_column_aliases" => MissingColumnAliases,
        "sql.analyze.mismatched_column_aliases" => MismatchedColumnAliases,
        "sql.analyze.invalid_view" => InvalidView,
        "sql.analyze.view_is_stale" => ViewIsStale,
        "sql.analyze.invalid_grace_period" => InvalidGracePeriod,
        "sql.analyze.view_is_recursive" => ViewIsRecursive,
        "sql.analyze.type_mismatch" => TypeMismatch,
        "sql.admit.prepared_statement_not_found" => NotFound,
        "sql.admit.expression_not_constant" => ExpressionNotConstant,
        "sql.admit.invalid_parameter_usage" => InvalidParameterUsage,
        "sql.analyze.function_not_aggregate" => FunctionNotAggregate,
        "sql.analyze.invalid_row_filter" => InvalidRowFilter,
        "sql.analyze.invalid_column_mask" => InvalidColumnMask,
        "sql.analyze.expression_not_scalar" => ExpressionNotScalar,
        "sql.analyze.expression_not_in_distinct" => ExpressionNotInDistinct,
        "sql.analyze.nested_window" => NestedWindow,
        "sql.analyze.invalid_range" => InvalidRange,
        "sql.analyze.invalid_row_pattern" => InvalidRowPattern,
        "sql.analyze.invalid_pattern_recognition_function" => InvalidPatternRecognitionFunction,
        "sql.analyze.invalid_processing_mode" => InvalidProcessingMode,
        "sql.analyze.nested_aggregation" => NestedAggregation,
        "sql.analyze.invalid_navigation_nesting" => InvalidNavigationNesting,
        "sql.analyze.invalid_label" => InvalidLabel,
        "sql.analyze.nested_row_pattern_recognition" => NestedRowPatternRecognition,
        "sql.analyze.table_has_no_columns" => TableHasNoColumns,
        "sql.analyze.null_treatment_not_allowed" => NullTreatmentNotAllowed,
        "sql.analyze.expression_not_aggregate" => ExpressionNotAggregate,
        "sql.analyze.missing_order_by" => MissingOrderBy,
        "sql.analyze.missing_over" => MissingOver,
        "sql.analyze.invalid_order_by" => InvalidOrderBy,
        "sql.analyze.invalid_window_reference" => InvalidWindowReference,
        "sql.analyze.too_many_grouping_sets" => TooManyGroupingSets,
        "sql.analyze.invalid_partition_by" => InvalidPartitionBy,
        "sql.admit.unknown_type" | "sql.analyze.unknown_type" => TypeNotFound,
        "sql.analyze.invalid_literal" => InvalidLiteral,
        "sql.analyze.json_path_syntax" => Syntax,
        "sql.analyze.invalid_json_path" => InvalidJsonPath,
        "sql.analyze.duplicate_parameter_name" => DuplicateParameterName,
        "sql.analyze.duplicate_column_or_path_name" => DuplicateColumnOrPathName,
        "sql.analyze.missing_path_name" => MissingPathName,
        "sql.analyze.invalid_plan" => InvalidPlan,
        "query.execution.subquery_multiple_rows" => SubqueryMultipleRows,
        "sql.analyze.invalid_column_reference" => InvalidColumnReference,
        "sql.analyze.unsupported_subquery" => UnsupportedSubquery,
        "sql.analyze.numeric_out_of_range" => NumericOutOfRange,
        "sql.analyze.invalid_function_argument" => InvalidFunctionArgument,
        "sql.analyze.invalid_copartitioning" => InvalidCopartitioning,
        "sql.analyze.invalid_table_function_invocation" => InvalidTableFunctionInvocation,
        "sql.analyze.duplicate_range_variable" => DuplicateRangeVariable,
        "sql.analyze.missing_schema_name" => MissingSchemaName,
        "sql.analyze.missing_argument" => MissingArgument,
        "sql.analyze.expression_not_constant" => ExpressionNotConstant,
        "sql.analyze.invalid_argument" | "query.execution.invalid_arguments" => InvalidArguments,
        "sql.analyze.invalid_type_argument" => InvalidFunctionArgument,
        "sql.admit.invalid_table_procedure_arguments" => InvalidArguments,
        "sql.admit.table_procedure_not_found" | "sql.admit.procedure_not_found" => {
            ProcedureNotFound
        }
        "sql.admit.procedure_call_failed" => ProcedureCallFailed,
        "sql.admit.invalid_table_procedure_argument" => InvalidProcedureArgument,
        "sql.admit.duplicate_table_procedure_argument" => DuplicateProperty,
        "sql.analyze.invalid_analyze_property" => InvalidAnalyzeProperty,
        "sql.admit.invalid_catalog_property" => InvalidCatalogProperty,
        "sql.admit.invalid_default_column_value" => InvalidDefaultColumnValue,
        "sql.admit.invalid_schema_property" => InvalidSchemaProperty,
        "sql.admit.invalid_table_property" => InvalidTableProperty,
        "sql.admit.invalid_materialized_view_property" => InvalidMaterializedViewProperty,
        "sql.admit.invalid_analyze_property" => InvalidAnalyzeProperty,
        "sql.admit.invalid_branch_property" => InvalidBranchProperty,
        "sql.admit.invalid_session_property" => InvalidSessionProperty,
        "sql.admit.session_catalog_not_found" => CatalogNotFound,
        "sql.admit.not_in_transaction" => NotInTransaction,
        "sql.admit.schema_already_exists" => SchemaAlreadyExists,
        "sql.admit.table_already_exists" => TableAlreadyExists,
        "sql.admit.materialized_view_target"
        | "sql.analyze.invalid_query_shape"
        | "query.execution.invalid_data" => GenericUser,
        "sql.parse.unsupported_statement"
        | "sql.admit.unsupported_statement"
        | "sql.admit.unsupported_session_property"
        | "sql.analyze.unsupported_expression"
        | "sql.analyze.unsupported_query_shape"
        | "sql.analyze.unavailable_implementation"
        | "sql.admit.session_global_scope_unsupported"
        | "sql.admit.session_transaction_unsupported"
        | "sql.admit.kill_connection_unsupported"
        | "sql.admit.persisted_definition_semantics_unsupported"
        | "sql.admit.client_type_unsupported"
        | "sql.admit.delete_requires_where"
        | "sql.admit.delete_unsupported_form"
        | "sql.admit.update_unsupported_form"
        | "sql.admit.merge_unsupported_form"
        | "sql.admit.insert_unsupported_form"
        | "sql.admit.create_table_unsupported_form"
        | "UnsupportedCompiledShape"
        | "query.execution.unsupported"
        | "query.execution.recursion_depth_exceeded"
        | "query.execution.unknown_epoch_time_zone" => NotSupported,
        "sql.admit.kill_denied" => PermissionDenied,
        "sql.analyze.internal"
        | "query.execution.missing_resource_group_capture"
        | "query.execution.empty_resource_group_segment"
        | "query.execution.resource_group_parent_has_waiters"
        | "query.execution.resource_group_policy_conflict"
        | "query.execution.invalid_resource_group_context"
        | "query.execution.non_positive_query_priority"
        | "query.execution.invariant"
        | "query.execution.unexpected"
        | "query.execution.control"
        | "query.execution.commit_unknown"
        | "query.execution.date_result_out_of_range" => GenericInternal,
        "query.execution.numeric_out_of_range" => NumericOutOfRange,
        "query.execution.division_by_zero" => DivisionByZero,
        "query.execution.invalid_cast_argument" => InvalidCastArgument,
        "query.execution.invalid_function_argument" => InvalidFunctionArgument,
        "query.execution.invalid_window_frame" => InvalidWindowFrame,
        "query.execution.exceeded_function_memory_limit" => ExceededFunctionMemoryLimit,
        "sql.analyze.too_many_arguments" => TooManyArguments,
        "query.execution.cancelled" => UserCanceled,
        "query.execution.no_matching_resource_group" => QueryRejected,
        "query.execution.invalid_resource_group" => InvalidResourceGroup,
        "query.execution.query_queue_full" => QueryQueueFull,
        "query.execution.deadline_exceeded" => ExceededTimeLimit,
        "query.execution.exceeded_global_memory_limit" => ExceededGlobalMemoryLimit,
        "query.execution.cluster_out_of_memory" => ClusterOutOfMemory,
        "query.execution.exceeded_local_memory_limit" => ExceededLocalMemoryLimit,
        "query.execution.resource_exhausted" | "query.execution.representation" => {
            InsufficientResources
        }
        "query.execution.dependency" => RemoteTaskError,
        _ => return None,
    })
}

fn service_location(error: &QueryServiceError, sql: &str) -> Option<TrinoErrorLocation> {
    let user = error.user_error()?;
    let Some(mut source) = error.trino_statement_source() else {
        return user_location(user, sql);
    };
    let mut location = user_location(user, source.sql())?;
    // Each literal is anchored in the SQL containing that EXECUTE IMMEDIATE.
    // An enclosing named definition has coordinates of its own.
    while let Some((parent, span)) = source.immediate_literal() {
        let anchor = utf16_location(&span.to_user_error_location(parent.sql()), parent.sql())?;
        let first_line = if matches!(user.phase(), ErrorPhase::Lex | ErrorPhase::Parse) {
            // Trino's parser exceptions use the outer line of the literal.
            anchor.line_number == 1
        } else {
            // Analyzed AST locations use the inner line of the reported node.
            location.line_number == 1
        };
        if first_line {
            location.column_number = location.column_number.checked_add(anchor.column_number)?;
        }
        location.line_number = anchor
            .line_number
            .checked_sub(1)?
            .checked_add(location.line_number)?;
        source = parent;
    }
    Some(location)
}

fn user_location(error: &UserError, sql: &str) -> Option<TrinoErrorLocation> {
    utf16_location(error.location()?, sql)
}

fn utf16_location(
    location: &novarocks_user_error::UserErrorLocation,
    sql: &str,
) -> Option<TrinoErrorLocation> {
    let line = usize::try_from(location.line().checked_sub(1)?).ok()?;
    let column = usize::try_from(location.column().checked_sub(1)?).ok()?;
    let text = sql.split('\n').nth(line)?;
    // UserError owns UTF-8 byte columns. A location must identify a real
    // character boundary inside the original SQL, never a guessed EOF point.
    if column >= text.len() || !text.is_char_boundary(column) {
        return None;
    }
    // Trino CLI indexes Java String.substring with this column. Preserve the
    // exact source byte position while projecting it into UTF-16 code units.
    let utf16_column = u32::try_from(text[..column].encode_utf16().count())
        .ok()?
        .checked_add(1)?;
    Some(TrinoErrorLocation {
        line_number: location.line(),
        column_number: utf16_column,
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod effect_projection_tests {
    use super::*;
    #[test]
    fn original_cause_code_location_and_cumulative_effect_share_one_projection() {
        use StatementExternalEffectDisposition::{
            CommitUnknown as X, KnownCommitted as C, KnownUncommitted as U,
        };
        use novarocks_user_error::{RetryClass, UserErrorLocation};
        let source = QueryServiceError::from_user_error(UserError::from_descriptor(
            novarocks_sql_parser::ERROR_CODE_DESCRIPTORS[4],
            "unexpected token",
            Some(UserErrorLocation::new(1, 8, None, None)),
            RetryClass::Never,
        ));
        let sql = "SELECT ?";
        let original = query_error_for_query(
            "original-query",
            TrinoErrorSource::Service {
                error: &source,
                sql,
            },
        );
        assert!(original.error_location.is_some());
        let attached = source.clone().attach_external_effect_disposition(U);
        let error = query_error_for_query_with_effect(
            "original-query",
            TrinoErrorSource::Service {
                error: &attached,
                sql,
            },
            Some(C),
        );
        assert_eq!(
            (
                error.error_code,
                error.error_name,
                error.error_type,
                error.error_location
            ),
            (
                original.error_code,
                original.error_name,
                original.error_type,
                original.error_location
            )
        );
        assert_eq!(
            error
                .message
                .matches(" (external effect disposition=")
                .count(),
            1
        );
        assert!(error.message.contains("KnownCommitted do_not_retry=true"));
        assert_eq!(
            attached.external_effect_disposition(),
            Some(U),
            "projection does not mutate its original source"
        );
        let canceled = query_error_for_query_with_effect(
            "original-query",
            TrinoErrorSource::Cancellation {
                reason: &QueryCancellationReason::ClientCancelRequested,
                message: "original accepted cancellation",
            },
            Some(X),
        );
        assert_eq!(
            (canceled.error_code, canceled.error_name),
            (3, "USER_CANCELED")
        );
        assert!(canceled.message.contains("CommitUnknown do_not_retry=true"));
        let row = query_error_for_query_with_effect(
            "original-query",
            TrinoErrorSource::RowTooLarge {
                message: "original row refusal",
            },
            Some(C),
        );
        assert_eq!(
            (row.error_code, row.error_name),
            (131072, "GENERIC_INSUFFICIENT_RESOURCES")
        );
        assert!(row.message.starts_with("original row refusal"));
        let no_effect = query_error_for_query_with_effect(
            "original-query",
            TrinoErrorSource::Service {
                error: &source,
                sql,
            },
            None,
        );
        assert_eq!(no_effect, original);
    }
}

#[cfg(test)]
mod legacy_interval_map_projection_tests {
    use super::*;
    use novarocks_execution_types::{SafeDetail, failure::FailureFact};
    use novarocks_query::execution_error::ExecutionFailureSite;

    #[test]
    fn legacy_interval_collision_projects_a_typed_trino_refusal() {
        let fact = FailureFact::new(
            FailureClass::Unsupported,
            novarocks_result_render::LEGACY_INTERVAL_MAP_KEY_COLLISION,
        );
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("private render diagnostic"),
            ExecutionFailureSite::Coordinator,
        );
        let execution = QueryExecutionError::from_execution(input.clone());
        let service = QueryServiceError::from_execution_failure(input);
        let sql =
            "SELECT MAP(ARRAY[INTERVAL '0.0001' SECOND, INTERVAL '0.0002' SECOND], ARRAY[1, 2])";
        for source in [
            TrinoErrorSource::Execution {
                error: &execution,
                sql,
            },
            TrinoErrorSource::Service {
                error: &service,
                sql,
            },
        ] {
            let error = query_error(source);
            assert_eq!(
                (error.error_code, error.error_name, error.error_type),
                (13, "NOT_SUPPORTED", "USER_ERROR")
            );
            assert_eq!(
                error.message,
                "Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL"
            );
        }
    }
}

#[cfg(test)]
mod session_property_projection_tests {
    use super::*;
    use novarocks_query::sql::session_admit::SessionAdmitError;

    #[test]
    fn nominal_session_descriptors_select_14_and_44_for_service_and_session_sources() {
        for (kind, descriptor, number, name) in [
            (
                SessionAdmitError::InvalidSessionProperty,
                "sql.admit.invalid_session_property",
                14,
                "INVALID_SESSION_PROPERTY",
            ),
            (
                SessionAdmitError::CatalogNotFound,
                "sql.admit.session_catalog_not_found",
                44,
                "CATALOG_NOT_FOUND",
            ),
        ] {
            // Identical public detail cannot select these different identities.
            let user = kind.without_location("same original safe detail");
            assert_eq!(user.code().as_str(), descriptor);
            let service = QueryServiceError::from_user_error(user);
            let session = StatementSessionError::Service(service.clone());
            for source in [
                TrinoErrorSource::Service {
                    error: &service,
                    sql: "SET SESSION x = 1",
                },
                TrinoErrorSource::Session {
                    error: &session,
                    sql: "SELECT 1",
                },
            ] {
                let error = query_error(source);
                assert_eq!(
                    (error.error_code, error.error_name, error.error_type),
                    (number, name, "USER_ERROR")
                );
                assert_eq!(error.error_location, None);
            }
            assert_eq!(service.user_error().unwrap().code().as_str(), descriptor);
        }
    }
}

#[cfg(test)]
mod add_files_projection_tests {
    use super::*;
    use novarocks_execution_types::{
        SafeDetail,
        failure::{FailureFact, connector_reason::*},
    };
    use novarocks_query::execution_error::ExecutionFailureSite;

    #[test]
    fn add_files_reason_projects_code_type_and_original_detail() {
        let cases = [
            (
                ADD_FILES_DISABLED,
                4,
                "PERMISSION_DENIED",
                "USER_ERROR",
                "add_files procedure is disabled",
            ),
            (
                PROCEDURE_ARGUMENT_INVALID,
                30,
                "INVALID_PROCEDURE_ARGUMENT",
                "USER_ERROR",
                "Required procedure argument 'location' is missing",
            ),
            (
                LOCATION_NOT_FOUND,
                5,
                "NOT_FOUND",
                "USER_ERROR",
                "Location not found: s3://bucket/source",
            ),
            (
                SOURCE_TYPE_MISMATCH,
                58,
                "TYPE_MISMATCH",
                "USER_ERROR",
                "Target 'id' column is 'int' type, but got source 'string' type",
            ),
            (
                NOT_NULL_VIOLATION,
                16,
                "CONSTRAINT_VIOLATION",
                "USER_ERROR",
                "NULL value not allowed for NOT NULL column: id",
            ),
            (
                ICEBERG_COMMIT_ERROR,
                0x0504_000c,
                "ICEBERG_COMMIT_ERROR",
                "EXTERNAL",
                "Failed to add files: File already exists: s3://bucket/source",
            ),
            (
                ICEBERG_COMMIT_STATE_UNKNOWN,
                0x0504_000c,
                "ICEBERG_COMMIT_ERROR",
                "EXTERNAL",
                "Failed to add files: publication response lost",
            ),
            (
                COMMIT_TRANSACTION_CONFLICT,
                17,
                "TRANSACTION_CONFLICT",
                "USER_ERROR",
                "Failed to add files: catalog rejected the current base",
            ),
        ];
        use novarocks_connector_types::{
            LakePublicationDisposition, LakePublicationFamily, LakePublicationMarkerHeader,
            LakePublicationNextAction, LakePublicationStatementTag, LakePublicationTarget,
            LakePublicationTerminal,
        };
        for (reason, code, name, ty, expected_message) in cases {
            let publication = match reason {
                ICEBERG_COMMIT_STATE_UNKNOWN => Some((
                    LakePublicationDisposition::CommitUnknown,
                    LakePublicationNextAction::InspectPublishedState,
                )),
                ICEBERG_COMMIT_ERROR | COMMIT_TRANSACTION_CONFLICT => Some((
                    LakePublicationDisposition::KnownUncommitted,
                    LakePublicationNextAction::RetryStatement,
                )),
                _ => None,
            };
            let class = if publication.is_some() {
                FailureClass::Dependency
            } else {
                FailureClass::Data
            };
            let input = ExecutionFailureInput::new(
                FailureFact::new(class, reason),
                SafeDetail::truncating(expected_message),
                ExecutionFailureSite::Coordinator,
            );
            let mut error = QueryServiceError::from_execution_failure(input);
            if let Some((disposition, next_action)) = publication {
                error = error.attach_publication_terminal(LakePublicationTerminal::new(
                    LakePublicationMarkerHeader::new(
                        novarocks_connector_types::testkit::lake_publication_id(),
                        LakePublicationFamily::DataMutation,
                    ),
                    LakePublicationTarget::try_new(
                        "ice".to_string(),
                        "db".to_string(),
                        Some("t".to_string()),
                        Some("main".to_string()),
                    )
                    .unwrap(),
                    disposition,
                    next_action,
                    Some(LakePublicationStatementTag::try_new("add_files".to_string()).unwrap()),
                ));
            }
            let projected = query_error(TrinoErrorSource::Service {
                error: &error,
                sql: "",
            });
            assert_eq!(
                (
                    projected.error_code,
                    projected.error_name,
                    projected.error_type
                ),
                (code, name, ty)
            );
            if reason == ICEBERG_COMMIT_STATE_UNKNOWN {
                assert!(
                    projected.message.contains(expected_message),
                    "{}",
                    projected.message
                );
            } else {
                assert_eq!(projected.message, expected_message);
            }
        }
    }

    #[test]
    fn executor_thread_spawn_refusal_projects_insufficient_resources() {
        let fact = QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact();
        assert_eq!(fact.reason().code(), 182);
        let input = ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("create dispatcher executor thread"),
            ExecutionFailureSite::Coordinator,
        );
        let execution = novarocks_query::api::QueryExecutionError::from_execution(input.clone());
        assert_eq!(execution.kind(), QueryExecutionErrorKind::Rejected);
        let service = QueryServiceError::from_execution_failure(input);
        for source in [
            TrinoErrorSource::Execution {
                error: &execution,
                sql: "",
            },
            TrinoErrorSource::Service {
                error: &service,
                sql: "",
            },
        ] {
            let error = query_error(source);
            assert_eq!(error.error_code, 131072);
            assert_eq!(error.error_name, "GENERIC_INSUFFICIENT_RESOURCES");
            assert_eq!(error.error_type, "INSUFFICIENT_RESOURCES");
        }
    }

    #[test]
    fn add_files_reason_preserves_the_original_resource_class() {
        let input = ExecutionFailureInput::new(
            FailureFact::new(FailureClass::Resource, ICEBERG_COMMIT_ERROR),
            SafeDetail::truncating("original resource refusal"),
            ExecutionFailureSite::Coordinator,
        );
        let error = QueryServiceError::from_execution_failure(input);
        let projected = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "",
        });
        assert_eq!(projected.error_name, "GENERIC_INSUFFICIENT_RESOURCES");
        assert_eq!(projected.error_type, "INSUFFICIENT_RESOURCES");
    }
}
