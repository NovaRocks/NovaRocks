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

use super::*;
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact},
};
use novarocks_query::execution_error::{EXECUTION_ERROR_CODE_DESCRIPTORS, ExecutionFailureSite};
use novarocks_user_error::{
    ErrorCodeDescriptor, ErrorCodeId, ErrorCodeStatus, ErrorPhase, RetryClass, UserErrorLocation,
};

// Independent wire oracle from Trino StandardErrorCode and IcebergErrorCode.
const TRINO_ERROR_CODES: &[(&str, i32, &str)] = &[
    ("GENERIC_USER_ERROR", 0, "USER_ERROR"),
    ("SYNTAX_ERROR", 1, "USER_ERROR"),
    ("ABANDONED_QUERY", 2, "USER_ERROR"),
    ("USER_CANCELED", 3, "USER_ERROR"),
    ("PERMISSION_DENIED", 4, "USER_ERROR"),
    ("NOT_FOUND", 5, "USER_ERROR"),
    ("FUNCTION_NOT_FOUND", 6, "USER_ERROR"),
    ("INVALID_FUNCTION_ARGUMENT", 7, "USER_ERROR"),
    ("DIVISION_BY_ZERO", 8, "USER_ERROR"),
    ("INVALID_CAST_ARGUMENT", 9, "USER_ERROR"),
    ("OPERATOR_NOT_FOUND", 10, "USER_ERROR"),
    ("INVALID_VIEW", 11, "USER_ERROR"),
    ("ALREADY_EXISTS", 12, "USER_ERROR"),
    ("NOT_SUPPORTED", 13, "USER_ERROR"),
    ("INVALID_SESSION_PROPERTY", 14, "USER_ERROR"),
    ("INVALID_WINDOW_FRAME", 15, "USER_ERROR"),
    ("NUMERIC_VALUE_OUT_OF_RANGE", 19, "USER_ERROR"),
    ("SUBQUERY_MULTIPLE_ROWS", 28, "USER_ERROR"),
    ("PROCEDURE_NOT_FOUND", 29, "USER_ERROR"),
    ("INVALID_PROCEDURE_ARGUMENT", 30, "USER_ERROR"),
    ("QUERY_REJECTED", 31, "USER_ERROR"),
    ("AMBIGUOUS_FUNCTION_CALL", 32, "USER_ERROR"),
    ("QUERY_TEXT_TOO_LARGE", 35, "USER_ERROR"),
    ("UNSUPPORTED_SUBQUERY", 36, "USER_ERROR"),
    ("EXCEEDED_FUNCTION_MEMORY_LIMIT", 37, "USER_ERROR"),
    ("ADMINISTRATIVELY_KILLED", 38, "USER_ERROR"),
    ("INVALID_ANALYZE_PROPERTY", 42, "USER_ERROR"),
    ("INVALID_CATALOG_PROPERTY", 124, "USER_ERROR"),
    ("INVALID_DEFAULT_COLUMN_VALUE", 137, "USER_ERROR"),
    ("INVALID_GRACE_PERIOD", 138, "USER_ERROR"),
    ("INVALID_SCHEMA_PROPERTY", 33, "USER_ERROR"),
    ("SCHEMA_NOT_EMPTY", 34, "USER_ERROR"),
    ("INVALID_TABLE_PROPERTY", 18, "USER_ERROR"),
    ("NOT_IN_TRANSACTION", 21, "USER_ERROR"),
    ("INVALID_MATERIALIZED_VIEW_PROPERTY", 95, "USER_ERROR"),
    ("INVALID_BRANCH_PROPERTY", 136, "USER_ERROR"),
    ("TYPE_NOT_FOUND", 43, "USER_ERROR"),
    ("CATALOG_NOT_FOUND", 44, "USER_ERROR"),
    ("SCHEMA_NOT_FOUND", 45, "USER_ERROR"),
    ("TABLE_NOT_FOUND", 46, "USER_ERROR"),
    ("TABLE_ALREADY_EXISTS", 50, "USER_ERROR"),
    ("SCHEMA_ALREADY_EXISTS", 49, "USER_ERROR"),
    ("COLUMN_NOT_FOUND", 47, "USER_ERROR"),
    ("DUPLICATE_NAMED_QUERY", 53, "USER_ERROR"),
    ("DUPLICATE_COLUMN_NAME", 54, "USER_ERROR"),
    ("MISSING_COLUMN_NAME", 55, "USER_ERROR"),
    ("MISSING_CATALOG_NAME", 56, "USER_ERROR"),
    ("MISSING_SCHEMA_NAME", 57, "USER_ERROR"),
    ("TYPE_MISMATCH", 58, "USER_ERROR"),
    ("INVALID_LITERAL", 59, "USER_ERROR"),
    ("MISMATCHED_COLUMN_ALIASES", 61, "USER_ERROR"),
    ("MISSING_COLUMN_ALIASES", 88, "USER_ERROR"),
    ("AMBIGUOUS_NAME", 62, "USER_ERROR"),
    ("FUNCTION_NOT_AGGREGATE", 72, "USER_ERROR"),
    ("EXPRESSION_NOT_SCALAR", 74, "USER_ERROR"),
    ("EXPRESSION_NOT_IN_DISTINCT", 69, "USER_ERROR"),
    ("NESTED_AGGREGATION", 67, "USER_ERROR"),
    ("NESTED_WINDOW", 68, "USER_ERROR"),
    ("NULL_TREATMENT_NOT_ALLOWED", 83, "USER_ERROR"),
    ("INVALID_ROW_FILTER", 84, "USER_ERROR"),
    ("INVALID_COLUMN_MASK", 85, "USER_ERROR"),
    ("EXPRESSION_NOT_AGGREGATE", 73, "USER_ERROR"),
    ("MISSING_ORDER_BY", 65, "USER_ERROR"),
    ("MISSING_OVER", 66, "USER_ERROR"),
    ("INVALID_ORDER_BY", 91, "USER_ERROR"),
    ("INVALID_TABLE_FUNCTION_INVOCATION", 121, "USER_ERROR"),
    ("INVALID_WINDOW_REFERENCE", 93, "USER_ERROR"),
    ("TOO_MANY_GROUPING_SETS", 70, "USER_ERROR"),
    ("INVALID_PARTITION_BY", 94, "USER_ERROR"),
    ("EXPRESSION_NOT_CONSTANT", 75, "USER_ERROR"),
    ("INVALID_ARGUMENTS", 76, "USER_ERROR"),
    ("TOO_MANY_ARGUMENTS", 77, "USER_ERROR"),
    ("DUPLICATE_PROPERTY", 79, "USER_ERROR"),
    ("INVALID_PARAMETER_USAGE", 80, "USER_ERROR"),
    ("VIEW_IS_STALE", 81, "USER_ERROR"),
    ("VIEW_IS_RECURSIVE", 82, "USER_ERROR"),
    ("DUPLICATE_WINDOW_NAME", 92, "USER_ERROR"),
    ("INVALID_LABEL", 96, "USER_ERROR"),
    ("INVALID_PROCESSING_MODE", 97, "USER_ERROR"),
    ("INVALID_NAVIGATION_NESTING", 98, "USER_ERROR"),
    ("INVALID_ROW_PATTERN", 99, "USER_ERROR"),
    ("NESTED_ROW_PATTERN_RECOGNITION", 100, "USER_ERROR"),
    ("TABLE_HAS_NO_COLUMNS", 101, "USER_ERROR"),
    ("INVALID_RANGE", 102, "USER_ERROR"),
    ("INVALID_PATTERN_RECOGNITION_FUNCTION", 103, "USER_ERROR"),
    ("TABLE_REDIRECTION_ERROR", 104, "USER_ERROR"),
    ("MISSING_ARGUMENT", 111, "USER_ERROR"),
    ("DUPLICATE_PARAMETER_NAME", 112, "USER_ERROR"),
    ("DUPLICATE_COLUMN_OR_PATH_NAME", 127, "USER_ERROR"),
    ("MISSING_PATH_NAME", 128, "USER_ERROR"),
    ("INVALID_PLAN", 129, "USER_ERROR"),
    ("INVALID_COLUMN_REFERENCE", 63, "USER_ERROR"),
    ("INVALID_PATH", 113, "USER_ERROR"),
    ("MERGE_TARGET_ROW_MULTIPLE_MATCHES", 119, "USER_ERROR"),
    ("INVALID_COPARTITIONING", 120, "USER_ERROR"),
    ("DUPLICATE_RANGE_VARIABLE", 122, "USER_ERROR"),
    ("ICEBERG_INVALID_METADATA", 0x0504_0001, "EXTERNAL"),
    ("ICEBERG_FILESYSTEM_ERROR", 0x0504_0008, "EXTERNAL"),
    ("ICEBERG_COMMIT_ERROR", 0x0504_000C, "EXTERNAL"),
    ("GENERIC_INTERNAL_ERROR", 65536, "INTERNAL_ERROR"),
    ("PAGE_TRANSPORT_ERROR", 65539, "INTERNAL_ERROR"),
    ("PAGE_TRANSPORT_TIMEOUT", 65540, "INTERNAL_ERROR"),
    ("NO_NODES_AVAILABLE", 65541, "INTERNAL_ERROR"),
    ("REMOTE_TASK_ERROR", 65542, "INTERNAL_ERROR"),
    ("SERVER_SHUTTING_DOWN", 65545, "INTERNAL_ERROR"),
    ("FUNCTION_IMPLEMENTATION_MISSING", 65546, "INTERNAL_ERROR"),
    ("SERVER_STARTING_UP", 65548, "INTERNAL_ERROR"),
    ("PROCEDURE_CALL_FAILED", 65551, "INTERNAL_ERROR"),
    ("OPTIMIZER_TIMEOUT", 65556, "INTERNAL_ERROR"),
    ("REMOTE_HOST_GONE", 65558, "INTERNAL_ERROR"),
    ("CATALOG_NOT_AVAILABLE", 65565, "INTERNAL_ERROR"),
    (
        "GENERIC_INSUFFICIENT_RESOURCES",
        131072,
        "INSUFFICIENT_RESOURCES",
    ),
    ("INVALID_RESOURCE_GROUP", 65561, "INTERNAL_ERROR"),
    ("QUERY_QUEUE_FULL", 131074, "INSUFFICIENT_RESOURCES"),
    ("EXCEEDED_TIME_LIMIT", 131075, "INSUFFICIENT_RESOURCES"),
    (
        "EXCEEDED_GLOBAL_MEMORY_LIMIT",
        131073,
        "INSUFFICIENT_RESOURCES",
    ),
    ("CLUSTER_OUT_OF_MEMORY", 131076, "INSUFFICIENT_RESOURCES"),
    (
        "EXCEEDED_LOCAL_MEMORY_LIMIT",
        131079,
        "INSUFFICIENT_RESOURCES",
    ),
];
fn assert_wire(error: &TrinoQueryError, name: &str) {
    let (_, number, kind) = TRINO_ERROR_CODES
        .iter()
        .find(|(candidate, _, _)| *candidate == name)
        .unwrap_or_else(|| panic!("{name} is missing from the Trino error code oracle"));
    assert_eq!(
        (error.error_name, error.error_code, error.error_type),
        (name, *number, *kind)
    );
}

#[test]
fn malformed_show_reports_the_unexpected_token_at_the_trino_boundary() {
    let sql = "SHOW TABLES FROM )";
    let parse = novarocks_sql_parser::parser::parse_statement(sql).unwrap_err();
    let user = parse.to_user_error(sql);
    assert_eq!(user.code().as_str(), "sql.parse.unexpected_token");
    let service = QueryServiceError::from_user_error(user);
    let wire = query_error(TrinoErrorSource::Service {
        error: &service,
        sql,
    });
    assert_wire(&wire, "SYNTAX_ERROR");
    assert_eq!(
        wire.error_location,
        Some(TrinoErrorLocation {
            line_number: 1,
            column_number: 18,
        })
    );
}

#[test]
fn query_text_too_large_has_the_frozen_trino_identity_without_text_classification() {
    let error = query_error(TrinoErrorSource::QueryTextTooLarge {
        message: "opaque admission fact",
    });
    assert_wire(&error, "QUERY_TEXT_TOO_LARGE");
    let wire = serde_json::to_value(&error).unwrap();
    assert_eq!(wire["errorCode"], 35);
    assert_eq!(wire["errorName"], "QUERY_TEXT_TOO_LARGE");
    assert_eq!(wire["errorType"], "USER_ERROR");
    assert_eq!(wire["message"], "opaque admission fact");
    assert!(error.error_location.is_none());
    assert!(error.sql_state.is_none());
    assert!(error.failure_info.is_none());
}

fn expected_descriptor_name(code: &str) -> &'static str {
    match code {
        "sql.lex.unexpected_character"
        | "sql.lex.unterminated_string"
        | "sql.lex.unterminated_quoted_identifier"
        | "sql.lex.unterminated_comment"
        | "sql.parse.unexpected_token"
        | "sql.validate.invalid_structure" => "SYNTAX_ERROR",
        "sql.validate.duplicate_cte_name" => "DUPLICATE_NAMED_QUERY",
        "sql.validate.duplicate_window_name" => "DUPLICATE_WINDOW_NAME",
        "sql.validate.invalid_window_frame_bounds" => "INVALID_WINDOW_FRAME",
        "sql.analyze.unknown_catalog"
        | "sql.analyze.table_reference_catalog_not_found"
        | "sql.admit.show_catalog_not_found"
        | "sql.admit.use_catalog_not_found" => "CATALOG_NOT_FOUND",
        "sql.analyze.unknown_schema"
        | "sql.analyze.table_reference_schema_not_found"
        | "sql.admit.show_schema_not_found" => "SCHEMA_NOT_FOUND",
        "sql.analyze.table_redirection" => "TABLE_REDIRECTION_ERROR",
        "sql.analyze.unknown_table"
        | "sql.analyze.table_reference_not_found"
        | "sql.admit.show_table_not_found" => "TABLE_NOT_FOUND",
        "sql.admit.use_schema_not_found" => "NOT_FOUND",
        "sql.admit.show_missing_catalog"
        | "sql.admit.mv_rename_missing_catalog"
        | "sql.admit.use_missing_catalog" => "MISSING_CATALOG_NAME",
        "sql.admit.show_missing_schema" | "sql.admit.mv_rename_missing_schema" => {
            "MISSING_SCHEMA_NAME"
        }
        "sql.admit.show_name_too_long" => "SYNTAX_ERROR",
        "sql.admit.kill_query_arguments" => "INVALID_ARGUMENTS",
        "sql.admit.kill_query_argument_type" => "TYPE_MISMATCH",
        "sql.admit.kill_query_invalid_argument" => "INVALID_PROCEDURE_ARGUMENT",
        "sql.admit.kill_query_target_not_found" => "NOT_FOUND",
        "sql.admit.kill_query_target_not_running" => "NOT_SUPPORTED",
        "sql.admit.kill_query_permission_denied" => "PERMISSION_DENIED",
        "sql.admit.table_already_exists" => "TABLE_ALREADY_EXISTS",
        "sql.admit.materialized_view_target" => "GENERIC_USER_ERROR",
        "sql.admit.schema_already_exists" => "SCHEMA_ALREADY_EXISTS",
        "sql.analyze.unknown_column" => "COLUMN_NOT_FOUND",
        "sql.analyze.ambiguous_name" => "AMBIGUOUS_NAME",
        "sql.analyze.permission_denied" => "PERMISSION_DENIED",
        "sql.analyze.unknown_function" => "FUNCTION_NOT_FOUND",
        "sql.analyze.operator_not_found" => "OPERATOR_NOT_FOUND",
        "sql.analyze.ambiguous_function_call" => "AMBIGUOUS_FUNCTION_CALL",
        "sql.analyze.missing_column_name" => "MISSING_COLUMN_NAME",
        "sql.analyze.duplicate_column_name" => "DUPLICATE_COLUMN_NAME",
        "sql.analyze.missing_column_aliases" => "MISSING_COLUMN_ALIASES",
        "sql.analyze.mismatched_column_aliases" => "MISMATCHED_COLUMN_ALIASES",
        "sql.analyze.invalid_view" => "INVALID_VIEW",
        "sql.analyze.view_is_stale" => "VIEW_IS_STALE",
        "sql.analyze.invalid_grace_period" => "INVALID_GRACE_PERIOD",
        "sql.analyze.view_is_recursive" => "VIEW_IS_RECURSIVE",
        "sql.analyze.type_mismatch" => "TYPE_MISMATCH",
        "sql.admit.prepared_statement_not_found" => "NOT_FOUND",
        "sql.admit.expression_not_constant" => "EXPRESSION_NOT_CONSTANT",
        "sql.admit.invalid_parameter_usage" => "INVALID_PARAMETER_USAGE",
        "sql.analyze.function_not_aggregate" => "FUNCTION_NOT_AGGREGATE",
        "sql.analyze.invalid_row_filter" => "INVALID_ROW_FILTER",
        "sql.analyze.invalid_column_mask" => "INVALID_COLUMN_MASK",
        "sql.analyze.expression_not_scalar" => "EXPRESSION_NOT_SCALAR",
        "sql.analyze.expression_not_in_distinct" => "EXPRESSION_NOT_IN_DISTINCT",
        "sql.analyze.nested_window" => "NESTED_WINDOW",
        "sql.analyze.invalid_range" => "INVALID_RANGE",
        "sql.analyze.invalid_row_pattern" => "INVALID_ROW_PATTERN",
        "sql.analyze.invalid_pattern_recognition_function" => {
            "INVALID_PATTERN_RECOGNITION_FUNCTION"
        }
        "sql.analyze.invalid_processing_mode" => "INVALID_PROCESSING_MODE",
        "sql.analyze.nested_aggregation" => "NESTED_AGGREGATION",
        "sql.analyze.invalid_navigation_nesting" => "INVALID_NAVIGATION_NESTING",
        "sql.analyze.invalid_label" => "INVALID_LABEL",
        "sql.analyze.nested_row_pattern_recognition" => "NESTED_ROW_PATTERN_RECOGNITION",
        "sql.analyze.table_has_no_columns" => "TABLE_HAS_NO_COLUMNS",
        "sql.analyze.null_treatment_not_allowed" => "NULL_TREATMENT_NOT_ALLOWED",
        "sql.analyze.expression_not_aggregate" => "EXPRESSION_NOT_AGGREGATE",
        "sql.analyze.missing_order_by" => "MISSING_ORDER_BY",
        "sql.analyze.missing_over" => "MISSING_OVER",
        "sql.analyze.invalid_order_by" => "INVALID_ORDER_BY",
        "sql.analyze.invalid_window_reference" => "INVALID_WINDOW_REFERENCE",
        "sql.analyze.too_many_grouping_sets" => "TOO_MANY_GROUPING_SETS",
        "sql.analyze.invalid_partition_by" => "INVALID_PARTITION_BY",
        "sql.analyze.invalid_window_frame" => "INVALID_WINDOW_FRAME",
        "sql.admit.unknown_type" | "sql.analyze.unknown_type" => "TYPE_NOT_FOUND",
        "sql.analyze.invalid_literal" => "INVALID_LITERAL",
        "sql.analyze.json_path_syntax" => "SYNTAX_ERROR",
        "sql.analyze.invalid_json_path" => "INVALID_PATH",
        "sql.analyze.duplicate_parameter_name" => "DUPLICATE_PARAMETER_NAME",
        "sql.analyze.duplicate_column_or_path_name" => "DUPLICATE_COLUMN_OR_PATH_NAME",
        "sql.analyze.missing_path_name" => "MISSING_PATH_NAME",
        "sql.analyze.invalid_plan" => "INVALID_PLAN",
        "sql.analyze.invalid_column_reference" => "INVALID_COLUMN_REFERENCE",
        "sql.analyze.unsupported_subquery" => "UNSUPPORTED_SUBQUERY",
        "sql.analyze.numeric_out_of_range" => "NUMERIC_VALUE_OUT_OF_RANGE",
        "sql.analyze.invalid_argument" | "query.execution.invalid_arguments" => "INVALID_ARGUMENTS",
        "sql.analyze.invalid_type_argument" => "INVALID_FUNCTION_ARGUMENT",
        "sql.analyze.invalid_function_argument" => "INVALID_FUNCTION_ARGUMENT",
        "sql.analyze.invalid_copartitioning" => "INVALID_COPARTITIONING",
        "sql.analyze.invalid_table_function_invocation" => "INVALID_TABLE_FUNCTION_INVOCATION",
        "sql.analyze.duplicate_range_variable" => "DUPLICATE_RANGE_VARIABLE",
        "sql.analyze.missing_schema_name" => "MISSING_SCHEMA_NAME",
        "sql.analyze.missing_argument" => "MISSING_ARGUMENT",
        "sql.analyze.expression_not_constant" => "EXPRESSION_NOT_CONSTANT",
        "sql.analyze.invalid_analyze_property" => "INVALID_ANALYZE_PROPERTY",
        "sql.admit.invalid_catalog_property" => "INVALID_CATALOG_PROPERTY",
        "sql.admit.invalid_default_column_value" => "INVALID_DEFAULT_COLUMN_VALUE",
        "sql.admit.invalid_schema_property" => "INVALID_SCHEMA_PROPERTY",
        "sql.admit.invalid_table_property" => "INVALID_TABLE_PROPERTY",
        "sql.admit.invalid_materialized_view_property" => "INVALID_MATERIALIZED_VIEW_PROPERTY",
        "sql.admit.invalid_analyze_property" => "INVALID_ANALYZE_PROPERTY",
        "sql.admit.invalid_branch_property" => "INVALID_BRANCH_PROPERTY",
        "sql.admit.invalid_table_procedure_arguments" => "INVALID_ARGUMENTS",
        "sql.admit.table_procedure_not_found" | "sql.admit.procedure_not_found" => {
            "PROCEDURE_NOT_FOUND"
        }
        "sql.admit.procedure_call_failed" => "PROCEDURE_CALL_FAILED",
        "sql.admit.invalid_table_procedure_argument" => "INVALID_PROCEDURE_ARGUMENT",
        "sql.admit.duplicate_table_procedure_argument" => "DUPLICATE_PROPERTY",
        "sql.analyze.too_many_arguments" => "TOO_MANY_ARGUMENTS",
        "sql.analyze.function_implementation_missing" => "FUNCTION_IMPLEMENTATION_MISSING",
        "sql.analyze.invalid_query_shape" | "query.execution.invalid_data" => "GENERIC_USER_ERROR",
        "query.execution.merge_target_row_multiple_matches"
        | "query.execution.update_target_row_multiple_matches" => {
            "MERGE_TARGET_ROW_MULTIPLE_MATCHES"
        }
        "sql.admit.not_in_transaction" => "NOT_IN_TRANSACTION",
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
        | "query.execution.unknown_epoch_time_zone" => "NOT_SUPPORTED",
        "sql.admit.invalid_session_property" => "INVALID_SESSION_PROPERTY",
        "sql.admit.session_catalog_not_found" => "CATALOG_NOT_FOUND",
        "sql.admit.kill_denied" => "PERMISSION_DENIED",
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
        | "query.execution.date_result_out_of_range" => "GENERIC_INTERNAL_ERROR",
        "query.execution.numeric_out_of_range" => "NUMERIC_VALUE_OUT_OF_RANGE",
        "query.execution.division_by_zero" => "DIVISION_BY_ZERO",
        "query.execution.invalid_cast_argument" => "INVALID_CAST_ARGUMENT",
        "query.execution.subquery_multiple_rows" => "SUBQUERY_MULTIPLE_ROWS",
        "query.execution.invalid_function_argument" => "INVALID_FUNCTION_ARGUMENT",
        "query.execution.invalid_window_frame" => "INVALID_WINDOW_FRAME",
        "query.execution.exceeded_function_memory_limit" => "EXCEEDED_FUNCTION_MEMORY_LIMIT",
        "query.execution.cancelled" => "USER_CANCELED",
        "query.execution.no_matching_resource_group" => "QUERY_REJECTED",
        "query.execution.invalid_resource_group" => "INVALID_RESOURCE_GROUP",
        "query.execution.query_queue_full" => "QUERY_QUEUE_FULL",
        "query.execution.deadline_exceeded" => "EXCEEDED_TIME_LIMIT",
        "query.execution.exceeded_global_memory_limit" => "EXCEEDED_GLOBAL_MEMORY_LIMIT",
        "query.execution.cluster_out_of_memory" => "CLUSTER_OUT_OF_MEMORY",
        "query.execution.exceeded_local_memory_limit" => "EXCEEDED_LOCAL_MEMORY_LIMIT",
        "query.execution.resource_exhausted" | "query.execution.representation" => {
            "GENERIC_INSUFFICIENT_RESOURCES"
        }
        "query.execution.dependency" => "REMOTE_TASK_ERROR",
        _ => {
            panic!("new descriptor {code} requires an explicit Trino mapping and expected contract")
        }
    }
}

#[test]
fn column_and_view_analysis_errors_preserve_their_trino_wire_identity() {
    use novarocks_sql::analyze_error::AnalyzeError;
    use novarocks_sql_parser::Span;

    let sql = "SELECT 1";
    let span = Span::new(0, 6);
    let detail = "arbitrary domain detail";
    for (analysis, name) in [
        (
            AnalyzeError::missing_column_name(detail, span),
            "MISSING_COLUMN_NAME",
        ),
        (
            AnalyzeError::duplicate_column_name(detail, span),
            "DUPLICATE_COLUMN_NAME",
        ),
        (
            AnalyzeError::mismatched_column_aliases(detail, span),
            "MISMATCHED_COLUMN_ALIASES",
        ),
        (AnalyzeError::invalid_view(detail, span), "INVALID_VIEW"),
        (AnalyzeError::view_is_stale(detail, span), "VIEW_IS_STALE"),
        (
            AnalyzeError::view_is_recursive(detail, span),
            "VIEW_IS_RECURSIVE",
        ),
        (
            AnalyzeError::too_many_arguments(detail, span),
            "TOO_MANY_ARGUMENTS",
        ),
    ] {
        let service = QueryServiceError::from_user_error(analysis.to_user_error(Some(sql)));
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql,
        });
        assert_wire(&wire, name);
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["errorName"], name);
        assert_eq!(json["errorCode"], wire.error_code);
        assert_eq!(json["errorType"], "USER_ERROR");
        assert_eq!(
            json["errorLocation"],
            serde_json::json!({"lineNumber": 1, "columnNumber": 1})
        );
        assert_eq!(
            wire.message,
            format!("[{}] {detail} at line 1 column 1", analysis.code())
        );
    }
}

#[test]
fn negative_materialized_view_grace_period_keeps_the_trino_wire_identity() {
    use novarocks_query::sql::{parse_single_statement, trino_admission::admit_trino_statement};

    let sql = "CREATE MATERIALIZED VIEW mv GRACE PERIOD INTERVAL -'1' SECOND AS SELECT 1 AS a";
    let error = admit_trino_statement(sql, parse_single_statement(sql).unwrap()).unwrap_err();
    let wire = query_error(TrinoErrorSource::Service { error: &error, sql });

    assert_wire(&wire, "INVALID_GRACE_PERIOD");
    assert!(wire.message.contains("Grace period cannot be negative"));
    let json = serde_json::to_value(&wire).unwrap();
    assert_eq!(json["errorName"], "INVALID_GRACE_PERIOD");
    assert_eq!(json["errorCode"], 138);
    assert_eq!(json["errorType"], "USER_ERROR");
}

#[test]
fn aggregate_filter_errors_keep_trino_codes() {
    for (source, expected) in [
        (
            "sql.analyze.function_not_aggregate",
            (72, "FUNCTION_NOT_AGGREGATE", "USER_ERROR"),
        ),
        (
            "sql.analyze.expression_not_scalar",
            (74, "EXPRESSION_NOT_SCALAR", "USER_ERROR"),
        ),
    ] {
        assert_eq!(user_code(source).unwrap().fields(), expected);
    }
}

#[test]
fn every_registered_user_descriptor_has_an_explicit_trino_mapping() {
    let descriptors = [
        novarocks_sql_parser::ERROR_CODE_DESCRIPTORS,
        novarocks_sql::analyze_error::ERROR_CODE_DESCRIPTORS,
        novarocks_query::sql::session_admit::SESSION_ERROR_CODE_DESCRIPTORS,
        novarocks_query::sql::trino_admission::TRINO_STATEMENT_ERROR_CODE_DESCRIPTORS,
        novarocks_query::sql::property_admit::DDL_PROPERTY_ERROR_CODE_DESCRIPTORS,
        novarocks_query::sql::table_procedure::TABLE_PROCEDURE_ERROR_CODE_DESCRIPTORS,
        novarocks_query::sql::dml_admission::DML_ADMISSION_ERROR_CODE_DESCRIPTORS,
        EXECUTION_ERROR_CODE_DESCRIPTORS,
    ];
    let mut seen = std::collections::BTreeSet::new();
    for descriptor in descriptors.into_iter().flatten() {
        assert!(
            seen.insert(descriptor.code.as_str()),
            "duplicate descriptor {}",
            descriptor.code
        );
        let user = UserError::from_descriptor(
            *descriptor,
            "original domain detail",
            None,
            RetryClass::Never,
        );
        let service = QueryServiceError::from_user_error(user);
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "SELECT 1",
        });
        assert!(
            user_code(descriptor.code.as_str()).is_some(),
            "unmapped {}",
            descriptor.code
        );
        assert_wire(&wire, expected_descriptor_name(descriptor.code.as_str()));
        // Trino standard row-match and object errors retain their public
        // messages without a NovaRocks descriptor prefix.
        let expected = match descriptor.code.as_str() {
            "query.execution.merge_target_row_multiple_matches" => {
                "One MERGE target table row matched more than one source row".to_owned()
            }
            "query.execution.update_target_row_multiple_matches" => {
                "One UPDATE target table row matched more than one source row".to_owned()
            }
            "sql.admit.procedure_not_found"
            | "sql.admit.use_missing_catalog"
            | "sql.admit.use_catalog_not_found"
            | "sql.admit.use_schema_not_found"
            | "sql.analyze.table_reference_catalog_not_found"
            | "sql.analyze.table_reference_schema_not_found"
            | "sql.analyze.table_reference_not_found" => "original domain detail".to_owned(),
            _ => format!("[{}] original domain detail", descriptor.code),
        };
        assert_eq!(wire.message, expected);
    }
}

#[test]
fn client_type_unsupported_has_a_frozen_admission_mapping() {
    // Construct through P05's real author; the same descriptor is also covered
    // by the session registry iteration above after wave integration.
    let error = QueryServiceError::from_user_error(
        novarocks_query::sql::session_admit::client_type_unsupported_error(
            "column c is unsupported",
        ),
    );
    assert_wire(
        &query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "SELECT c",
        }),
        "NOT_SUPPORTED",
    );
}

#[test]
fn service_kinds_are_typed_and_do_not_inspect_catalog_words() {
    use QueryServiceErrorKind::*;
    for (kind, expected) in [
        (Parse, "SYNTAX_ERROR"),
        (BadDatabase, "SCHEMA_NOT_FOUND"),
        (Unsupported, "NOT_SUPPORTED"),
        (PermissionDenied, "PERMISSION_DENIED"),
        (NoSuchSession, "NOT_FOUND"),
        (Interrupted, "USER_CANCELED"),
        (Timeout, "EXCEEDED_TIME_LIMIT"),
        (InvalidValue, "GENERIC_USER_ERROR"),
        (Unavailable, "SERVER_STARTING_UP"),
        (CoordinatorDraining, "SERVER_SHUTTING_DOWN"),
        (Internal, "GENERIC_INTERNAL_ERROR"),
    ] {
        let error = QueryServiceError::new(kind, "Catalog missing; syntax unsupported timeout");
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "USE missing.s",
        });
        assert_wire(&wire, expected);
        assert_eq!(wire.message, error.message());
    }
    // No current QueryServiceErrorKind separately identifies a missing catalog.
    // The adapter must preserve the originating generic kind in that case.
}

#[test]
fn unknown_user_identity_is_internal_even_when_message_looks_supported() {
    let error = QueryServiceError::from_user_error(UserError::from_descriptor(
        ErrorCodeDescriptor {
            code: ErrorCodeId::new("sql.analyze.future_code"),
            phase: ErrorPhase::Analyze,
            status: ErrorCodeStatus::Active,
        },
        "unknown table: permission denied",
        None,
        RetryClass::Never,
    ));
    assert_wire(
        &query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "SELECT 1",
        }),
        "GENERIC_INTERNAL_ERROR",
    );
}

#[test]
fn cancellations_preserve_the_original_requester_category() {
    use QueryCancellationReason::*;
    let requester_session = novarocks_query::session_control::ClientSessionKey::new(7).unwrap();
    for (reason, expected) in [
        (ExecutionCancellationRequested, "USER_CANCELED"),
        (ClientCancelRequested, "USER_CANCELED"),
        (ClientDisconnected, "ABANDONED_QUERY"),
        (ExecutionOwnerDropped, "GENERIC_INTERNAL_ERROR"),
        (
            ExplicitKill { requester_session },
            "ADMINISTRATIVELY_KILLED",
        ),
        (
            ExplicitKillConnection { requester_session },
            "ADMINISTRATIVELY_KILLED",
        ),
        (DeadlineExceeded { timeout_ms: 10 }, "EXCEEDED_TIME_LIMIT"),
        (
            PlanningTimeExceeded {
                limit: novarocks_query_admission::PlanningTimeLimit::new(
                    std::time::Duration::from_millis(1),
                    "1.00ms",
                ),
            },
            "EXCEEDED_TIME_LIMIT",
        ),
        (
            CoordinatorDrainDeadlineExceeded { timeout_ms: 10 },
            "EXCEEDED_TIME_LIMIT",
        ),
        (ServerShutdown, "SERVER_SHUTTING_DOWN"),
    ] {
        assert_wire(
            &query_error(TrinoErrorSource::Cancellation {
                reason: &reason,
                message: "original cancellation detail",
            }),
            expected,
        );
        assert_wire(
            &query_error(TrinoErrorSource::OriginalCancellation(reason)),
            expected,
        );
    }
}

#[test]
fn optimizer_timeout_publishes_its_complete_text_with_the_effect() {
    use novarocks_failure_types::{
        FailureProjection, SharedFailureCause, sql_reason::OPTIMIZER_TIMEOUT,
    };

    #[derive(Debug)]
    struct Timeout(String);
    impl std::fmt::Display for Timeout {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }
    impl std::error::Error for Timeout {}
    impl FailureProjection for Timeout {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(FailureClass::Unexpected, OPTIMIZER_TIMEOUT)
        }
    }

    // Longer than the 512 bytes that an ordinary failure detail keeps.
    let text = format!(
        "The optimizer exhausted the time limit of 180000 ms: Top rules: {{\n\t\t{}: 9 ms}}",
        "R".repeat(600)
    );
    let service =
        QueryServiceError::from_failure_cause(SharedFailureCause::new(Timeout(text.clone())));
    let wire = |error| {
        query_error(TrinoErrorSource::Service {
            error,
            sql: "SELECT 1",
        })
    };
    let error = wire(&service);
    assert_wire(&error, "OPTIMIZER_TIMEOUT");
    assert_eq!(error.message, text);

    let committed =
        wire(&service.clone().attach_external_effect_disposition(
            StatementExternalEffectDisposition::KnownCommitted,
        ));
    assert_wire(&committed, "OPTIMIZER_TIMEOUT");
    assert!(committed.message.starts_with(&text));
    assert!(committed.message.contains("do_not_retry=true"));
}

#[test]
fn original_deadline_projects_its_typed_detail_and_effect() {
    use QueryCancellationReason::{CoordinatorDrainDeadlineExceeded, DeadlineExceeded};
    let deadline = query_error_for_query_with_effect(
        "original-query",
        TrinoErrorSource::OriginalCancellation(DeadlineExceeded { timeout_ms: 1_000 }),
        Some(StatementExternalEffectDisposition::KnownCommitted),
    );
    assert_wire(&deadline, "EXCEEDED_TIME_LIMIT");
    assert_eq!(
        deadline.message,
        "[query.execution.deadline_exceeded] query timed out after 1000 ms (external effect disposition=KnownCommitted do_not_retry=true; do not retry statement)"
    );
    for timeout_ms in [0, 500] {
        let drain = query_error(TrinoErrorSource::OriginalCancellation(
            CoordinatorDrainDeadlineExceeded { timeout_ms },
        ));
        assert_wire(&drain, "EXCEEDED_TIME_LIMIT");
        assert_eq!(
            drain.message,
            "[query.execution.deadline_exceeded] COORDINATOR_DRAIN_DEADLINE_EXCEEDED: coordinator drain deadline exceeded"
        );
    }
}

fn execution(reason: QueryFailureReason) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating("original execution detail"),
        ExecutionFailureSite::Coordinator,
    ))
}
#[test]
fn hive_buffer_limit_keeps_the_original_public_byte_counts() {
    use novarocks_failure_types::FailureProjection;
    let source =
        novarocks_connector_types::ConnectorError::hive_split_buffering_limit(1048577, 1048576);
    let detail = source.public_failure_detail().unwrap();
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        source.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    ));
    let projected = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "SELECT * FROM shop.sales.items",
    });
    assert_eq!(projected.error_code, 0x0100_0026);
    assert_eq!(projected.error_name, "HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT");
    assert_eq!(projected.error_type, "USER_ERROR");
    assert_eq!(projected.message, detail);
}

#[test]
fn open_iceberg_partition_limit_projects_the_typed_counts() {
    use novarocks_failure_types::{
        FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
        connector_reason::ICEBERG_TOO_MANY_OPEN_PARTITIONS,
    };
    let fact = FailureFact::new(FailureClass::Resource, ICEBERG_TOO_MANY_OPEN_PARTITIONS)
        .with_resource(ResourceFacts {
            request_scope: Some(ResourceScope::Request),
            constraint_scope: Some(ResourceScope::Operator),
            dimension: ResourceDimension::Items,
            requested: Some(4),
            required_growth: Some(1),
            limit: Some(3),
            live: Some(3),
            committed: None,
        });
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("diagnostic detail irrelevant to Trino presentation"),
        ExecutionFailureSite::Coordinator,
    ));
    let projected = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "INSERT INTO t VALUES (1)",
    });
    assert_eq!(projected.error_code, 0x0504_0002);
    assert_eq!(projected.error_name, "ICEBERG_TOO_MANY_OPEN_PARTITIONS");
    assert_eq!(projected.error_type, "USER_ERROR");
    assert_eq!(
        projected.message,
        "Exceeded limit of 3 open writers for partitions: 4"
    );
}

#[test]
fn iceberg_maintenance_errors_project_original_typed_details() {
    use novarocks_failure_types::SharedFailureCause;

    #[derive(Debug)]
    struct Origin(FailureFact, &'static str);

    impl std::fmt::Display for Origin {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.1)
        }
    }

    impl std::error::Error for Origin {}

    impl FailureProjection for Origin {
        fn failure_fact(&self) -> FailureFact {
            self.0
        }
    }

    let sql = "ALTER TABLE ns.t EXECUTE expire_snapshots";
    for (class, reason, name, detail) in [
        (
            FailureClass::Data,
            ICEBERG_INVALID_METADATA,
            "ICEBERG_INVALID_METADATA",
            "Manifest file does not exist: s3://warehouse/snap.avro",
        ),
        (
            FailureClass::Dependency,
            ICEBERG_FILESYSTEM_ERROR,
            "ICEBERG_FILESYSTEM_ERROR",
            "Failed removing orphan files for table: ns.t",
        ),
        (
            FailureClass::Dependency,
            ICEBERG_COMMIT_ERROR,
            "ICEBERG_COMMIT_ERROR",
            "Failed to commit during expire_snapshots: the catalog rejected the commit",
        ),
    ] {
        let fact = FailureFact::new(class, reason);
        let error =
            QueryServiceError::from_failure_cause(SharedFailureCause::new(Origin(fact, detail)));
        let service = query_error(TrinoErrorSource::Service { error: &error, sql });
        assert_wire(&service, name);
        assert_eq!(service.message, detail);

        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating(detail),
            ExecutionFailureSite::Coordinator,
        ));
        let execution = query_error(TrinoErrorSource::Execution { error: &error, sql });
        assert_eq!(execution, service);

        let control = ExecutionFailureInput::new(
            FailureFact::stop_observation(reason),
            SafeDetail::truncating(detail),
            ExecutionFailureSite::Coordinator,
        );
        assert_ne!(execution_code(&control).fields().1, name);
    }
}

#[test]
fn iceberg_commit_error_retains_the_original_unknown_effect() {
    let detail = "Failed to commit during optimize_manifests: [CommitUnknown] the catalog did not confirm the commit";
    let error = QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
        FailureFact::new(FailureClass::Dependency, ICEBERG_COMMIT_ERROR),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    ))
    .attach_external_effect_disposition(StatementExternalEffectDisposition::CommitUnknown);
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "ALTER TABLE ns.t EXECUTE optimize_manifests",
    });
    assert_wire(&wire, "ICEBERG_COMMIT_ERROR");
    assert!(wire.message.starts_with(detail));
    assert!(
        wire.message
            .contains("external effect disposition=CommitUnknown")
    );
    assert!(wire.message.contains("do_not_retry=true"));
}

#[test]
fn execution_facts_retain_their_class_before_dependency_refinement() {
    for (reason, expected) in [
        (QueryFailureReason::BackendLost, "REMOTE_HOST_GONE"),
        (QueryFailureReason::ObservationLost, "REMOTE_HOST_GONE"),
        (
            QueryFailureReason::TransportDeadline,
            "PAGE_TRANSPORT_TIMEOUT",
        ),
        (QueryFailureReason::TransportRefused, "PAGE_TRANSPORT_ERROR"),
        (
            QueryFailureReason::TransportCapacity,
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (QueryFailureReason::TaskAbandoned, "GENERIC_INTERNAL_ERROR"),
        (QueryFailureReason::Cancelled, "USER_CANCELED"),
        (QueryFailureReason::DeadlineExceeded, "EXCEEDED_TIME_LIMIT"),
        (QueryFailureReason::CommitUnknown, "GENERIC_INTERNAL_ERROR"),
    ] {
        let error = execution(reason);
        let from_execution = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "INSERT INTO t SELECT 1",
        });
        assert_wire(&from_execution, expected);
        assert!(from_execution.message.starts_with('['));
        let service =
            QueryServiceError::from_execution_failure(error.execution_failure().unwrap().clone());
        assert_eq!(
            query_error(TrinoErrorSource::Service {
                error: &service,
                sql: "INSERT INTO t SELECT 1"
            }),
            from_execution
        );
    }
    let error = execution(QueryFailureReason::CommitUnknown);
    let wire = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "INSERT INTO t SELECT 1",
    });
    assert_eq!(
        wire.message,
        "[query.execution.commit_unknown] original execution detail"
    );
}

#[test]
fn catalog_placement_refusal_preserves_the_typed_reason_and_detail() {
    let detail = "Fragment 2 requires 2 backends. Required catalogs: [\"beta\"]";
    let input = ExecutionFailureInput::new(
        QueryFailureReason::NoNodesAvailable.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    );
    let error = QueryExecutionError::from_execution(input.clone());
    let service = QueryServiceError::from_execution_failure(input);
    for source in [
        TrinoErrorSource::Execution {
            error: &error,
            sql: "",
        },
        TrinoErrorSource::Service {
            error: &service,
            sql: "",
        },
    ] {
        let projected = query_error(source);
        assert_wire(&projected, "NO_NODES_AVAILABLE");
        assert_eq!(projected.message, detail);
    }
}

#[test]
fn insufficient_workers_keep_their_message_unlike_other_resource_failures() {
    let workers = "Insufficient active worker nodes. Waited 5.00m for at least 1 workers, but only 0 workers are active";
    let capacity = "the transport has no capacity";
    for (reason, detail, message) in [
        (QueryFailureReason::InsufficientWorkers, workers, workers),
        (
            QueryFailureReason::TransportCapacity,
            capacity,
            "[query.execution.resource_exhausted] the transport has no capacity",
        ),
    ] {
        let input = ExecutionFailureInput::new(
            reason.failure_fact(),
            SafeDetail::truncating(detail),
            ExecutionFailureSite::Coordinator,
        );
        let error = QueryExecutionError::from_execution(input.clone());
        let service = QueryServiceError::from_execution_failure(input);
        for source in [
            TrinoErrorSource::Execution {
                error: &error,
                sql: "",
            },
            TrinoErrorSource::Service {
                error: &service,
                sql: "",
            },
        ] {
            let projected = query_error(source);
            assert_wire(&projected, "GENERIC_INSUFFICIENT_RESOURCES");
            assert_eq!(projected.message, message);
        }
    }
}

#[test]
fn local_catalog_unavailability_has_a_distinct_standard_trino_code() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        TaskFailurePhase, TaskIdentity, descriptor::CATALOG_NOT_AVAILABLE_REASON,
    };
    let execution = QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let detail = "no static catalog is installed for lake";
    let input = ExecutionFailureInput::new(
        FailureFact::new(FailureClass::Dependency, CATALOG_NOT_AVAILABLE_REASON),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Task {
            identity: task,
            phase: TaskFailurePhase::Preparation,
        },
    );
    let error = QueryExecutionError::from_execution(input.clone());
    let service = QueryServiceError::from_execution_failure(input);
    for source in [
        TrinoErrorSource::Execution {
            error: &error,
            sql: "",
        },
        TrinoErrorSource::Service {
            error: &service,
            sql: "",
        },
    ] {
        let wire = query_error(source);
        assert_wire(&wire, "CATALOG_NOT_AVAILABLE");
        assert_eq!(wire.message, detail);
    }
}

#[test]
fn dependency_refinements_do_not_change_foreign_classes() {
    let reason = QueryFailureReason::BackendLost.failure_fact().reason();
    for (class, expected) in [
        (FailureClass::Unsupported, "NOT_SUPPORTED"),
        (FailureClass::Data, "GENERIC_USER_ERROR"),
        (FailureClass::Resource, "GENERIC_INSUFFICIENT_RESOURCES"),
        (
            FailureClass::Representation,
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (FailureClass::Invariant, "GENERIC_INTERNAL_ERROR"),
        (FailureClass::Unexpected, "GENERIC_INTERNAL_ERROR"),
        (FailureClass::Control, "GENERIC_INTERNAL_ERROR"),
        (FailureClass::Dependency, "REMOTE_HOST_GONE"),
    ] {
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            FailureFact::new(class, reason),
            SafeDetail::truncating("detail"),
            ExecutionFailureSite::Coordinator,
        ));
        assert_wire(
            &query_error(TrinoErrorSource::Execution {
                error: &error,
                sql: "SELECT 1",
            }),
            expected,
        );
    }
}

#[test]
fn already_exists_requires_the_original_connector_data_fact() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;

    for (class, producer, reason, message, expected) in [
        (
            FailureClass::Data,
            domain::CONNECTOR,
            6002,
            "opaque",
            "ALREADY_EXISTS",
        ),
        (
            FailureClass::Data,
            domain::QUERY,
            6002,
            "AlreadyExists",
            "GENERIC_USER_ERROR",
        ),
        (
            FailureClass::Data,
            domain::CONNECTOR,
            6000,
            "AlreadyExists",
            "GENERIC_USER_ERROR",
        ),
        (
            FailureClass::Dependency,
            domain::CONNECTOR,
            6002,
            "AlreadyExists",
            "REMOTE_TASK_ERROR",
        ),
        (
            FailureClass::Unexpected,
            domain::CONNECTOR,
            6002,
            "AlreadyExists",
            "GENERIC_INTERNAL_ERROR",
        ),
    ] {
        let input = ExecutionFailureInput::new(
            FailureFact::new(
                class,
                FailureReason::new(producer, NonZeroU16::new(reason).unwrap()),
            ),
            SafeDetail::truncating(message),
            ExecutionFailureSite::Coordinator,
        );
        let execution = QueryExecutionError::from_execution(input.clone());
        let wire = query_error(TrinoErrorSource::Execution {
            error: &execution,
            sql: "CREATE TABLE t(k INT)",
        });
        assert_wire(&wire, expected);
        let service = QueryServiceError::from_execution_failure(input.clone());
        assert_eq!(
            query_error(TrinoErrorSource::Service {
                error: &service,
                sql: "CREATE TABLE t(k INT)"
            }),
            wire
        );
        assert_eq!(service.execution_failure(), Some(&input));
    }
}

#[test]
fn integer_data_reasons_survive_execution_and_service_projection() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;

    // Stable function facts, independently paired with the Trino oracle.
    for (reason, expected) in [(41, "NUMERIC_VALUE_OUT_OF_RANGE"), (43, "DIVISION_BY_ZERO")] {
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::KERNEL, NonZeroU16::new(reason).unwrap()),
            ),
            SafeDetail::truncating("unrelated safe detail"),
            ExecutionFailureSite::Coordinator,
        ));
        let wire = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "SELECT 1 / 0",
        });
        assert_wire(&wire, expected);
        let service =
            QueryServiceError::from_execution_failure(error.execution_failure().unwrap().clone());
        assert_eq!(
            wire,
            query_error(TrinoErrorSource::Service {
                error: &service,
                sql: "SELECT 1 / 0"
            })
        );
    }
}

#[test]
fn invalid_cast_argument_keeps_the_original_fact_at_both_client_exits() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;
    // Independent stable kernel identity and pinned StandardErrorCode oracle.
    let reason = FailureReason::new(domain::KERNEL, NonZeroU16::new(44).unwrap());
    let fact = FailureFact::new(FailureClass::Data, reason);
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("unrelated numeric overflow"),
        ExecutionFailureSite::Coordinator,
    ));
    let original = error.execution_failure().unwrap();
    assert_eq!(original.fact(), fact);
    let wire = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "SELECT CAST('bad' AS INTEGER)",
    });
    assert_wire(&wire, "INVALID_CAST_ARGUMENT");
    let service = QueryServiceError::from_execution_failure(original.clone());
    assert_eq!(
        wire,
        query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "SELECT CAST('bad' AS INTEGER)"
        })
    );
}

#[test]
fn invalid_cast_words_do_not_reclassify_other_facts() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;
    let kernel = |code| FailureReason::new(domain::KERNEL, NonZeroU16::new(code).unwrap());
    for (class, reason, expected) in [
        (
            FailureClass::Representation,
            kernel(44),
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (
            FailureClass::Invariant,
            kernel(44),
            "GENERIC_INTERNAL_ERROR",
        ),
        (FailureClass::Control, kernel(44), "GENERIC_INTERNAL_ERROR"),
        (
            FailureClass::Resource,
            kernel(44),
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (FailureClass::Unsupported, kernel(44), "NOT_SUPPORTED"),
        (
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(44).unwrap()),
            "GENERIC_USER_ERROR",
        ),
        (FailureClass::Data, kernel(40), "GENERIC_USER_ERROR"),
        (FailureClass::Data, kernel(41), "NUMERIC_VALUE_OUT_OF_RANGE"),
        (FailureClass::Data, kernel(43), "DIVISION_BY_ZERO"),
    ] {
        let fact = FailureFact::new(class, reason);
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("invalid cast argument"),
            ExecutionFailureSite::Coordinator,
        ));
        assert_eq!(error.execution_failure().unwrap().fact(), fact);
        let wire = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "SELECT CAST('bad' AS INTEGER)",
        });
        assert_wire(&wire, expected);
    }
}

#[test]
fn invalid_function_argument_keeps_the_original_fact_at_both_client_exits() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;
    // Independent stable kernel identity and pinned StandardErrorCode oracle.
    let reason = FailureReason::new(domain::KERNEL, NonZeroU16::new(45).unwrap());
    let fact = FailureFact::new(FailureClass::Data, reason);
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("unrelated numeric overflow"),
        ExecutionFailureSite::Coordinator,
    ));
    let original = error.execution_failure().unwrap();
    assert_eq!(original.fact(), fact);
    let wire = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "SELECT CAST(ARRAY['invalid raw JSON'] AS ARRAY(JSON))",
    });
    assert_wire(&wire, "INVALID_FUNCTION_ARGUMENT");
    let service = QueryServiceError::from_execution_failure(original.clone());
    assert_eq!(
        wire,
        query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "SELECT CAST(ARRAY['invalid raw JSON'] AS ARRAY(JSON))"
        })
    );
}

#[test]
fn temporal_row_errors_keep_their_data_fact_at_both_client_exits() {
    use novarocks_failure_types::kernel_reason::{NUMERIC_OUT_OF_RANGE, UNKNOWN_EPOCH_TIME_ZONE};

    for (reason, expected) in [
        (NUMERIC_OUT_OF_RANGE, "NUMERIC_VALUE_OUT_OF_RANGE"),
        (UNKNOWN_EPOCH_TIME_ZONE, "NOT_SUPPORTED"),
    ] {
        let fact = FailureFact::new(FailureClass::Data, reason);
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("temporal value failure"),
            ExecutionFailureSite::Coordinator,
        ));
        let original = error.execution_failure().unwrap();
        assert_eq!(original.fact(), fact);
        let wire = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "SELECT 1",
        });
        assert_wire(&wire, expected);
        let service = QueryServiceError::from_execution_failure(original.clone());
        assert_eq!(
            wire,
            query_error(TrinoErrorSource::Service {
                error: &service,
                sql: "SELECT 1",
            }),
        );
    }
}

#[test]
fn invalid_function_words_do_not_reclassify_other_facts() {
    use novarocks_execution_types::failure::{FailureReason, domain};
    use std::num::NonZeroU16;
    let kernel = |code| FailureReason::new(domain::KERNEL, NonZeroU16::new(code).unwrap());
    for (class, reason, expected) in [
        (
            FailureClass::Representation,
            kernel(45),
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (
            FailureClass::Invariant,
            kernel(45),
            "GENERIC_INTERNAL_ERROR",
        ),
        (FailureClass::Control, kernel(45), "GENERIC_INTERNAL_ERROR"),
        (
            FailureClass::Resource,
            kernel(45),
            "GENERIC_INSUFFICIENT_RESOURCES",
        ),
        (FailureClass::Unsupported, kernel(45), "NOT_SUPPORTED"),
        (
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(45).unwrap()),
            "GENERIC_USER_ERROR",
        ),
        (FailureClass::Data, kernel(40), "GENERIC_USER_ERROR"),
        (FailureClass::Data, kernel(41), "NUMERIC_VALUE_OUT_OF_RANGE"),
        (FailureClass::Data, kernel(43), "DIVISION_BY_ZERO"),
        (FailureClass::Data, kernel(44), "INVALID_CAST_ARGUMENT"),
        (FailureClass::Dependency, kernel(45), "REMOTE_TASK_ERROR"),
        (
            FailureClass::Unexpected,
            kernel(45),
            "GENERIC_INTERNAL_ERROR",
        ),
    ] {
        let fact = FailureFact::new(class, reason);
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            SafeDetail::truncating("invalid function argument"),
            ExecutionFailureSite::Coordinator,
        ));
        assert_eq!(error.execution_failure().unwrap().fact(), fact);
        let wire = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "SELECT CAST(ARRAY['invalid raw JSON'] AS ARRAY(JSON))",
        });
        assert_wire(&wire, expected);
    }
}

#[test]
fn application_execution_errors_are_mapped_without_text_classification() {
    use QueryExecutionErrorKind::*;
    for (kind, expected) in [
        (InvalidRequest, "GENERIC_USER_ERROR"),
        (Rejected, "GENERIC_INSUFFICIENT_RESOURCES"),
        (Cancelled, "USER_CANCELED"),
        (DeadlineExceeded, "EXCEEDED_TIME_LIMIT"),
        (Failed, "GENERIC_INTERNAL_ERROR"),
    ] {
        let error = QueryExecutionError::new(kind, "permission denied timeout");
        assert_wire(
            &query_error(TrinoErrorSource::Execution {
                error: &error,
                sql: "SELECT 1",
            }),
            expected,
        );
    }
}

fn located(line: u32, column: u32) -> QueryServiceError {
    QueryServiceError::from_user_error(UserError::from_descriptor(
        novarocks_sql_parser::ERROR_CODE_DESCRIPTORS[4],
        "unexpected token",
        Some(UserErrorLocation::new(line, column, None, None)),
        RetryClass::Never,
    ))
}
#[test]
fn namespace_errors_match_trino_484() {
    use novarocks_query::sql::trino_admission::UseAdmitError;
    use novarocks_sql::analyze_error::AnalyzeErrorKind;
    use novarocks_sql_parser::Span;

    let unqualified_use = "\n  USE sales";
    for (sql, error, code, name, message, position) in [
        (
            "USE lake.missing",
            UseAdmitError::schema_not_found("lake", "missing"),
            5,
            "NOT_FOUND",
            "Schema does not exist: lake.missing",
            None,
        ),
        (
            "USE missing_cat.sales",
            UseAdmitError::catalog_not_found("missing_cat"),
            44,
            "CATALOG_NOT_FOUND",
            "Catalog 'missing_cat' not found",
            None,
        ),
        (
            unqualified_use,
            UseAdmitError::missing_catalog_name(unqualified_use, Span::new(3, 12)),
            56,
            "MISSING_CATALOG_NAME",
            "line 2:3: Catalog must be specified when session catalog is not set",
            Some(TrinoErrorLocation {
                line_number: 2,
                column_number: 3,
            }),
        ),
    ] {
        let wire = query_error(TrinoErrorSource::Service { error: &error, sql });
        assert_eq!(
            (wire.error_code, wire.error_name, wire.error_type),
            (code, name, "USER_ERROR")
        );
        assert_eq!(wire.message, message);
        assert_eq!(wire.error_location, position);
    }

    for (name, kind, code, wire_name, message) in [
        (
            "missing_cat.sales.t",
            AnalyzeErrorKind::TableReferenceCatalogNotFound,
            44,
            "CATALOG_NOT_FOUND",
            "Catalog 'missing_cat' not found",
        ),
        (
            "lake.missing.t",
            AnalyzeErrorKind::TableReferenceSchemaNotFound,
            45,
            "SCHEMA_NOT_FOUND",
            "Schema 'missing' does not exist",
        ),
        (
            "lake.sales.absent",
            AnalyzeErrorKind::TableReferenceNotFound,
            46,
            "TABLE_NOT_FOUND",
            "Table 'lake.sales.absent' does not exist",
        ),
    ] {
        let sql = format!("SELECT * FROM {name}");
        let span = Span::new(14, sql.len());
        let error = QueryServiceError::from_user_error(UserError::from_descriptor(
            kind.descriptor(),
            message,
            Some(span.to_user_error_location(&sql)),
            RetryClass::Never,
        ));
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: &sql,
        });
        assert_eq!(
            (wire.error_code, wire.error_name, wire.error_type),
            (code, wire_name, "USER_ERROR")
        );
        assert_eq!(wire.message, format!("line 1:15: {message}"));
        assert_eq!(
            wire.error_location,
            Some(TrinoErrorLocation {
                line_number: 1,
                column_number: 15
            })
        );
    }

    let error = QueryServiceError::new(QueryServiceErrorKind::BadDatabase, "original failure");
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "SHOW TABLES",
    });
    assert_eq!((wire.error_name, wire.error_code), ("SCHEMA_NOT_FOUND", 45));
    assert_eq!(wire.message, "original failure");
}

#[test]
fn location_requires_a_positive_real_utf8_boundary_in_the_original_sql() {
    let sql = "SELECT 1;\nSELECT 名";
    let error = located(2, 8);
    let wire = query_error(TrinoErrorSource::Service { error: &error, sql });
    assert_eq!(
        wire.error_location,
        Some(TrinoErrorLocation {
            line_number: 2,
            column_number: 8
        })
    );
    let json = serde_json::to_value(&wire).unwrap();
    assert_eq!(
        json["errorLocation"],
        serde_json::json!({"lineNumber": 2, "columnNumber": 8})
    );
    assert!(json["sqlState"].is_null());
    assert!(json["failureInfo"].is_null());
    for (line, column) in [(0, 1), (1, 0), (3, 1), (1, 50), (2, 9), (2, 11)] {
        let error = located(line, column);
        let wire = query_error(TrinoErrorSource::Service { error: &error, sql });
        assert_eq!(wire.error_location, None, "{line}:{column}");
        assert!(
            serde_json::to_value(wire)
                .unwrap()
                .get("errorLocation")
                .is_none()
        );
    }
    let error = QueryServiceError::new(QueryServiceErrorKind::Parse, "line 2 column 8");
    assert_eq!(
        query_error(TrinoErrorSource::Service { error: &error, sql }).error_location,
        None
    );
}

#[test]
fn prepared_diagnostics_project_their_original_named_immediate_and_using_sources() {
    use novarocks_query::{
        session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
        sql::{parse_single_statement, trino_admission::admit_trino_statement_request},
    };
    use std::sync::Arc;

    // The protocol retains NovaRocks' UTF-16 indexing. The captured Trino
    // reference's ANTLR offsets differ by one for each supplementary scalar.
    let template = "SELECT '😀',\n  '😀', missing";
    let snapshot = PreparedStatementSnapshot::new(vec![(
        "p".into(),
        PreparedStatementDefinition::new(Arc::from(template)),
    )])
    .unwrap();
    let named = "EXECUTE p";
    let immediate = "-- 中文😀\nEXECUTE IMMEDIATE 'SELECT ''😀'', missing'";
    for (request, expected) in [
        (
            named,
            TrinoErrorLocation {
                line_number: 2,
                column_number: 9,
            },
        ),
        (
            immediate,
            TrinoErrorLocation {
                line_number: 2,
                column_number: 33,
            },
        ),
    ] {
        let admitted = admit_trino_statement_request(
            Arc::from(request),
            parse_single_statement(request).unwrap(),
            &snapshot,
        )
        .unwrap();
        let sql = admitted.source.sql();
        let start = sql.find("missing").unwrap();
        let span = novarocks_sql_parser::Span::new(start, start + "missing".len());
        let user =
            novarocks_sql::analyze_error::AnalyzeError::unknown_column("Unknown column", span)
                .to_user_error(Some(sql));
        let service =
            QueryServiceError::from_user_error(user).with_trino_statement_source(admitted.source);
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: request,
        });
        assert_wire(&wire, "COLUMN_NOT_FOUND");
        assert_eq!(wire.error_location, Some(expected), "{request}");
    }

    for (request, expected) in [
        (
            "EXECUTE IMMEDIATE 'SELECT ''😀'',\n)'",
            TrinoErrorLocation {
                line_number: 2,
                column_number: 20,
            },
        ),
        (
            "-- line 1\nEXECUTE IMMEDIATE 'SELECT ''😀'',\n)'",
            TrinoErrorLocation {
                line_number: 3,
                column_number: 1,
            },
        ),
    ] {
        let service = admit_trino_statement_request(
            Arc::from(request),
            parse_single_statement(request).unwrap(),
            &snapshot,
        )
        .unwrap_err();
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: request,
        });
        assert_wire(&wire, "SYNTAX_ERROR");
        assert_eq!(wire.error_location, Some(expected), "{request}");
    }

    let request = "-- 🧭\nEXECUTE IMMEDIATE 'SELECT ?, ?'\nUSING '😀', missing";
    let service = admit_trino_statement_request(
        Arc::from(request),
        parse_single_statement(request).unwrap(),
        &snapshot,
    )
    .unwrap_err();
    let wire = query_error(TrinoErrorSource::Service {
        error: &service,
        sql: request,
    });
    assert_wire(&wire, "EXPRESSION_NOT_CONSTANT");
    assert_eq!(
        wire.error_location,
        Some(TrinoErrorLocation {
            line_number: 3,
            column_number: 13,
        })
    );
}

#[test]
fn validation_projects_literal_locations_in_their_enclosing_sql() {
    use novarocks_query::{
        session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
        sql::{parse_single_statement, trino_admission::admit_trino_statement_request},
    };
    use std::sync::Arc;

    let snapshot = PreparedStatementSnapshot::new(vec![(
        "p".into(),
        PreparedStatementDefinition::new(Arc::from(
            "\nEXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'SELECT ?'",
        )),
    )])
    .unwrap();
    for (request, code, line_number, column_number) in [
        (
            "EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'SELECT )'",
            "SYNTAX_ERROR",
            1,
            51,
        ),
        (
            "EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'SELECT ?' USING bad",
            "EXPRESSION_NOT_CONSTANT",
            1,
            60,
        ),
        // The literal starts at column 43 on line 2 of the named definition.
        ("EXECUTE p", "INVALID_PARAMETER_USAGE", 2, 44),
        // The decoded inner statement starts at column 44. The outer literal
        // adds its own column (19) when both anchors are on the first line.
        (
            "EXECUTE IMMEDIATE 'EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE ''SELECT ?'''",
            "INVALID_PARAMETER_USAGE",
            1,
            63,
        ),
    ] {
        let error = admit_trino_statement_request(
            Arc::from(request),
            parse_single_statement(request).unwrap(),
            &snapshot,
        )
        .unwrap_err();
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: request,
        });
        assert_wire(&wire, code);
        assert_eq!(
            wire.error_location,
            Some(TrinoErrorLocation {
                line_number,
                column_number
            }),
            "{request}"
        );
    }
}

#[test]
fn analyzed_using_locations_follow_the_sql_containing_the_argument() {
    use novarocks_query::{
        session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
        sql::{
            parse_single_statement,
            trino_admission::{TrinoStatementSource, admit_trino_statement_request},
        },
    };
    use std::sync::Arc;

    let snapshot = PreparedStatementSnapshot::new(vec![(
        "p".into(),
        PreparedStatementDefinition::new(Arc::from("INSERT INTO t VALUES (?)")),
    )])
    .unwrap();
    for (request, column_number) in [
        ("-- request\nEXECUTE p USING 1 + TRUE", 17),
        (
            "-- request\nEXECUTE IMMEDIATE 'SELECT ?' USING 1 + TRUE",
            36,
        ),
        (
            "EXECUTE IMMEDIATE\n'EXPLAIN (TYPE VALIDATE) EXECUTE p USING 1 + TRUE'",
            42,
        ),
        // The inner literal's quotes are decoded in the SQL owning USING.
        (
            "EXECUTE IMMEDIATE\n'EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE ''SELECT ?'' USING 1 + TRUE'",
            61,
        ),
    ] {
        let admitted = admit_trino_statement_request(
            Arc::from(request),
            parse_single_statement(request).unwrap(),
            &snapshot,
        )
        .unwrap();
        let parameters = admitted.parameters.unwrap();
        let sql = parameters.argument_sql().unwrap();
        let argument = parameters.argument_at(parameters.positions()[0]).unwrap();
        let user = novarocks_sql::analyze_error::AnalyzeError::type_mismatch(
            "Invalid argument type",
            argument.span(),
        )
        .to_user_error(Some(sql));
        // The compiler supplies the expression's SQL before the session
        // attaches the effective statement and its enclosing sources.
        let error = QueryServiceError::from_user_error(user)
            .with_trino_statement_source(TrinoStatementSource::request(sql.clone()))
            .with_trino_statement_source(admitted.source);
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: request,
        });
        assert_wire(&wire, "TYPE_MISMATCH");
        assert_eq!(
            wire.error_location,
            Some(TrinoErrorLocation {
                line_number: 2,
                column_number,
            }),
            "{request}"
        );
    }
}

#[test]
fn location_columns_are_java_utf16_indices_at_the_same_original_character() {
    // The byte-column source contract is different from Java substring's
    // indexing. Multiple Chinese/non-BMP characters also expose CLI OOB risk.
    for (sql, line, byte_column, utf16_column) in [
        ("SELECT '中中中中中', missing", 1, 27, 17),
        ("SELECT '😀😀😀', missing", 1, 24, 18),
        ("-- 中文😀 comment\n  SELECT '中😀中', );;", 2, 24, 18),
    ] {
        let error = located(line, byte_column);
        let wire = query_error(TrinoErrorSource::Service { error: &error, sql });
        assert_eq!(
            wire.error_location,
            Some(TrinoErrorLocation {
                line_number: line,
                column_number: utf16_column,
            }),
            "{sql}"
        );
        let text = sql.split('\n').nth((line - 1) as usize).unwrap();
        assert!(utf16_column - 1 < text.encode_utf16().count() as u32);
        let byte_prefix = &text[..(byte_column - 1) as usize];
        assert_eq!(byte_prefix.encode_utf16().count() as u32, utf16_column - 1);
    }
    for (sql, byte_column) in [("SELECT 名", 9), ("SELECT 😀", 10), ("SELECT 名", 11)] {
        assert_eq!(
            query_error(TrinoErrorSource::Service {
                error: &located(1, byte_column),
                sql
            })
            .error_location,
            None,
            "invalid UTF-8 boundary and EOF remain absent"
        );
    }
}

#[test]
fn session_and_adapter_sources_have_their_own_typed_projection() {
    let error = StatementSessionError::InvalidSessionProperty {
        name: "unknown".into(),
        detail: "not registered".into(),
    };
    assert_wire(
        &query_error(TrinoErrorSource::Session {
            error: &error,
            sql: "SELECT 1",
        }),
        "INVALID_SESSION_PROPERTY",
    );
    let error = StatementSessionError::TimeZoneNotSupported {
        zone: "wrong".into(),
    };
    assert_wire(
        &query_error(TrinoErrorSource::Session {
            error: &error,
            sql: "SELECT 1",
        }),
        "NOT_SUPPORTED",
    );
    let error = StatementSessionError::Service(QueryServiceError::new(
        QueryServiceErrorKind::BadDatabase,
        "missing schema",
    ));
    assert_wire(
        &query_error(TrinoErrorSource::Session {
            error: &error,
            sql: "USE s",
        }),
        "SCHEMA_NOT_FOUND",
    );
    assert_wire(
        &query_error(TrinoErrorSource::Unsupported {
            message: "transaction unsupported",
        }),
        "NOT_SUPPORTED",
    );
    assert_wire(
        &query_error(TrinoErrorSource::RowTooLarge {
            message: "row exceeds page budget",
        }),
        "GENERIC_INSUFFICIENT_RESOURCES",
    );
    assert_wire(
        &query_error(TrinoErrorSource::CoordinatorDraining),
        "SERVER_SHUTTING_DOWN",
    );
}

#[test]
fn bounded_messages_keep_typed_codes_locations_and_stable_prefixes() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    let descriptor = ErrorCodeDescriptor {
        code: ErrorCodeId::new("query.execution.commit_unknown"),
        phase: ErrorPhase::Execution,
        status: ErrorCodeStatus::Active,
    };
    let original = QueryServiceError::from_user_error(UserError::from_descriptor(
        descriptor,
        format!("{}終", "\u{0000}\"\\😀".repeat(MAX_MESSAGE_JSON_BYTES)),
        Some(UserErrorLocation::new(1, 1, None, None)),
        RetryClass::Never,
    ));
    let projected = query_error(TrinoErrorSource::Service {
        error: &original,
        sql: "INSERT INTO t SELECT 1",
    });
    assert_wire(&projected, "GENERIC_INTERNAL_ERROR");
    assert!(
        projected
            .message
            .starts_with("[query.execution.commit_unknown] ")
    );
    assert!(original.message().starts_with(&projected.message));
    assert!(projected.message.len() < original.message().len());
    assert!(serde_json::to_string(&projected.message).unwrap().len() <= MAX_MESSAGE_JSON_BYTES);
    assert_eq!(
        projected.error_location,
        Some(TrinoErrorLocation {
            line_number: 1,
            column_number: 1
        })
    );
    assert!(
        original.message().ends_with(" at line 1 column 1"),
        "the domain diagnostic remains complete"
    );
    let logged = query_error_for_query(
        "20261028_120000_00001_abcde",
        TrinoErrorSource::Service {
            error: &original,
            sql: "INSERT INTO t SELECT 1",
        },
    );
    assert_eq!(logged, projected);
}

#[test]
fn structured_session_errors_are_bounded_during_formatting() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    for original in [
        StatementSessionError::InvalidSessionProperty {
            name: "query_timeout".into(),
            detail: "\"\n中".repeat(MAX_MESSAGE_JSON_BYTES),
        },
        StatementSessionError::TimeZoneNotSupported {
            zone: "😀\u{001f}".repeat(MAX_MESSAGE_JSON_BYTES),
        },
    ] {
        let projected = query_error(TrinoErrorSource::Session {
            error: &original,
            sql: "SELECT 1",
        });
        assert!(original.to_string().starts_with(&projected.message));
        assert!(serde_json::to_string(&projected.message).unwrap().len() <= MAX_MESSAGE_JSON_BYTES);
        assert!(projected.message.len() < original.to_string().len());
    }
}

#[test]
fn execution_rendering_matches_original_public_author_without_rewriting_effect_suffixes() {
    for reason in [
        QueryFailureReason::CommitUnknown,
        QueryFailureReason::Cancelled,
        QueryFailureReason::BackendLost,
    ] {
        let error = execution(reason);
        let expected = novarocks_query::session_error::execution_public_message(&error);
        let projected = query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "SELECT 1",
        });
        assert_eq!(projected.message, expected.as_ref());
    }
    let input = execution(QueryFailureReason::CommitUnknown)
        .execution_failure()
        .unwrap()
        .clone();
    let error = QueryServiceError::from_execution_failure(input)
        .attach_external_effect_disposition(
            novarocks_query::api::StatementExternalEffectDisposition::CommitUnknown,
        );
    let original = error.message();
    assert!(original.contains("external effect disposition=CommitUnknown"));
    assert!(original.contains("do_not_retry=true; do not retry statement"));
    let projected = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "INSERT INTO t SELECT 1",
    });
    assert_eq!(projected.message, original);
    assert_wire(&projected, "GENERIC_INTERNAL_ERROR");
}

#[test]
fn cancellation_reserves_one_complete_retry_warning_only_when_truncated() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    use StatementExternalEffectDisposition::{CommitUnknown, KnownCommitted};

    for (effect, expected) in [
        (KnownCommitted, "KnownCommitted"),
        (CommitUnknown, "CommitUnknown"),
    ] {
        let suffix = format!(
            " (external effect disposition={expected} do_not_retry=true; do not retry statement)"
        );
        let budget = MAX_MESSAGE_JSON_BYTES - 2 - suffix.len();
        let unit = "\"\\\n中😀\u{0000}";
        let cost = serde_json::to_string(unit).unwrap().len() - 2;
        let prefix = format!(
            "{}{}",
            unit.repeat(budget / cost),
            "a".repeat(budget % cost)
        );
        let project = |message: &str| {
            query_error_for_query_with_effect(
                "canceled-query",
                TrinoErrorSource::Cancellation {
                    reason: &QueryCancellationReason::ClientCancelRequested,
                    message,
                },
                Some(effect),
            )
        };
        assert_eq!(project(unit).message, format!("{unit}{suffix}"));
        // Exact fit, truncation in the suffix, and truncation in the body.
        for extra in ["", "😀", &unit.repeat(100)] {
            let wire = project(&format!("{prefix}{extra}"));
            assert_wire(&wire, "USER_CANCELED");
            assert_eq!(wire.message, format!("{prefix}{suffix}"));
            assert_eq!(
                serde_json::to_string(&wire.message).unwrap().len(),
                MAX_MESSAGE_JSON_BYTES
            );
        }
    }
}

#[test]
fn service_truncation_preserves_the_combined_effect_once() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    use StatementExternalEffectDisposition::{CommitUnknown, KnownCommitted, KnownUncommitted};

    let body = "中\u{0000}\"\\😀".repeat(MAX_MESSAGE_JSON_BYTES / 4);
    for (attached, companion, expected) in [
        (KnownCommitted, Some(CommitUnknown), "KnownCommitted"),
        (CommitUnknown, Some(KnownCommitted), "KnownCommitted"),
        (CommitUnknown, Some(KnownUncommitted), "CommitUnknown"),
        (CommitUnknown, None, "CommitUnknown"),
    ] {
        let suffix = format!(
            " (external effect disposition={expected} do_not_retry=true; do not retry statement)"
        );
        for message in ["short", body.as_str()] {
            let error = QueryServiceError::new(QueryServiceErrorKind::Internal, message)
                .attach_external_effect_disposition(attached);
            let wire = query_error_for_query_with_effect(
                "service-query",
                TrinoErrorSource::Service {
                    error: &error,
                    sql: "",
                },
                companion,
            );
            assert_wire(&wire, "GENERIC_INTERNAL_ERROR");
            let prefix = wire
                .message
                .strip_suffix(&suffix)
                .expect("complete retry warning");
            assert!(message.starts_with(prefix));
            assert!(serde_json::to_string(&wire.message).unwrap().len() <= MAX_MESSAGE_JSON_BYTES);
            if let Some(next) = message[prefix.len()..].chars().next() {
                let longer = format!("{prefix}{next}{suffix}");
                assert!(serde_json::to_string(&longer).unwrap().len() > MAX_MESSAGE_JSON_BYTES);
            }
        }
    }
}

#[test]
fn full_original_diagnostic_and_client_query_id_are_logged_only_when_truncated() {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<BTreeMap<String, String>>>>);
    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(BTreeMap<String, String>);
            impl tracing::field::Visit for Fields {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name().into(), value.into());
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
            }
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let capture = Capture::default();
    let original = QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        format!(
            "{}FULL_ORIGINAL_DIAGNOSTIC_END",
            "\"中\u{0000}".repeat(crate::diagnostics::MAX_MESSAGE_JSON_BYTES)
        ),
    );
    let small = QueryServiceError::new(QueryServiceErrorKind::Internal, "short diagnostic");
    let wire = tracing::subscriber::with_default(capture.clone(), || {
        query_error_for_query(
            "20261028_120000_00001_abcde",
            TrinoErrorSource::Service {
                error: &small,
                sql: "SELECT 1",
            },
        );
        query_error_for_query(
            "20261028_120000_00001_abcde",
            TrinoErrorSource::Service {
                error: &original,
                sql: "SELECT 1",
            },
        );
        query_error(TrinoErrorSource::Service {
            error: &original,
            sql: "SELECT 1",
        });
        query_error_for_query_with_effect(
            "committed-query",
            TrinoErrorSource::Service {
                error: &original,
                sql: "INSERT INTO t SELECT 1",
            },
            Some(StatementExternalEffectDisposition::KnownCommitted),
        )
    });
    let events = capture.0.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["client_query_id"], "20261028_120000_00001_abcde");
    assert_eq!(events[0]["full_error"], original.message());
    assert!(events[0]["full_error"].ends_with("FULL_ORIGINAL_DIAGNOSTIC_END"));
    let suffix =
        " (external effect disposition=KnownCommitted do_not_retry=true; do not retry statement)";
    assert_eq!(events[1]["client_query_id"], "committed-query");
    assert_eq!(
        events[1]["full_error"],
        format!("{}{suffix}", original.message())
    );
    assert_eq!(
        events[1]["client_message_json_bytes"],
        serde_json::to_string(&wire.message)
            .unwrap()
            .len()
            .to_string()
    );
    assert!(wire.message.ends_with(suffix));
}

#[test]
fn execution_control_heavy_safe_detail_stays_complete_when_it_fits_wire_bound() {
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::CommitUnknown.failure_fact(),
        SafeDetail::truncating(&"\u{0000}".repeat(crate::diagnostics::MAX_MESSAGE_JSON_BYTES)),
        ExecutionFailureSite::Coordinator,
    ));
    let original = novarocks_query::session_error::execution_public_message(&error);
    let projected = query_error(TrinoErrorSource::Execution {
        error: &error,
        sql: "INSERT INTO t SELECT 1",
    });
    assert_wire(&projected, "GENERIC_INTERNAL_ERROR");
    assert!(
        projected
            .message
            .starts_with("[query.execution.commit_unknown] ")
    );
    assert!(original.starts_with(&projected.message));
    assert_eq!(original.as_ref(), projected.message);
    assert!(
        serde_json::to_string(&projected.message).unwrap().len()
            <= crate::diagnostics::MAX_MESSAGE_JSON_BYTES
    );
}

#[test]
fn originating_connector_mutation_cause_reaches_the_service_mapping_with_its_effect() {
    use novarocks_connector_api::connector::{
        ConnectorMutationFailure, ConnectorMutationFailureKind,
    };
    use novarocks_failure_types::SharedFailureCause;
    use novarocks_query::api::StatementExternalEffectDisposition;
    for (kind, message, expected) in [
        (
            ConnectorMutationFailureKind::AlreadyExists,
            "opaque connector detail",
            "ALREADY_EXISTS",
        ),
        (
            ConnectorMutationFailureKind::Internal,
            "AlreadyExists: misleading detail",
            "GENERIC_INTERNAL_ERROR",
        ),
    ] {
        let original = ConnectorMutationFailure::new(kind, message);
        let original_fact = original.failure_fact();
        let cause = SharedFailureCause::new(original);
        let service = QueryServiceError::from_failure_cause(cause.clone())
            .attach_external_effect_disposition(
                StatementExternalEffectDisposition::KnownUncommitted,
            );
        let mapped = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "CREATE TABLE t(k BIGINT)",
        });
        assert_wire(&mapped, expected);
        assert_eq!(service.execution_failure().unwrap().fact(), original_fact);
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
        assert!(mapped.message.contains(message));
        assert!(!mapped.message.contains("do_not_retry=true"));
    }
}

#[test]
fn declared_row_match_identity_controls_standard_error_without_reclassifying_other_assertions() {
    use novarocks_failure_types::{execution_reason, sql_reason};
    for (reason, message) in [
        (
            sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
            "One MERGE target table row matched more than one source row",
        ),
        (
            sql_reason::UPDATE_TARGET_ROW_MULTIPLE_MATCHES,
            "One UPDATE target table row matched more than one source row",
        ),
    ] {
        let input = ExecutionFailureInput::new(
            FailureFact::new(FailureClass::Data, reason),
            SafeDetail::truncating("keyed assertion (reason 7:317): private physical key detail"),
            ExecutionFailureSite::Coordinator,
        );
        let error = QueryServiceError::from_execution_failure(input.clone())
            .attach_external_effect_disposition(StatementExternalEffectDisposition::KnownCommitted);
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "opaque statement",
        });
        assert_wire(&wire, "MERGE_TARGET_ROW_MULTIPLE_MATCHES");
        assert_eq!(wire.message, message);
        assert!(wire.sql_state.is_none());
        assert!(wire.error_location.is_none());
        assert_eq!(error.execution_failure(), Some(&input));
        assert_eq!(
            error.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownCommitted)
        );
        let execution = QueryExecutionError::from_execution(input);
        let wire = query_error(TrinoErrorSource::Execution {
            error: &execution,
            sql: "opaque statement",
        });
        assert_wire(&wire, "MERGE_TARGET_ROW_MULTIPLE_MATCHES");
        assert_eq!(wire.message, message);
    }
    for (class, reason, name) in [
        (
            FailureClass::Data,
            execution_reason::ASSERT_ROWS_DUPLICATE_KEY,
            "GENERIC_USER_ERROR",
        ),
        (
            FailureClass::Invariant,
            sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
            "GENERIC_INTERNAL_ERROR",
        ),
    ] {
        let input = ExecutionFailureInput::new(
            FailureFact::new(class, reason),
            SafeDetail::truncating("One MERGE target table row matched more than one source row"),
            ExecutionFailureSite::Coordinator,
        );
        let error = QueryExecutionError::from_execution(input);
        assert_wire(
            &query_error(TrinoErrorSource::Execution {
                error: &error,
                sql: "MERGE",
            }),
            name,
        );
    }
}

#[test]
fn ddl_property_scopes_publish_real_user_errors_with_exact_trino_identity_and_location() {
    use novarocks_query::sql::property_admit::DdlPropertyScope;
    // The original error location uses byte columns; the wire uses UTF-16.
    let source = "-- 中文😀\nWITH (\"😀\" = 1, broken = 2)";
    let start = source.find("broken").unwrap();
    let span = novarocks_sql_parser::Span::new(start, start + "broken".len());
    for (scope, descriptor, name, number) in [
        (
            DdlPropertyScope::Catalog,
            "sql.admit.invalid_catalog_property",
            "INVALID_CATALOG_PROPERTY",
            124,
        ),
        (
            DdlPropertyScope::Schema,
            "sql.admit.invalid_schema_property",
            "INVALID_SCHEMA_PROPERTY",
            33,
        ),
        (
            DdlPropertyScope::Table,
            "sql.admit.invalid_table_property",
            "INVALID_TABLE_PROPERTY",
            18,
        ),
        (
            DdlPropertyScope::MaterializedView,
            "sql.admit.invalid_materialized_view_property",
            "INVALID_MATERIALIZED_VIEW_PROPERTY",
            95,
        ),
        (
            DdlPropertyScope::Analyze,
            "sql.admit.invalid_analyze_property",
            "INVALID_ANALYZE_PROPERTY",
            42,
        ),
        (
            DdlPropertyScope::Branch,
            "sql.admit.invalid_branch_property",
            "INVALID_BRANCH_PROPERTY",
            136,
        ),
    ] {
        let detail = "same original property detail";
        let user = scope.to_user_error(source, span, detail);
        assert_eq!(user.code().as_str(), descriptor);
        assert_eq!(user.phase(), ErrorPhase::Admit);
        assert_eq!(user.retry(), RetryClass::Never);
        assert_eq!(user.location().unwrap().line(), 2);
        assert_eq!(user.location().unwrap().column(), 19);
        let service = QueryServiceError::from_user_error(user);
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: source,
        });
        assert_wire(&wire, name);
        assert_eq!(
            (wire.error_code, wire.error_name, wire.error_type),
            (number, name, "USER_ERROR")
        );
        assert_eq!(
            wire.error_location,
            Some(TrinoErrorLocation {
                line_number: 2,
                column_number: 17
            })
        );
        assert!(wire.message.contains(detail));
        assert!(wire.message.starts_with(&format!("[{descriptor}]")));
        assert!(wire.sql_state.is_none());
        assert!(wire.failure_info.is_none());
        let encoded = serde_json::to_value(&wire).unwrap();
        assert_eq!(encoded["errorName"], name);
        assert_eq!(encoded["errorCode"], number);
        assert_eq!(encoded["errorType"], "USER_ERROR");
        assert_eq!(
            encoded["errorLocation"],
            serde_json::json!({"lineNumber": 2, "columnNumber": 17})
        );
        assert_eq!(service.user_error().unwrap().code().as_str(), descriptor);

        let user = scope.without_location(detail);
        assert_eq!(user.code().as_str(), descriptor);
        assert_eq!(user.phase(), ErrorPhase::Admit);
        assert_eq!(user.retry(), RetryClass::Never);
        assert!(user.location().is_none());
        let service = QueryServiceError::from_user_error(user);
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: source,
        });
        assert_wire(&wire, name);
        assert!(wire.error_location.is_none());
        assert!(
            serde_json::to_value(&wire)
                .unwrap()
                .get("errorLocation")
                .is_none()
        );
    }
}

#[test]
fn ddl_property_mapping_keeps_the_old_analyzer_owner_and_never_classifies_error_wording() {
    let analysis = novarocks_sql::analyze_error::AnalyzeError::invalid_analyze_property(
        "old analyzer property detail",
    );
    let user = analysis.to_user_error(None);
    assert_eq!(user.code().as_str(), "sql.analyze.invalid_analyze_property");
    assert_eq!(user.phase(), ErrorPhase::Analyze);
    let service = QueryServiceError::from_user_error(user);
    assert_wire(
        &query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "ANALYZE t",
        }),
        "INVALID_ANALYZE_PROPERTY",
    );
    for (kind, name) in [
        (QueryServiceErrorKind::InvalidValue, "GENERIC_USER_ERROR"),
        (QueryServiceErrorKind::Unsupported, "NOT_SUPPORTED"),
        (QueryServiceErrorKind::Interrupted, "USER_CANCELED"),
        (QueryServiceErrorKind::Internal, "GENERIC_INTERNAL_ERROR"),
    ] {
        let service =
            QueryServiceError::new(kind, "INVALID_TABLE_PROPERTY invalid catalog property");
        let wire = query_error(TrinoErrorSource::Service {
            error: &service,
            sql: "SELECT 1",
        });
        assert_wire(&wire, name);
    }
}

#[test]
fn table_property_descriptor_with_original_cause_and_late_effect_maps_to_eighteen() {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, InvalidTableProperty};
    use novarocks_query::{
        api::StatementExternalEffectDisposition, sql::property_admit::DdlPropertyScope,
    };
    let original = ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "actual property producer detail",
    );
    let marked = InvalidTableProperty::from_property_error(original);
    let cause = novarocks_failure_types::SharedFailureCause::new(marked);
    let service = QueryServiceError::from_user_error_with_cause(
        DdlPropertyScope::Table.without_location("actual property producer detail"),
        cause.clone(),
    )
    .attach_external_effect_disposition(StatementExternalEffectDisposition::KnownUncommitted);
    let wire = query_error(TrinoErrorSource::Service {
        error: &service,
        sql: "CREATE TABLE actual_source",
    });
    assert_eq!(
        (wire.error_code, wire.error_name, wire.error_type),
        (18, "INVALID_TABLE_PROPERTY", "USER_ERROR")
    );
    assert!(wire.error_location.is_none());
    assert_eq!(service.failure_cause(), Some(&cause));
    assert_eq!(
        service.external_effect_disposition(),
        Some(StatementExternalEffectDisposition::KnownUncommitted)
    );
}

#[test]
fn ctas_existing_target_uses_the_original_statement_location_and_trino_code() {
    use novarocks_query::sql::dml_admission::DmlAdmissionError;

    let source = "-- comment before the statement\n  CREATE TABLE test.s.destination AS SELECT 1";
    let start = source.find("CREATE").unwrap();
    let user = DmlAdmissionError::TableAlreadyExists.to_user_error(
        source,
        novarocks_sql_parser::Span::new(start, source.len()),
        "Destination table 'test.s.destination' already exists",
    );
    assert_eq!(user.code().as_str(), "sql.admit.table_already_exists");
    assert_eq!(user.retry(), RetryClass::Never);
    let error = QueryServiceError::from_user_error(user);
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: source,
    });
    assert_eq!(
        (wire.error_code, wire.error_name, wire.error_type),
        (50, "TABLE_ALREADY_EXISTS", "USER_ERROR"),
    );
    assert_eq!(
        wire.error_location,
        Some(TrinoErrorLocation {
            line_number: 2,
            column_number: 3
        }),
    );
    assert!(wire.message.contains("test.s.destination"));
}

#[test]
fn drop_view_materialized_target_uses_generic_user_error_and_its_statement_location() {
    use novarocks_query::sql::dml_admission::DmlAdmissionError;

    let source = "-- comment before the statement\n  DROP VIEW ice.db.v";
    let start = source.find("DROP").unwrap();
    let message = "View 'ice.db.v' does not exist, but a materialized view with that name exists. Did you mean DROP MATERIALIZED VIEW ice.db.v?";
    let user = DmlAdmissionError::MaterializedViewTarget.to_user_error(
        source,
        novarocks_sql_parser::Span::new(start, source.len()),
        message,
    );
    assert_eq!(user.code().as_str(), "sql.admit.materialized_view_target");
    assert_eq!(user.retry(), RetryClass::Never);
    let error = QueryServiceError::from_user_error(user);
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: source,
    });
    assert_wire(&wire, "GENERIC_USER_ERROR");
    assert_eq!(
        wire.message,
        format!("[sql.admit.materialized_view_target] {message} at line 2 column 3")
    );
    assert_eq!(
        wire.error_location,
        Some(TrinoErrorLocation {
            line_number: 2,
            column_number: 3,
        }),
    );
}

mod iceberg_commit;

#[test]
fn process_limit_uses_the_post_purge_fact_at_every_exit() {
    use novarocks_execution_types::failure::{
        ResourceDimension, ResourceFacts, ResourceScope, memory_reason,
    };
    let process = ResourceFacts {
        request_scope: None,
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: None,
        required_growth: None,
        limit: Some(1024),
        live: Some(1536),
        committed: None,
    };
    for resource in [
        process,
        ResourceFacts {
            live: None,
            ..process
        },
        ResourceFacts {
            live: Some(1023),
            ..process
        },
        ResourceFacts {
            requested: Some(1),
            ..process
        },
        ResourceFacts {
            constraint_scope: Some(ResourceScope::Task),
            ..process
        },
    ] {
        let input = ExecutionFailureInput::new(
            FailureFact::new(
                FailureClass::Resource,
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
            )
            .with_resource(resource),
            SafeDetail::truncating("private diagnostic"),
            ExecutionFailureSite::Backend {
                process: novarocks_cluster_types::testkit::worker_process_id(),
            },
        );
        let execution = QueryExecutionError::from_execution(input.clone());
        let service = QueryServiceError::from_execution_failure(input);
        let session = StatementSessionError::Service(service.clone());
        for source in [
            TrinoErrorSource::Execution {
                error: &execution,
                sql: "",
            },
            TrinoErrorSource::Service {
                error: &service,
                sql: "",
            },
            TrinoErrorSource::Session {
                error: &session,
                sql: "",
            },
        ] {
            let error = query_error(source);
            if resource == process {
                assert_wire(&error, "EXCEEDED_LOCAL_MEMORY_LIMIT");
                assert_eq!(
                    error.message,
                    "Worker process reached its memory limit of 1kB (jemalloc resident after purge 1.50kB)"
                );
            } else {
                assert_wire(&error, "GENERIC_INTERNAL_ERROR");
                assert_eq!(
                    error.message,
                    "Local memory failure has invalid resource facts"
                );
            }
        }
    }
}

#[test]
fn root_local_memory_refusal_without_consumers_uses_the_standard_message() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        TaskIdentity,
        failure::{ResourceDimension, ResourceFacts, ResourceScope, memory_reason},
        local_memory::{LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers},
    };

    let root = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(3, 7), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let fact = FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Query),
        dimension: ResourceDimension::Bytes,
        requested: Some(1_538),
        required_growth: None,
        limit: Some(0),
        live: None,
        committed: Some(1_538),
    });
    let project = |consumers: &[LocalMemoryConsumerBytes<'_>]| {
        let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            LocalMemoryConsumers::encode(consumers).unwrap(),
            ExecutionFailureSite::RootRead { root },
        ));
        query_error(TrinoErrorSource::Execution {
            error: &error,
            sql: "",
        })
    };
    let projected = project(&[]);
    assert_eq!(projected.error_code, 131_079);
    assert_eq!(projected.error_name, "EXCEEDED_LOCAL_MEMORY_LIMIT");
    assert_eq!(projected.error_type, "INSUFFICIENT_RESOURCES");
    assert_eq!(
        projected.message,
        "Query exceeded per-node memory limit of 0B [Allocated: 1.50kB, Delta: 1.50kB]"
    );

    let unknown = project(&[LocalMemoryConsumerBytes {
        consumer: LocalMemoryConsumer::Stage(root.stage_id()),
        bytes: 1_538,
    }]);
    assert_eq!(unknown.error_code, 65_536);
    assert!(
        unknown
            .message
            .contains("absent from its original query attempt")
    );
}

#[test]
fn catalog_ddl_uses_the_complete_public_name_from_its_direct_cause() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    use novarocks_failure_types::SharedFailureCause;

    let check = |ddl: CatalogDdlFailure, code: &str, message: &str| {
        let error = QueryServiceError::from_failure_cause(SharedFailureCause::new(ddl));
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "",
        });
        assert_wire(&wire, code);
        assert_eq!(wire.message, message);
    };

    let long_name = "a".repeat(600);
    for name in [long_name.as_str(), "system", "default_catalog"] {
        let duplicate = format!("Catalog '{name}' already exists");
        check(
            CatalogDdlFailure::CatalogAlreadyExists(duplicate.clone()),
            "ALREADY_EXISTS",
            &duplicate,
        );
    }
    let missing = format!("Catalog '{long_name}' not found");
    check(
        CatalogDdlFailure::CatalogNotFound(missing.clone()),
        "CATALOG_NOT_FOUND",
        &missing,
    );
    let oversized = format!("Catalog '{}' not found", "a".repeat(MAX_MESSAGE_JSON_BYTES));
    check(
        CatalogDdlFailure::CatalogNotFound(oversized.clone()),
        "CATALOG_NOT_FOUND",
        &oversized[..MAX_MESSAGE_JSON_BYTES - 2],
    );
    for name in ["system", "default_catalog"] {
        let denied = format!("Dropping {name} catalog is not allowed");
        check(
            CatalogDdlFailure::NotSupported(denied.clone()),
            "NOT_SUPPORTED",
            &denied,
        );
    }
}

#[test]
fn catalog_lookup_and_mv_rename_preserve_their_original_diagnostics() {
    use novarocks_failure_types::{FailureReason, SharedFailureCause};
    use std::num::NonZeroU16;

    for (class, number, code, descriptor) in [
        (
            FailureClass::Dependency,
            901,
            "REMOTE_TASK_ERROR",
            "query.execution.dependency",
        ),
        (
            FailureClass::Data,
            902,
            "ALREADY_EXISTS",
            "query.execution.invalid_data",
        ),
    ] {
        let reason = FailureReason::new(domain::METADATA, NonZeroU16::new(number).unwrap());
        let error = QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
            FailureFact::new(class, reason),
            SafeDetail::truncating("catalog lookup"),
            ExecutionFailureSite::Coordinator,
        ));
        let wire = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "",
        });
        assert_wire(&wire, code);
        assert_eq!(wire.message, format!("[{descriptor}] catalog lookup"));
    }

    let ddl = CatalogDdlFailure::CatalogNotFound("Target catalog 'absent' not found".into());
    let error = QueryServiceError::from_failure_cause(SharedFailureCause::new(ddl))
        .attach_external_effect_disposition(StatementExternalEffectDisposition::KnownUncommitted);
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "ALTER MATERIALIZED VIEW mv RENAME TO absent.db.target",
    });
    assert_wire(&wire, "CATALOG_NOT_FOUND");
    assert_eq!(
        wire.message,
        "Target catalog 'absent' not found (external effect disposition=KnownUncommitted)"
    );
}

#[test]
fn schema_not_empty_projects_its_typed_error_and_preserves_the_public_detail() {
    use novarocks_failure_types::SharedFailureCause;

    for message in [
        "Cannot drop non-empty schema 'db'",
        "Cannot drop non-empty schema 'db'. This schema contains hidden materialized view storage.",
    ] {
        let ddl = CatalogDdlFailure::SchemaNotEmpty(message.to_owned());
        let error = QueryServiceError::from_failure_cause(SharedFailureCause::new(ddl));
        let projected = query_error(TrinoErrorSource::Service {
            error: &error,
            sql: "DROP SCHEMA db",
        });
        assert_eq!(
            (
                projected.error_code,
                projected.error_name,
                projected.error_type
            ),
            (34, "SCHEMA_NOT_EMPTY", "USER_ERROR")
        );
        assert_eq!(projected.message, message);
    }
}

#[tokio::test]
async fn a_queue_closed_before_publication_keeps_its_error_after_stopping() {
    use novarocks_query::session_control::GovernedQueryStatementBeginError;
    use novarocks_query_admission::{AdmissionConfig, QueryAdmission, StatementScheduling};
    let admission = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            ..AdmissionConfig::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();
    admission.open();
    let running = admission.statement();
    running
        .submit(
            StatementScheduling::for_default_group(),
            None,
            std::sync::Arc::new(
                novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
            ),
        )
        .unwrap()
        .await
        .unwrap();
    let queued = admission.statement();
    let waiter = queued
        .submit(
            StatementScheduling::for_default_group(),
            None,
            std::sync::Arc::new(
                novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
            ),
        )
        .unwrap();
    admission.close();
    assert!(queued.observation().queued_at().is_some());
    assert!(queued.observation().dequeued_at().is_some());
    assert!(queued.observation().granted_at().is_none());
    running.settle();
    let Err(closed) = waiter.await else {
        panic!("closed queue granted a permit")
    };
    let error = novarocks_query::session_outcome::governed_statement_begin_error(
        GovernedQueryStatementBeginError::Admission(closed.into()),
    );
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "SELECT 1",
    });
    assert_wire(&wire, "SERVER_SHUTTING_DOWN");
}

#[test]
fn non_positive_priority_uses_only_the_public_queue_message() {
    let error = novarocks_query::session_outcome::governed_statement_begin_error(
        novarocks_query::session_control::GovernedQueryStatementBeginError::Admission(
            novarocks_query_admission::AdmissionError::NonPositiveQueryPriority.into(),
        ),
    );
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "SELECT 1",
    });
    assert_wire(&wire, "GENERIC_INTERNAL_ERROR");
    assert_eq!(wire.message, "Query priority must be positive");
}

#[test]
fn statement_queue_rejection_keeps_the_original_group_and_trino_identity() {
    use novarocks_query::session_control::GovernedQueryStatementBeginError;
    use novarocks_query::statement_error::StatementError;
    use novarocks_query_admission::QueueLimit;
    let error = novarocks_query::session_outcome::governed_statement_begin_error(
        GovernedQueryStatementBeginError::Admission(StatementError::Admission(
            novarocks_query_admission::AdmissionError::QueryQueueFull(QueueLimit::Default),
        )),
    );
    let wire = query_error(TrinoErrorSource::Service {
        error: &error,
        sql: "SELECT 1",
    });
    assert_wire(&wire, "QUERY_QUEUE_FULL");
    assert_eq!(
        wire.message,
        "Too many queued queries for resource group 'global'"
    );
}

#[test]
fn cluster_memory_errors_preserve_limit_kind_and_cumulative_effects() {
    use ClusterMemoryFailure::{Pressure, TotalLimit, UserLimit};
    use StatementExternalEffectDisposition::{CommitUnknown, KnownCommitted, KnownUncommitted};
    for (reason, name, message) in [
        (
            UserLimit(1 << 30),
            "EXCEEDED_GLOBAL_MEMORY_LIMIT",
            "Query exceeded distributed user memory limit of 1GB",
        ),
        (
            TotalLimit(1 << 30),
            "EXCEEDED_GLOBAL_MEMORY_LIMIT",
            "Query exceeded distributed total memory limit of 1GB",
        ),
        (
            TotalLimit(0),
            "EXCEEDED_GLOBAL_MEMORY_LIMIT",
            "Query exceeded distributed total memory limit of 0B",
        ),
        (
            Pressure,
            "CLUSTER_OUT_OF_MEMORY",
            "Query killed because the cluster is out of memory.",
        ),
    ] {
        let input = ExecutionFailureInput::cluster_memory(reason);
        let execution = QueryExecutionError::from_execution(input.clone());
        let service = QueryServiceError::from_execution_failure(input);
        let session = StatementSessionError::Service(service.clone());
        for effect in [
            None,
            Some(KnownUncommitted),
            Some(CommitUnknown),
            Some(KnownCommitted),
        ] {
            for source in [
                TrinoErrorSource::Execution {
                    error: &execution,
                    sql: "",
                },
                TrinoErrorSource::Service {
                    error: &service,
                    sql: "",
                },
                TrinoErrorSource::Session {
                    error: &session,
                    sql: "",
                },
            ] {
                let result = query_error_for_query_with_effect("original", source, effect);
                assert_wire(&result, name);
                let retry = reason == Pressure && matches!(effect, None | Some(KnownUncommitted));
                let expected = if retry {
                    format!("{message} Please try again in a few minutes.")
                } else {
                    message.to_owned()
                };
                assert_eq!(
                    result.message.split(" (external effect").next(),
                    Some(expected.as_str())
                );
                assert_eq!(
                    result
                        .message
                        .matches("external effect disposition=")
                        .count(),
                    usize::from(effect.is_some())
                );
                assert_eq!(
                    result.message.contains("do_not_retry=true"),
                    matches!(effect, Some(CommitUnknown | KnownCommitted))
                );
            }
        }
        let committed = service.attach_external_effect_disposition(KnownCommitted);
        let result = query_error_for_query_with_effect(
            "original",
            TrinoErrorSource::Service {
                error: &committed,
                sql: "",
            },
            Some(KnownUncommitted),
        );
        assert!(result.message.contains("KnownCommitted do_not_retry=true"));
        assert!(!result.message.contains("Please try again"));
    }
}

#[test]
fn insert_policy_failure_does_not_depend_on_remote_detail() {
    let fact = FailureFact::new(
        FailureClass::Data,
        novarocks_failure_types::kernel_reason::INSERT_ROW_FILTER_VIOLATION,
    );
    let input = ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("worker detail"),
        ExecutionFailureSite::Coordinator,
    );
    let sql = "INSERT INTO orders VALUES (1)";
    let execution = QueryExecutionError::from_execution(input.clone());
    // A write reports its failure through the service with its known effect.
    let service = QueryServiceError::from_execution_failure(input)
        .attach_external_effect_disposition(StatementExternalEffectDisposition::KnownUncommitted);
    let session = StatementSessionError::Service(service.clone());
    let message = "Access Denied: Cannot insert row that does not match a row filter";
    let uncommitted = format!("{message} (external effect disposition=KnownUncommitted)");
    for (source, expected) in [
        (
            TrinoErrorSource::Execution {
                error: &execution,
                sql,
            },
            message,
        ),
        (
            TrinoErrorSource::Service {
                error: &service,
                sql,
            },
            uncommitted.as_str(),
        ),
        (
            TrinoErrorSource::Session {
                error: &session,
                sql,
            },
            uncommitted.as_str(),
        ),
    ] {
        let wire = query_error(source);
        assert_wire(&wire, "PERMISSION_DENIED");
        assert_eq!(wire.message, expected);
    }
}

#[test]
fn group_failures_keep_typed_identity_and_publish_only_the_safe_reason() {
    use novarocks_query::execution_error::execution_descriptor_for_code;
    use novarocks_query::session_control::GovernedQueryStatementBeginError;
    use novarocks_query_admission::{AdmissionError as E, ExpansionFailure, QueueLimit};
    let sql = "SELECT 'private-marker'";
    for (reason, name, detail) in [
        (
            E::NoMatchingGroup,
            "QUERY_REJECTED",
            "No matching resource group found",
        ),
        (
            E::Expansion(ExpansionFailure::MissingCapture),
            "GENERIC_INTERNAL_ERROR",
            "Missing resource group capture",
        ),
        (
            E::Expansion(ExpansionFailure::EmptySegment),
            "GENERIC_INTERNAL_ERROR",
            "Empty resource group segment",
        ),
        (
            E::InvalidQuotaDuration {
                file: Some(std::sync::Arc::from(std::path::Path::new(
                    "/private-marker/groups.json",
                ))),
                field: "rootGroups[0].hardCpuLimit.private-marker".into(),
            },
            "GENERIC_INTERNAL_ERROR",
            "Resource group quota duration exceeds the millisecond range",
        ),
        (
            E::InvalidGroupContext,
            "GENERIC_INTERNAL_ERROR",
            "Invalid resource group selection context",
        ),
        (
            E::ParentHasWaiters,
            "GENERIC_INTERNAL_ERROR",
            "Cannot add a subgroup while queries are queued in the parent",
        ),
        (
            E::PolicyConflict,
            "GENERIC_INTERNAL_ERROR",
            "The parent group requires query priority scheduling",
        ),
        (
            E::NonLeaf,
            "INVALID_RESOURCE_GROUP",
            "Cannot submit a query to a non-leaf resource group",
        ),
        (
            E::QueryQueueFull(QueueLimit::File { blocked_depth: 1 }),
            "QUERY_QUEUE_FULL",
            "Too many queued queries for the selected resource group",
        ),
    ] {
        assert_eq!(reason.to_string(), detail);
        let public_message = match &reason {
            E::InvalidQuotaDuration { .. } => format!("[query.execution.invariant] {detail}"),
            _ => detail.to_string(),
        };
        let error = novarocks_query::session_outcome::governed_statement_begin_error(
            GovernedQueryStatementBeginError::Admission(reason.clone().into()),
        );
        let input = error.execution_failure().unwrap();
        assert_eq!(input.fact(), reason.failure_fact());
        assert_eq!(input.detail().as_str(), detail);
        assert_eq!(
            execution_descriptor_for_code(error.user_error().unwrap().code()),
            Some(input.descriptor())
        );
        assert!(!format!("{error} {error:?}").contains("private-marker"));
        let execution = QueryExecutionError::from_execution(input.clone());
        let session = StatementSessionError::Service(error.clone());
        for source in [
            TrinoErrorSource::Service { error: &error, sql },
            TrinoErrorSource::Session {
                error: &session,
                sql,
            },
            TrinoErrorSource::Execution {
                error: &execution,
                sql,
            },
        ] {
            let wire = query_error(source);
            assert_wire(&wire, name);
            assert_eq!(wire.message, public_message);
            assert!(
                !serde_json::to_string(&wire)
                    .unwrap()
                    .contains("private-marker")
            );
        }
    }
}
