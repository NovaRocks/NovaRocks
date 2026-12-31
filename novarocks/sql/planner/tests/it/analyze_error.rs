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

use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind, ERROR_CODE_DESCRIPTORS};
use novarocks_sql_parser::Span;
use novarocks_user_error::ErrorPhase;

#[test]
fn descriptors_are_the_frozen_analyze_contract() {
    let codes = ERROR_CODE_DESCRIPTORS
        .iter()
        .map(|descriptor| descriptor.code.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        codes,
        vec![
            "sql.analyze.json_path_syntax",
            "sql.analyze.invalid_json_path",
            "sql.analyze.duplicate_parameter_name",
            "sql.analyze.duplicate_column_or_path_name",
            "sql.analyze.missing_path_name",
            "sql.analyze.invalid_plan",
            "sql.analyze.invalid_column_reference",
            "sql.analyze.unsupported_subquery",
            "sql.analyze.table_redirection",
            "sql.analyze.unknown_table",
            "sql.analyze.unknown_catalog",
            "sql.analyze.unknown_schema",
            "sql.analyze.table_reference_catalog_not_found",
            "sql.analyze.table_reference_schema_not_found",
            "sql.analyze.table_reference_not_found",
            "sql.analyze.unknown_column",
            "sql.analyze.permission_denied",
            "sql.analyze.unknown_function",
            "sql.analyze.function_implementation_missing",
            "sql.analyze.operator_not_found",
            "sql.analyze.unknown_type",
            "sql.analyze.ambiguous_function_call",
            "sql.analyze.ambiguous_name",
            "sql.analyze.type_mismatch",
            "sql.analyze.function_not_aggregate",
            "sql.analyze.invalid_row_filter",
            "sql.analyze.invalid_column_mask",
            "sql.analyze.expression_not_scalar",
            "sql.analyze.expression_not_in_distinct",
            "sql.analyze.nested_window",
            "sql.analyze.invalid_range",
            "sql.analyze.invalid_row_pattern",
            "sql.analyze.invalid_pattern_recognition_function",
            "sql.analyze.invalid_processing_mode",
            "sql.analyze.nested_aggregation",
            "sql.analyze.invalid_navigation_nesting",
            "sql.analyze.invalid_label",
            "sql.analyze.nested_row_pattern_recognition",
            "sql.analyze.table_has_no_columns",
            "sql.analyze.null_treatment_not_allowed",
            "sql.analyze.expression_not_aggregate",
            "sql.analyze.missing_over",
            "sql.analyze.missing_order_by",
            "sql.analyze.invalid_order_by",
            "sql.analyze.invalid_window_reference",
            "sql.analyze.too_many_grouping_sets",
            "sql.analyze.invalid_partition_by",
            "sql.analyze.invalid_window_frame",
            "sql.analyze.invalid_grace_period",
            "sql.analyze.invalid_literal",
            "sql.analyze.numeric_out_of_range",
            "sql.analyze.invalid_copartitioning",
            "sql.analyze.invalid_table_function_invocation",
            "sql.analyze.duplicate_range_variable",
            "sql.analyze.missing_schema_name",
            "sql.analyze.invalid_argument",
            "sql.analyze.missing_argument",
            "sql.analyze.invalid_function_argument",
            "sql.analyze.expression_not_constant",
            "sql.analyze.invalid_type_argument",
            "sql.analyze.invalid_analyze_property",
            "sql.analyze.too_many_arguments",
            "sql.analyze.invalid_query_shape",
            "sql.analyze.unsupported_expression",
            "sql.analyze.unavailable_implementation",
            "sql.analyze.unsupported_query_shape",
            "sql.analyze.missing_column_name",
            "sql.analyze.duplicate_column_name",
            "sql.analyze.missing_column_aliases",
            "sql.analyze.mismatched_column_aliases",
            "sql.analyze.invalid_view",
            "sql.analyze.view_is_stale",
            "sql.analyze.view_is_recursive",
            "sql.analyze.internal",
        ]
    );
    assert!(
        ERROR_CODE_DESCRIPTORS
            .iter()
            .all(|descriptor| descriptor.phase == ErrorPhase::Analyze)
    );
}

#[test]
fn user_ast_error_preserves_span_and_location() {
    let error = AnalyzeError::unknown_column("unknown column x", Span::new(7, 8));
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn);
    assert_eq!(error.code().as_str(), "sql.analyze.unknown_column");
    assert_eq!(error.span(), Some(Span::new(7, 8)));

    let user_error = error.to_user_error(Some("SELECT x"));
    assert_eq!(user_error.phase(), ErrorPhase::Analyze);
    assert_eq!(user_error.location().expect("location").column(), 8);
}

#[test]
fn empty_spans_have_no_user_location_without_changing_the_error() {
    let source = "SELECT 'é' AS label,\n  '雪', missing";
    let start = source.find("missing").unwrap();
    let span = Span::new(start, start + "missing".len());
    let user_node = AnalyzeError::unknown_column("unknown column missing", span);
    let synthetic = AnalyzeError::unknown_column("unknown column missing", Span::new(0, 0));
    let expected = user_node.to_user_error(Some(source));
    let location = expected.location().expect("user expression location");
    assert_eq!(location.line(), 2);
    assert_eq!(location.column(), 10);
    assert_eq!(location.end_line(), Some(2));
    assert_eq!(location.end_column(), Some(17));
    for projected in [
        synthetic.to_user_error(Some(source)),
        user_node.to_user_error(None),
        synthetic.to_user_error(None),
    ] {
        assert!(projected.location().is_none());
        assert_eq!(projected.code(), expected.code());
        assert_eq!(projected.message(), expected.message());
        assert_eq!(projected.phase(), expected.phase());
    }
}

#[test]
fn source_less_internal_error_has_no_location() {
    let error = AnalyzeError::internal("unexpected resolved query invariant");
    assert_eq!(error.kind(), AnalyzeErrorKind::Internal);
    assert_eq!(error.span(), None);
    assert!(error.to_user_error(Some("SELECT 1")).location().is_none());
}

#[test]
fn refresh_exposes_the_direct_analysis_code_and_keeps_the_saved_source() {
    use novarocks_sql::analyze_error::StoredDefinition;
    let sql = "SELECT lost FROM t";
    let cause = AnalyzeError::unknown_column("missing lost", Span::new(7, 11));
    let error = AnalyzeError::stored_definition_analysis_failure(
        StoredDefinition::materialized_view("ice.db.mv".to_string()),
        sql.into(),
        cause.clone(),
    )
    .into_definition_cause();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn);
    assert_eq!(error.stored_view_definition_source(), Some(sql));
    assert_eq!(error.stored_definition().unwrap().name(), "ice.db.mv");
    assert!(error.message().contains("1:8"));
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<AnalyzeError>(),
        Some(&cause)
    );

    let invalid = "SELECT (";
    let parse = AnalyzeError::stored_definition_parse_failure(
        StoredDefinition::materialized_view("ice.db.mv".to_string()),
        invalid.into(),
        novarocks_sql_parser::parser::parse_query(invalid).unwrap_err(),
        None,
    )
    .into_definition_cause();
    assert_eq!(parse.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(parse.stored_view_definition_source(), Some(invalid));
}
