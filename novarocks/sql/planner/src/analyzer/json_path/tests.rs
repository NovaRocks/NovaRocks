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

use novarocks_constant_types::ConstantValidation;
use novarocks_function_types::json_path::{
    JsonPathDataFailure, JsonPathDispatch, JsonPathDispatchRules, JsonPathDynamicDispatch,
    JsonPathEncoding, JsonPathInputFormat, JsonPathOutput, JsonPathScalarRecipe,
    JsonPathStaticRecipe, JsonPathTypeDomain,
};
use novarocks_scalar_types::{
    CompilePhase, DecimalOverflowPolicy, FunctionId, FunctionOverloadId, PureCompileControl,
    ValueLogicalType,
};
use novarocks_sql_parser::parser::parse_expression;

use super::*;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn text() -> FunctionValueType {
    FunctionValueType::new(DataType::Utf8View, true)
}

fn json() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Json)
        .unwrap()
}

fn bind<'a>(
    sql: &str,
    inputs: &[FunctionValueType],
    returning: Option<&FunctionValueType>,
    recipe: &'a mut AuthorRecipe<'a>,
    regex: &'a mut ValidateRegex<'a>,
) -> Result<AnalyzedJsonPath, PathAnalysisError> {
    let expression = parse_expression(sql).unwrap();
    let (invocation, scalar, span) = match &expression {
        ast::Expr::JsonExists(node) => (
            &node.path_invocation,
            ScalarPath::Exists(node.error_behavior),
            node.span,
        ),
        ast::Expr::JsonValue(node) => (
            &node.path_invocation,
            ScalarPath::Value {
                returning,
                on_empty: node.empty_behavior,
                on_error: node.error_behavior,
            },
            node.span,
        ),
        ast::Expr::JsonQuery(node) => (
            &node.path_invocation,
            ScalarPath::Query {
                returning,
                format: node.output_format,
                wrapper: node.wrapper_behavior,
                quotes: node.quotes_behavior,
                on_empty: node.empty_behavior,
                on_error: node.error_behavior,
            },
            node.span,
        ),
        other => panic!("expected a scalar path call, got {other:?}"),
    };
    let catalog = test_metadata![Identity].clone();
    let typing = TypingContext {
        catalog: &catalog,
        constant_policy: ConstantValidation::INPUT_DERIVED,
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
    };
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    analyze_json_path(
        invocation,
        scalar,
        span,
        inputs,
        &typing,
        ValueTypeStorageLifetime::pure(),
        PathAuthors { recipe, regex },
        &mut work,
    )
}

fn reject_unexpected_recipe(
    operation: PathOperation<'_>,
    _: &[Option<&FunctionValueType>],
    _: Option<&FunctionValueType>,
    _: &mut CompileCheckpoints<'_>,
) -> Result<PathResolution, PathAuthorError> {
    panic!("unexpected lookup for {operation:?}")
}

fn reject_unexpected_regex(
    pattern: &str,
    _: JsonPathRegexFlags,
    _: &mut CompileCheckpoints<'_>,
) -> Result<(), PathAuthorError> {
    panic!("unexpected validation for {pattern:?}")
}

fn ordinary_bind(
    sql: &str,
    inputs: &[FunctionValueType],
    returning: Option<&FunctionValueType>,
) -> Result<AnalyzedJsonPath, PathAnalysisError> {
    bind(
        sql,
        inputs,
        returning,
        &mut reject_unexpected_recipe,
        &mut reject_unexpected_regex,
    )
}

fn diagnosis(error: PathAnalysisError) -> PathDiagnostic {
    match error {
        PathAnalysisError::Diagnostic(diagnostic) => diagnostic,
        PathAnalysisError::Control(error) => panic!("unexpected original control {error:?}"),
        PathAnalysisError::Host(error) => panic!("unexpected original capacity failure {error:?}"),
        PathAnalysisError::LiteralTyping(error, span) => {
            panic!("unexpected literal typing error {error:?} at {span:?}")
        }
        PathAnalysisError::Contract(error) => panic!("unexpected request error {error:?}"),
    }
}

fn dynamic(
    domain: JsonPathTypeDomain,
    rules: JsonPathDispatchRules,
    failure: JsonPathDataFailure,
) -> JsonPathDispatch {
    JsonPathDispatch::Dynamic(JsonPathDynamicDispatch {
        domain,
        rules,
        failure,
        environment: Box::new([]),
    })
}

#[test]
fn json_path_types_preserve_input_formats_order_and_parameter_slot_identity() {
    let bound = ordinary_bind(
        "JSON_EXISTS(doc, 'strict $M.k' PASSING 3 AS i, JSON_ARRAY(2) AS m, JSON '{}' AS \"J\")",
        &[
            text(),
            FunctionValueType::new(DataType::Int32, false),
            text(),
            json(),
        ],
        None,
    )
    .unwrap();
    let parts = bound.request.parts();
    assert_eq!(parts.mode, JsonPathMode::Strict);
    assert_eq!(parts.inputs[0].format, JsonPathInputFormat::Text);
    assert_eq!(parts.inputs[1].format, JsonPathInputFormat::SqlValue);
    assert_eq!(parts.inputs[2].format, JsonPathInputFormat::Text);
    assert_eq!(parts.inputs[3].format, JsonPathInputFormat::JsonValue);
    assert!(matches!(parts.nodes[0].step, JsonPathStep::Parameter(2)));
    assert_eq!(bound.request.control().inputs(), 4);
    assert_eq!(bound.passing_coercions.as_ref(), [None, None, None]);

    let bound = ordinary_bind(
        "JSON_EXISTS(doc FORMAT JSON ENCODING UTF32, 'strict $P' PASSING x FORMAT JSON ENCODING UTF16 AS P)",
        &[
            FunctionValueType::new(DataType::BinaryView, false),
            FunctionValueType::new(DataType::BinaryView, true),
        ],
        None,
    )
    .unwrap();
    assert_eq!(
        bound.request.parts().inputs[0].format,
        JsonPathInputFormat::Binary(JsonPathEncoding::Utf32)
    );
    assert_eq!(
        bound.request.parts().inputs[1].format,
        JsonPathInputFormat::Binary(JsonPathEncoding::Utf16)
    );
}

#[test]
fn json_path_reports_syntax_and_semantic_spans_at_their_484_boundaries() {
    let sql = "JSON_EXISTS(doc, 'lax $.')";
    let err = diagnosis(ordinary_bind(sql, &[text()], None).unwrap_err());
    assert_eq!(err.kind, PathDiagnosticKind::Syntax);
    assert_eq!(&sql[err.span.start()..err.span.end()], "'");
    assert_eq!(err.path_span, Some(Span::new(6, 6)));

    let sql = "JSON_EXISTS(doc, 'lax $low' PASSING 2 AS low)";
    let err = diagnosis(ordinary_bind(sql, &[text(), text()], None).unwrap_err());
    assert_eq!(err.kind, PathDiagnosticKind::InvalidPath);
    assert_eq!(&sql[err.span.start()..err.span.end()], "'lax $low'");
    assert_eq!(err.path_span, Some(Span::new(5, 8)));
    assert!(err.message.contains("Try quoting \"low\""));
    assert!(
        ordinary_bind(
            "JSON_EXISTS(doc, 'lax $low' PASSING 2 AS \"low\")",
            &[text(), text()],
            None,
        )
        .is_ok()
    );

    let sql = "JSON_EXISTS(doc, 'lax $X' PASSING 1 AS x, 2 AS X)";
    let err = diagnosis(ordinary_bind(sql, &[text(), text(), text()], None).unwrap_err());
    assert_eq!(err.kind, PathDiagnosticKind::DuplicateParameterName);
    assert_eq!(err.span.start(), sql.rfind('X').unwrap());

    let sql = "JSON_EXISTS(doc, 'lax $' AS route)";
    let err = diagnosis(ordinary_bind(sql, &[text()], None).unwrap_err());
    assert_eq!(err.kind, PathDiagnosticKind::InvalidPath);
    assert_eq!(&sql[err.span.start()..err.span.end()], "route");
}

#[test]
fn json_path_literals_use_the_original_checked_constant_owner_and_postorder() {
    let mut recipe = |operation: PathOperation<'_>,
                      args: &[Option<&FunctionValueType>],
                      _: Option<&FunctionValueType>,
                      _: &mut CompileCheckpoints<'_>| {
        assert!(matches!(
            operation,
            PathOperation::Binary(JsonPathBinary::Add)
        ));
        assert_eq!(args[0].unwrap().data_type(), &DataType::Int32);
        assert_eq!(args[1].unwrap().data_type(), &DataType::Int64);
        let result = FunctionValueType::new(DataType::Int64, false);
        Ok(PathResolution {
            dispatch: JsonPathDispatch::Static(Box::new(JsonPathStaticRecipe {
                operation: JsonPathScalarRecipe {
                    function: FunctionId::try_new("builtin.scalar/__operator_add/v1").unwrap(),
                    overload: FunctionOverloadId::try_new("test-add-bigint").unwrap(),
                    arguments: Box::new([result.clone(), result.clone()]),
                    result: result.clone(),
                },
                conversions: Box::new([
                    Some(JsonPathScalarRecipe {
                        function: FunctionId::try_new("test/widen").unwrap(),
                        overload: FunctionOverloadId::try_new("integer-to-bigint").unwrap(),
                        arguments: Box::new([args[0].unwrap().clone()]),
                        result: result.clone(),
                    }),
                    None,
                ]),
                environment: Box::new([]),
            })),
            value_type: Some(result),
        })
    };
    let bound = bind(
        "JSON_EXISTS(doc, 'strict 1 + -9223372036854775808')",
        &[text()],
        None,
        &mut recipe,
        &mut reject_unexpected_regex,
    )
    .unwrap();
    let nodes = &bound.request.parts().nodes;
    assert_eq!(nodes.len(), 3);
    let JsonPathStep::Literal { value, value_type } = &nodes[1].step else {
        panic!("second argument is original signed literal");
    };
    assert_eq!(value.try_i64().unwrap(), Some(i64::MIN));
    assert_eq!(value.value_type(), value_type);
    assert_eq!(nodes[2].subtree_start, 0);
    assert!(matches!(
        nodes[2].step,
        JsonPathStep::Binary {
            dispatch: JsonPathDispatch::Static(_),
            ..
        }
    ));
}

#[test]
fn json_path_preserves_dynamic_parameters_and_default_argument_guards() {
    let mut recipe = |operation: PathOperation<'_>,
                      args: &[Option<&FunctionValueType>],
                      target: Option<&FunctionValueType>,
                      _: &mut CompileCheckpoints<'_>| {
        assert!(args[0].is_none());
        let (domain, rules, failure) = match operation {
            PathOperation::Binary(JsonPathBinary::Add) => {
                assert_eq!(args[1].unwrap().data_type(), &DataType::Int32);
                (
                    JsonPathTypeDomain::Numeric,
                    JsonPathDispatchRules::Arithmetic,
                    JsonPathDataFailure::Path,
                )
            }
            PathOperation::ValueConversion => {
                assert_eq!(target.unwrap().data_type(), &DataType::Utf8View);
                (
                    JsonPathTypeDomain::ScalarResult,
                    JsonPathDispatchRules::ValueConversion,
                    JsonPathDataFailure::ScalarResult,
                )
            }
            other => panic!("unexpected request: {other:?}"),
        };
        Ok(PathResolution {
            dispatch: dynamic(domain, rules, failure),
            value_type: None,
        })
    };
    let bound = bind(
        "JSON_VALUE(doc, 'lax $P + 1' PASSING '2' FORMAT JSON AS p DEFAULT 'empty' ON EMPTY DEFAULT 'err' ON ERROR)",
        &[text(), text()],
        None,
        &mut recipe,
        &mut reject_unexpected_regex,
    )
    .unwrap();
    assert_eq!(bound.request.control().inputs(), 2);
    assert_eq!(bound.request.control().argument_count(), 4);
    assert_eq!(bound.request.parts().result_type, text());
    assert!(matches!(
        bound.request.parts().nodes[0].step,
        JsonPathStep::Parameter(1)
    ));
    let passing = (1..=4094)
        .map(|i| format!("'2' AS p{i}"))
        .collect::<Vec<_>>()
        .join(",");
    for (defaults, empty, error) in [
        ("", false, false),
        ("DEFAULT 'x' ON EMPTY", true, false),
        ("DEFAULT 'y' ON ERROR", false, true),
        ("DEFAULT 'x' ON EMPTY DEFAULT 'y' ON ERROR", true, true),
    ] {
        let sql = format!("JSON_VALUE(doc, 'lax $.a' PASSING {passing} {defaults})");
        let bound = bind(
            &sql,
            &vec![text(); 4095],
            None,
            &mut recipe,
            &mut reject_unexpected_regex,
        )
        .unwrap();
        let control = bound.request.control();
        assert_eq!(control.inputs(), 4095);
        assert_eq!(control.has_empty_default(), empty);
        assert_eq!(control.has_error_default(), error);
        assert_eq!(
            control.argument_count(),
            4095 + usize::from(empty) + usize::from(error)
        );
    }
}

#[test]
fn json_path_result_policy_keeps_the_final_query_cast_outside_serialization() {
    let binding = ordinary_bind("JSON_QUERY(doc, 'lax $')", &[json()], None).unwrap();
    assert_eq!(binding.request.parts().result_type, json());
    assert!(matches!(
        binding.request.parts().policy,
        JsonPathPolicy::Query {
            output: JsonPathOutput::JsonValue,
            ..
        }
    ));
    let bounded = type_method_result();
    let text_only = ordinary_bind(
        "JSON_QUERY(doc, 'lax $' RETURNING VARCHAR(27) OMIT QUOTES)",
        &[json()],
        Some(&bounded),
    )
    .unwrap();
    assert_eq!(text_only.request.parts().result_type, text());
    assert_eq!(
        text_only.output_coercion,
        Some(bounded.with_nullable(true).unwrap())
    );
    assert!(matches!(
        text_only.request.parts().policy,
        JsonPathPolicy::Query {
            output: JsonPathOutput::Text { omit_quotes: true },
            ..
        }
    ));

    let diagnostic = diagnosis(
        ordinary_bind(
            "JSON_QUERY(doc, 'lax $' WITH UNCONDITIONAL ARRAY WRAPPER KEEP QUOTES)",
            &[text()],
            None,
        )
        .unwrap_err(),
    );
    assert_eq!(diagnostic.kind, PathDiagnosticKind::InvalidFunctionArgument);
}

#[test]
fn json_path_delegates_regex_validation_and_rejects_duplicate_or_unknown_flags() {
    let mut observed = false;
    let mut regex = |pattern: &str, flags: JsonPathRegexFlags, _: &mut CompileCheckpoints<'_>| {
        observed = true;
        assert_eq!(pattern, r#"\p{Greek}+"#);
        assert!(flags.case_insensitive && flags.multi_line);
        assert!(!flags.dot_all && !flags.extended);
        Ok(())
    };
    bind(
        r#"JSON_EXISTS(doc, 'lax $?(@ like_regex "\p{Greek}+" flag "mi")')"#,
        &[text()],
        None,
        &mut reject_unexpected_recipe,
        &mut regex,
    )
    .unwrap();
    assert!(observed);

    for flags in ["ii", "q", "I", "é"] {
        let source = format!(r#"JSON_EXISTS(doc, 'lax $?(@ like_regex "a" flag "{flags}")')"#);
        let diagnostic = diagnosis(ordinary_bind(&source, &[text()], None).unwrap_err());
        assert_eq!(diagnostic.kind, PathDiagnosticKind::InvalidPath);
        assert!(diagnostic.path_span.is_some());
    }
}

#[test]
fn json_path_input_null_shapes_and_type_errors_keep_their_original_slots() {
    let unknown = FunctionValueType::new(DataType::Null, true);
    let bound = ordinary_bind(
        "JSON_EXISTS(doc, 'lax $P' PASSING NULL AS P, NULL FORMAT JSON AS Q)",
        &[text(), unknown.clone(), unknown],
        None,
    )
    .unwrap();
    assert_eq!(
        bound.request.parts().inputs[1].format,
        JsonPathInputFormat::SqlValue
    );
    assert_eq!(
        bound.request.parts().inputs[2].format,
        JsonPathInputFormat::Text
    );

    let sql = "JSON_EXISTS(doc FORMAT JSON ENCODING UTF8, 'strict $')";
    let error = diagnosis(ordinary_bind(sql, &[text()], None).unwrap_err());
    assert_eq!(error.kind, PathDiagnosticKind::TypeMismatch);
    assert_eq!(&sql[error.span.start()..error.span.end()], "doc");

    let sql = "JSON_EXISTS(doc, 'lax $P' PASSING bytes AS P)";
    let typed_inputs = [text(), FunctionValueType::new(DataType::BinaryView, false)];
    let error = diagnosis(ordinary_bind(sql, &typed_inputs, None).unwrap_err());
    assert_eq!(error.kind, PathDiagnosticKind::UnsupportedParameter);
    assert_eq!(&sql[error.span.start()..error.span.end()], "bytes");

    let interval = super::super::helpers::sql_type_to_value_type(
        &novarocks_sql_parser::parser::parse_type("INTERVAL DAY TO SECOND").unwrap(),
        true,
        &Control,
    )
    .unwrap();
    let error = diagnosis(
        ordinary_bind(
            "JSON_VALUE(doc, 'lax $.a' RETURNING INTERVAL DAY TO SECOND)",
            &[text()],
            Some(&interval),
        )
        .unwrap_err(),
    );
    assert_eq!(error.kind, PathDiagnosticKind::TypeMismatch);
}

#[test]
fn json_path_integer_literal_overflow_uses_the_original_syntax_error() {
    let sql = "JSON_EXISTS(doc, 'lax -9223372036854775809')";
    let error = diagnosis(ordinary_bind(sql, &[text()], None).unwrap_err());
    assert_eq!(error.kind, PathDiagnosticKind::Syntax);
    assert_eq!(error.span, Span::new(0, 1));
    assert_eq!(error.path_span, Some(Span::new(4, 24)));
    assert_eq!(
        error.message,
        "Invalid numeric literal: -9223372036854775809"
    );
}
