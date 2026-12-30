// SPDX-License-Identifier: Apache-2.0

use novarocks_functions::FunctionBundleContributor;
use novarocks_functions::testkit::bundle_metadata;
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlAnalyzeOutput, SqlCompileControl, SqlCompileError};
use novarocks_sql::testkit::NoCatalog;
use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast::{Query, Relation, SetExpr, TableFunctionArgumentValue};
use novarocks_sql_parser::parser::parse_query;
use novarocks_user_error::ErrorPhase;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Aggregate, Collection, Conversion, Json, Numeric, Temporal, Value};

fn analyze(
    query: Query,
    bundles: &[&dyn FunctionBundleContributor],
) -> Result<SqlAnalyzeOutput, SqlCompileError> {
    analyze_query(
        query,
        &NoCatalog,
        &bundle_metadata(bundles),
        SqlCompileControl::unbounded(),
    )
}

fn assert_unsupported(query: Query, source: &str) -> (AnalyzeError, Span) {
    let error = match analyze(
        query,
        &[&Numeric, &Collection, &Temporal, &Value, &Conversion, &Json],
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{source}: expected an analysis error, got {error:?}"),
        Ok(_) => panic!("{source}: query reached analysis success"),
    };
    assert_eq!(
        error.kind(),
        AnalyzeErrorKind::UnsupportedExpression,
        "{source}: {error}"
    );
    let span = error
        .span()
        .expect("source range of the rejecting AST node");
    assert!(
        source
            .get(span.start()..span.end())
            .is_some_and(|text| !text.trim().is_empty()),
        "{source}: {span:?}",
    );
    let user_error = error.to_user_error(Some(source));
    assert_eq!(user_error.phase(), ErrorPhase::Analyze);
    assert_eq!(
        user_error.code().as_str(),
        "sql.analyze.unsupported_expression"
    );
    assert_eq!(
        user_error.location(),
        Some(&span.to_user_error_location(source)),
    );
    (error, span)
}

#[test]
fn admitted_table_function_rejects_unimplemented_argument_profiles() {
    for source in [
        "WITH x(x) AS (VALUES 1) SELECT * FROM TABLE (sequence(TABLE(x)))",
        "SELECT * FROM TABLE (sequence(DESCRIPTOR(x)))",
        "SELECT * FROM TABLE (sequence(1, 2 COPARTITION (x, x)))",
    ] {
        let query = parse_query(source).unwrap_or_else(|error| panic!("{source}: {error:?}"));
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{source}: expected a SELECT");
        };
        let mut relation = select.from.as_ref().expect("a FROM relation");
        while let Relation::Aliased(alias) = relation {
            relation = alias.relation.as_ref();
        }
        let Relation::TableFunction(node) = relation else {
            panic!("{source}: expected a table function");
        };
        assert!(
            !node.copartitioning.is_empty()
                || node.arguments.iter().any(|argument| {
                    !matches!(argument.value, TableFunctionArgumentValue::Expression(_))
                }),
            "{source}: expected table arguments, descriptors or copartitioning",
        );
        let owner_span = node.span;
        let (error, span) = assert_unsupported(query, source);
        assert_eq!(
            error.message(),
            "table function argument profile is not supported",
            "{source}"
        );
        assert_eq!(span, owner_span, "{source}");
    }
}

#[test]
fn values_inputs_expose_the_nested_pattern_and_set_operation_gates() {
    // The canonical pattern samples use a window operation, which has a
    // separate outer gate. A plain function reaches the actual frame gate.
    for (source, reason) in [
        (
            "VALUES sum(1) OVER (ROWS CURRENT ROW PATTERN (A))",
            "pattern recognition in window frames is not supported",
        ),
        (
            "VALUES 1 UNION CORRESPONDING BY (x) VALUES 2",
            "CORRESPONDING set operations are not supported",
        ),
        (
            "SELECT * FROM (VALUES 1) AS facts(x) MATCH_RECOGNIZE (MEASURES first(A.x) AS y PATTERN (A) DEFINE A AS TRUE)",
            "FIRST function in pattern recognition context is not yet supported",
        ),
    ] {
        let query = parse_query(source).unwrap_or_else(|error| panic!("{source}: {error:?}"));
        let (error, _) = assert_unsupported(query, source);
        assert!(
            error.message().contains(reason),
            "{source}: expected {reason:?}, got {error}",
        );
    }
}

#[test]
fn unsupported_relations_in_unused_definitions_are_refused_before_table_lookup() {
    let source = "WITH unused AS (SELECT 1 FROM missing_inner, (VALUES 1) AS facts(x) \
        CROSS JOIN NEAREST (FROM facts MATCH x > 0)) SELECT 1 FROM missing_outer";
    let (error, _) = assert_unsupported(parse_query(source).unwrap(), source);
    assert!(
        error.message().contains("NEAREST is not supported"),
        "{error}"
    );
}

#[test]
fn adjacent_values_with_supported_type_and_plain_window_still_analyze() {
    for source in [
        "VALUES CAST(NULL AS ARRAY(INTEGER))",
        "SELECT SUM(x) OVER (ROWS CURRENT ROW) FROM (VALUES 1) AS facts(x)",
    ] {
        let query = parse_query(source).unwrap();
        assert!(analyze(query, &[&Aggregate]).is_ok(), "{source}");
    }
}
