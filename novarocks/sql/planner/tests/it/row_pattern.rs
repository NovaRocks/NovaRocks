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
//! MATCH_RECOGNIZE: its names, its errors and the plan below its projection.

use arrow::datatypes::{DataType, Field};
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::{NodeKind, PhysicalNode, PhysicalPlan, RowPatternSpec};
use novarocks_scalar_types::{
    RowPatternExtent, RowPatternLabel, RowPatternNavigation, RowPatternOutput,
    RowPatternQuantifier, RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind as Kind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Aggregate, Collection, Conversion, Json, Numeric, Value, Window};

/// Plans over `t(a bigint, b bigint)`.
#[track_caller]
fn plan(sql: &str) -> PhysicalPlan {
    let fields = ["a", "b"].map(|name| Field::new(name, DataType::Int64, true));
    sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value, Conversion],
        sql,
        &fields,
    )
    .plan()
    .clone()
}

fn nodes(plan: &PhysicalPlan) -> impl Iterator<Item = &PhysicalNode> {
    plan.fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
}

fn patterns(plan: &PhysicalPlan) -> Vec<&RowPatternSpec> {
    nodes(plan)
        .filter_map(|node| match &node.kind {
            NodeKind::RowPattern(spec) => Some(spec),
            _ => None,
        })
        .collect()
}

fn names(plan: &PhysicalPlan) -> Vec<String> {
    let port = plan.result_port().unwrap();
    port.fields.iter().map(|it| it.name.to_string()).collect()
}

#[test]
fn the_result_is_the_keys_and_then_the_measures() {
    for (body, expected) in [
        (
            "PARTITION BY a MEASURES A.b AS x, b AS y PATTERN (A) DEFINE A AS true",
            vec!["a", "x", "y"],
        ),
        // Repeated names are only ambiguous to a reader of the result.
        (
            "PARTITION BY a, a MEASURES b AS x, b AS x PATTERN (A) DEFINE A AS true",
            vec!["a", "a", "x", "x"],
        ),
        ("PARTITION BY a PATTERN (A) DEFINE A AS true", vec!["a"]),
    ] {
        let plan = plan(&format!("SELECT * FROM t MATCH_RECOGNIZE ({body})"));
        let names = names(&plan);
        let names = names.iter().map(|name| name.to_lowercase());
        assert_eq!(names.collect::<Vec<_>>(), expected, "{body}");
    }
    // The alias belongs to the matches, not to their input.
    let plan = plan(
        "SELECT m.p FROM t MATCH_RECOGNIZE (PARTITION BY a MEASURES A.b AS x
         PATTERN (A) DEFINE A AS true) AS m(p, q)",
    );
    assert_eq!(names(&plan), ["m.p"]);
}

/// Keys come first, each as often as it is written. The rest of the input
/// follows the measures.
#[test]
fn every_returned_row_brings_the_whole_input() {
    for (body, expected) in [
        (
            "PARTITION BY a ORDER BY b MEASURES A.b AS x ALL ROWS PER MATCH",
            vec!["a", "b", "x"],
        ),
        (
            "PARTITION BY b MEASURES 1 AS x ALL ROWS PER MATCH",
            vec!["b", "x", "a"],
        ),
        (
            "ORDER BY b, a, b DESC ALL ROWS PER MATCH",
            vec!["b", "a", "b"],
        ),
        ("ALL ROWS PER MATCH", vec!["a", "b"]),
        ("PARTITION BY b ORDER BY a ONE ROW PER MATCH", vec!["b"]),
    ] {
        let plan = plan(&format!(
            "SELECT * FROM t MATCH_RECOGNIZE ({body} PATTERN (A) DEFINE A AS true)"
        ));
        let names = names(&plan);
        let names = names.iter().map(|name| name.to_lowercase());
        assert_eq!(names.collect::<Vec<_>>(), expected, "{body}");
    }
}

#[test]
fn the_output_clause_and_the_match_values_reach_the_plan() {
    for (clause, output) in [
        ("", RowPatternOutput::OneRow),
        ("ONE ROW PER MATCH", RowPatternOutput::OneRow),
        ("ALL ROWS PER MATCH", RowPatternOutput::AllRowsShowEmpty),
        (
            "ALL ROWS PER MATCH SHOW EMPTY MATCHES",
            RowPatternOutput::AllRowsShowEmpty,
        ),
        (
            "ALL ROWS PER MATCH OMIT EMPTY MATCHES",
            RowPatternOutput::AllRows,
        ),
        (
            "ALL ROWS PER MATCH WITH UNMATCHED ROWS",
            RowPatternOutput::AllRowsWithUnmatched,
        ),
    ] {
        let plan = plan(&format!(
            "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
             MEASURES classifier() AS c, CLASSIFIER(U) AS u, match_number() AS n, 1 AS one
             {clause} PATTERN (A B) SUBSET U = (A, B)
             DEFINE B AS CLASSIFIER(A) = 'A' AND MATCH_NUMBER() < 9)"
        ));
        let [spec] = patterns(&plan)[..] else {
            panic!("one row pattern");
        };
        assert_eq!(spec.output, output, "{clause}");
        let sources = |reads: &[RowPatternRead<_, _>]| {
            let sources = reads
                .iter()
                .map(|it| (it.source, it.navigation.labels.len()));
            sources.collect::<Vec<_>>()
        };
        // A constant measure of an unmatched row shares the number.
        assert_eq!(
            sources(&spec.measures),
            [
                (RowPatternSource::Classifier, 0),
                (RowPatternSource::Classifier, 2),
                (RowPatternSource::MatchNumber, 0),
            ],
            "{clause}"
        );
        assert_eq!(
            sources(&spec.reads),
            [
                (RowPatternSource::Classifier, 1),
                (RowPatternSource::MatchNumber, 0)
            ]
        );
    }
}

#[test]
fn reads_are_shared_and_unused_measures_are_dropped() {
    let sql = |columns: &str| {
        format!(
            "SELECT {columns} FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
             MEASURES A.b AS x, A.b + B.b AS y, b AS z
             PATTERN (A B) DEFINE A AS b > 1 AND b < 9, B AS B.b > A.b)"
        )
    };
    let all = plan(&sql("*"));
    let [spec] = patterns(&all)[..] else {
        panic!("one row pattern");
    };
    // A.b, B.b and the current b.
    assert_eq!(spec.measures.len(), 3);
    // The same three reads, whichever condition uses them.
    assert_eq!(spec.reads.len(), 3);
    assert_eq!(spec.definitions.len(), 2);
    let one = plan(&sql("x"));
    let [spec] = patterns(&one)[..] else {
        panic!("one row pattern");
    };
    assert_eq!((spec.measures.len(), spec.reads.len()), (1, 3));
    let none = plan(&sql("count(*)"));
    let [spec] = patterns(&none)[..] else {
        panic!("one row pattern");
    };
    assert!(spec.measures.is_empty());
}

#[test]
fn the_pattern_keeps_its_grouping_and_its_preferences() {
    let label = |ordinal| RowPatternTerm::Label(RowPatternLabel::new(ordinal));
    let quantified = |at_least, at_most, greedy| {
        RowPatternTerm::Quantified(RowPatternQuantifier {
            at_least,
            at_most,
            greedy,
        })
    };
    let plan = plan(
        "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
         MEASURES U.b AS u
         AFTER MATCH SKIP TO U
         PATTERN (^ (A | B)+? PERMUTE(C, A?){2,} () D{,3} $)
         SUBSET U = (C, A, C)
         DEFINE D AS U.b < b)",
    );
    let [spec] = patterns(&plan)[..] else {
        panic!("one row pattern");
    };
    let terms = [
        RowPatternTerm::PartitionStart,
        label(0),
        label(1),
        RowPatternTerm::Alternation(2),
        quantified(1, None, false),
        label(2),
        label(0),
        quantified(0, Some(1), true),
        RowPatternTerm::Permutation(2),
        quantified(2, None, true),
        RowPatternTerm::Empty,
        label(3),
        quantified(0, Some(3), true),
        RowPatternTerm::PartitionEnd,
        RowPatternTerm::Concatenation(6),
    ];
    assert_eq!(spec.pattern.terms(), terms);
    // A subset is its variables, whatever their order and number.
    let subset: Box<[_]> = [0, 2].map(RowPatternLabel::new).into();
    assert_eq!(spec.measures[0].navigation.labels, subset);
    assert!(spec.reads.iter().any(|it| it.navigation.labels == subset));
    assert_eq!(spec.skip, RowPatternSkip::ToLast(subset));
}

/// A filter on the matches would change which rows can match.
#[test]
fn a_filter_on_the_matches_stays_above_them() {
    let plan = plan(
        "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b MEASURES A.b AS x
         PATTERN (A B) DEFINE A AS true) WHERE a = 1 AND x > 2",
    );
    let pattern = nodes(&plan)
        .find(|node| matches!(node.kind, NodeKind::RowPattern(_)))
        .unwrap();
    let fragment = plan
        .fragments()
        .values()
        .find(|fragment| fragment.nodes().contains_key(&pattern.id))
        .unwrap();
    let mut below = pattern.inputs.to_vec();
    while let Some(id) = below.pop() {
        let node = &fragment.nodes()[&id];
        assert!(!matches!(node.kind, NodeKind::Filter { .. }));
        below.extend(node.inputs.iter());
    }
    assert!(nodes(&plan).any(|node| matches!(node.kind, NodeKind::Filter { .. })));
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    match analyze_query(
        parse_query(sql).unwrap(),
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[
            &Aggregate,
            &Collection,
            &Conversion,
            &Json,
            &Numeric,
            &Value,
            &Window,
        ]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: {error}"),
        Ok(_) => panic!("{sql}: analysis succeeded"),
    }
}

#[track_caller]
fn check_rejection(sql: &str, kind: Kind, message: &str, text: &str) {
    let error = rejection(sql);
    assert_eq!(error.kind(), kind, "{sql}: {error}");
    assert!(error.message().contains(message), "{sql}: {error}");
    let span = error.span().unwrap();
    assert_eq!(&sql[span.start()..span.end()], text, "{sql}: {error}");
}

/// Kinds and messages observed in Trino 484.
#[test]
fn the_first_mistake_is_reported_at_its_own_text() {
    for (body, kind, message, text) in [
        (
            "PARTITION BY g + 1 PATTERN (A) DEFINE A AS true",
            Kind::InvalidColumnReference,
            "Expected column reference. Actual: (g + 1)",
            "g + 1",
        ),
        (
            "PARTITION BY 1 PATTERN (A) DEFINE A AS true",
            Kind::InvalidColumnReference,
            "Expected column reference. Actual: 1",
            "1",
        ),
        (
            "PARTITION BY z PATTERN (A) DEFINE A AS true",
            Kind::UnknownColumn,
            "Column z is not present in the input relation",
            "z",
        ),
        (
            "PARTITION BY g ORDER BY z PATTERN (A) DEFINE A AS true",
            Kind::UnknownColumn,
            "Column z is not present in the input relation",
            "z",
        ),
        (
            "ORDER BY m MEASURES g AS g PATTERN (A) DEFINE A AS true",
            Kind::TypeMismatch,
            "is not orderable, and therefore cannot be used in ORDER BY",
            "m",
        ),
        (
            "PARTITION BY g PATTERN (A B) DEFINE C AS true",
            Kind::InvalidLabel,
            "defined variable: C is not a primary pattern variable",
            "C",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS true, a AS false",
            Kind::InvalidLabel,
            "pattern variable with name: a is defined twice",
            "a",
        ),
        // A quoted name keeps its case, so this is another variable.
        (
            "PARTITION BY g PATTERN (A) DEFINE \"a\" AS true",
            Kind::InvalidLabel,
            "defined variable: a is not a primary pattern variable",
            "\"a\"",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS x",
            Kind::TypeMismatch,
            "Expression defining a label must be boolean (actual type: integer)",
            "x",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS NULL",
            Kind::TypeMismatch,
            "Expression defining a label must be boolean (actual type: unknown)",
            "NULL",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS t.x > 1",
            Kind::UnknownColumn,
            "Column 't.x' cannot be resolved",
            "t.x",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS A.y > 1",
            Kind::UnknownColumn,
            "Column y prefixed with label A cannot be resolved",
            "A.y",
        ),
        (
            "PARTITION BY g PATTERN (A) DEFINE A AS A.x.y > 1",
            Kind::UnknownColumn,
            "Column x.y prefixed with label A cannot be resolved",
            "A.x.y",
        ),
        (
            "MEASURES row_number() OVER () AS n PATTERN (A) DEFINE A AS true",
            Kind::NestedWindow,
            "Cannot nest window functions",
            "row_number() OVER ()",
        ),
        (
            "MEASURES try(x) AS n PATTERN (A) DEFINE A AS true",
            Kind::UnsupportedExpression,
            "TRY expression in pattern recognition context is not yet supported",
            "try(x)",
        ),
        (
            "MEASURES filter(ARRAY[1], y -> y > 0) AS n PATTERN (A) DEFINE A AS true",
            Kind::UnsupportedExpression,
            "Lambda expression in pattern recognition context is not yet supported",
            "y -> y > 0",
        ),
        // The nested pattern is refused before the subquery around it.
        (
            "MEASURES (SELECT 1 FROM t MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS true)) AS n
             PATTERN (A) DEFINE A AS true",
            Kind::NestedRowPatternRecognition,
            "nested row pattern recognition in row pattern recognition",
            "t MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS true)",
        ),
        (
            "PARTITION BY g PATTERN (A{0}) DEFINE A AS true",
            Kind::NumericOutOfRange,
            "Pattern quantifier upper bound must be greater than or equal to 1",
            "{0}",
        ),
        (
            "PARTITION BY g PATTERN (A{3,2}) DEFINE A AS true",
            Kind::InvalidRange,
            "Pattern quantifier lower bound must not exceed upper bound",
            "{3,2}",
        ),
        (
            "PARTITION BY g PATTERN (A{2147483648,}) DEFINE A AS true",
            Kind::NumericOutOfRange,
            "Pattern quantifier lower bound must not exceed 2147483647",
            "{2147483648,}",
        ),
        (
            "PARTITION BY g PATTERN (A) SUBSET a = (A) DEFINE A AS true",
            Kind::InvalidLabel,
            "union pattern variable name: a is a duplicate of primary pattern variable name",
            "a",
        ),
        (
            "PARTITION BY g PATTERN (A) SUBSET u = (A), U = (A) DEFINE A AS true",
            Kind::InvalidLabel,
            "union pattern variable name: U is declared twice",
            "U",
        ),
        (
            "PARTITION BY g PATTERN (A) SUBSET U = (A), V = (u) DEFINE A AS true",
            Kind::InvalidLabel,
            "subset element: u is not a primary pattern variable",
            "u",
        ),
        (
            "PARTITION BY g PATTERN (A) SUBSET U = (A) DEFINE U AS true",
            Kind::InvalidLabel,
            "defined variable: U is not a primary pattern variable",
            "U",
        ),
        (
            "PARTITION BY g AFTER MATCH SKIP TO FIRST Z PATTERN (A) DEFINE A AS true",
            Kind::InvalidLabel,
            "Z is not a primary or union pattern variable",
            "Z",
        ),
        (
            "ALL ROWS PER MATCH WITH UNMATCHED ROWS PATTERN (A {- B -}) DEFINE A AS true",
            Kind::InvalidRowPattern,
            "Pattern exclusion syntax is not allowed when ALL ROWS PER MATCH WITH UNMATCHED ROWS is specified",
            "{- B -}",
        ),
        (
            "MEASURES CLASSIFIER(\"a\") AS c PATTERN (A) DEFINE A AS true",
            Kind::InvalidFunctionArgument,
            "a is not a primary pattern variable or subset name",
            "\"a\"",
        ),
        (
            "MEASURES CLASSIFIER(A.x) AS c PATTERN (A) DEFINE A AS true",
            Kind::TypeMismatch,
            "CLASSIFIER function argument should be primary pattern variable or subset name",
            "A.x",
        ),
        (
            "MEASURES CLASSIFIER(A, A) AS c PATTERN (A) DEFINE A AS true",
            Kind::InvalidFunctionArgument,
            "CLASSIFIER pattern recognition function takes no arguments or 1 argument",
            "CLASSIFIER(A, A)",
        ),
        (
            "MEASURES MATCH_NUMBER(1) AS n PATTERN (A) DEFINE A AS true",
            Kind::InvalidFunctionArgument,
            "MATCH_NUMBER pattern recognition function takes no arguments",
            "MATCH_NUMBER(1)",
        ),
        (
            "MEASURES CLASSIFIER(DISTINCT A) AS c PATTERN (A) DEFINE A AS true",
            Kind::InvalidPatternRecognitionFunction,
            "Cannot use DISTINCT with classifier pattern recognition function",
            "CLASSIFIER(DISTINCT A)",
        ),
        (
            "MEASURES CLASSIFIER() FILTER (WHERE true) AS c PATTERN (A) DEFINE A AS true",
            Kind::InvalidPatternRecognitionFunction,
            "Cannot use FILTER with classifier pattern recognition function",
            "CLASSIFIER() FILTER (WHERE true)",
        ),
        (
            "MEASURES FINAL MATCH_NUMBER() AS n PATTERN (A) DEFINE A AS true",
            Kind::InvalidProcessingMode,
            "FINAL semantics is not supported with match_number pattern recognition function",
            "FINAL",
        ),
        (
            "MEASURES CLASSIFIER() OVER () AS c PATTERN (A) DEFINE A AS true",
            Kind::NestedWindow,
            "Cannot nest window functions or row pattern measures",
            "CLASSIFIER() OVER ()",
        ),
        (
            "MEASURES \"CLASSIFIER\"() AS c PATTERN (A) DEFINE A AS true",
            Kind::UnknownFunction,
            "",
            "\"CLASSIFIER\"()",
        ),
        (
            "PARTITION BY g SEEK PATTERN (A) DEFINE A AS true",
            Kind::UnsupportedExpression,
            "Pattern search modifier: SEEK is not allowed in MATCH_RECOGNIZE clause",
            "SEEK",
        ),
    ] {
        let sql = format!(
            "WITH t(g, x, m) AS (VALUES (1, 1, MAP(ARRAY[1], ARRAY[1])))
             SELECT * FROM t MATCH_RECOGNIZE ({body})"
        );
        check_rejection(&sql, kind, message, text);
    }
}

#[test]
fn the_input_and_the_result_are_checked_as_relations() {
    let pattern = "t MATCH_RECOGNIZE (PATTERN (A) DEFINE A AS true)";
    check_rejection(
        &format!("WITH t(g) AS (VALUES 1) SELECT * FROM {pattern}"),
        Kind::TableHasNoColumns,
        "pattern recognition output table has no columns",
        pattern,
    );
    check_rejection(
        &format!("WITH t(g, G) AS (VALUES (1, 2)) SELECT 1 FROM {pattern}"),
        Kind::AmbiguousName,
        "ambiguous column: G in row pattern input relation",
        "t",
    );
    // An outer column has no row in the match.
    check_rejection(
        "SELECT * FROM (VALUES 1) o(k) CROSS JOIN LATERAL (
             SELECT * FROM (VALUES 1) t(x)
             MATCH_RECOGNIZE (MEASURES k AS n PATTERN (A) DEFINE A AS true))",
        Kind::UnsupportedExpression,
        "Reference to column 'k' from outer scope not allowed in this context",
        "k",
    );
}

/// Kinds and messages observed in Trino 484.
#[test]
fn a_navigation_or_an_aggregate_names_one_place_in_the_match() {
    for (measure, kind, message, text) in [
        (
            "LAST(1)",
            Kind::InvalidArgument,
            "Pattern navigation function 'LAST' must contain at least one column reference or CLASSIFIER()",
            "LAST(1)",
        ),
        (
            "FIRST(A.x + B.x)",
            Kind::InvalidArgument,
            "All labels and classifiers inside the call to 'first' must match",
            "FIRST(A.x + B.x)",
        ),
        (
            "PREV(x, y)",
            Kind::InvalidFunctionArgument,
            "prev pattern recognition navigation function requires a number as the second argument",
            "PREV(x, y)",
        ),
        (
            "NEXT(x, 2147483648)",
            Kind::NumericOutOfRange,
            "The second argument of next pattern recognition navigation function must not exceed 2147483647 (actual: 2147483648)",
            "NEXT(x, 2147483648)",
        ),
        (
            "LAST(PREV(x))",
            Kind::InvalidNavigationNesting,
            "Cannot nest prev pattern navigation function inside last pattern navigation function",
            "PREV(x)",
        ),
        (
            "PREV(LAST(x) + 1)",
            Kind::InvalidNavigationNesting,
            "Immediate nesting is required for pattern navigation functions",
            "LAST(x)",
        ),
        (
            "LAST(sum(x))",
            Kind::NestedAggregation,
            "Cannot nest sum aggregate function inside last function",
            "sum(x)",
        ),
        (
            "sum(count(x))",
            Kind::NestedAggregation,
            "Cannot nest count aggregate function inside sum function",
            "count(x)",
        ),
        (
            "sum(LAST(x))",
            Kind::InvalidNavigationNesting,
            "Cannot nest last pattern navigation function inside sum function",
            "LAST(x)",
        ),
        (
            "sum(A.x + x)",
            Kind::InvalidArgument,
            "All labels and classifiers inside the call to 'sum' must match",
            "sum(A.x + x)",
        ),
        (
            "sum(DISTINCT x)",
            Kind::UnsupportedExpression,
            "Cannot use DISTINCT with sum aggregate function in pattern recognition context",
            "sum(DISTINCT x)",
        ),
        (
            "sum(x) FILTER (WHERE x > 1)",
            Kind::UnsupportedExpression,
            "Cannot use FILTER with sum aggregate function in pattern recognition context",
            "sum(x) FILTER (WHERE x > 1)",
        ),
        (
            "array_agg(x ORDER BY x)",
            Kind::UnsupportedExpression,
            "Cannot use ORDER BY with array_agg aggregate function in pattern recognition context",
            "array_agg(x ORDER BY x)",
        ),
        (
            "sum(A.*)",
            Kind::InvalidFunctionArgument,
            "label.* syntax is only supported as the only argument of row pattern count function",
            "A.*",
        ),
        (
            "count(x.*)",
            Kind::InvalidFunctionArgument,
            "X is not a primary pattern variable or subset name",
            "x.*",
        ),
        (
            "RUNNING abs(x)",
            Kind::InvalidProcessingMode,
            "RUNNING semantics is supported only for FIRST(), LAST() and aggregation functions. Actual: abs",
            "RUNNING",
        ),
    ] {
        let sql = format!(
            "SELECT * FROM (VALUES (1, 1)) t(x, y)
             MATCH_RECOGNIZE (MEASURES {measure} AS m PATTERN (A B) DEFINE A AS true)"
        );
        check_rejection(&sql, kind, message, text);
    }
    check_rejection(
        "SELECT * FROM (VALUES 1) t(x) MATCH_RECOGNIZE (MEASURES 1 AS m
         PATTERN (A) DEFINE A AS FINAL sum(x) > 1)",
        Kind::InvalidProcessingMode,
        "FINAL semantics is not supported in DEFINE clause",
        "FINAL",
    );
}

#[test]
fn an_aggregate_reads_each_row_that_its_variables_select() {
    let plan = plan(
        "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
         MEASURES sum(U.b) AS s, FINAL sum(U.b + 1) AS f, RUNNING sum(U.b) AS r,
                  count(*) AS n, count(A.*) AS c
         ALL ROWS PER MATCH
         PATTERN (A B+) SUBSET U = (B, A) DEFINE B AS sum(b) < 9 AND count(A.*) = 1)",
    );
    let [spec] = patterns(&plan)[..] else {
        panic!("one row pattern");
    };
    let [a, b] = [0, 1].map(RowPatternLabel::new);
    let folds = spec.folds.iter();
    let folds = folds.map(|fold| (&*fold.labels, fold.extent));
    // RUNNING is the default, and so those two share a result.
    let expected: [(&[_], _); 6] = [
        (&[], RowPatternExtent::Attempt),
        (&[a], RowPatternExtent::Attempt),
        (&[a, b], RowPatternExtent::Running),
        (&[a, b], RowPatternExtent::Whole),
        (&[], RowPatternExtent::Running),
        (&[a], RowPatternExtent::Running),
    ];
    assert_eq!(folds.collect::<Vec<_>>(), expected);
    // Every call that needs a value needs b of the row it takes in.
    let [row] = &*spec.rows else {
        panic!("one value of a row: {:?}", spec.rows);
    };
    assert_eq!(row.navigation, RowPatternNavigation::current());
    assert!(spec.reads.is_empty() && spec.measures.is_empty());
}

/// An aggregate is an ordinary function, so its name may take quotes.
#[test]
fn an_aggregate_name_ignores_quotes_and_the_builtin_schema() {
    let folds = |count: &str, sum: &str| {
        let plan = plan(&format!(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY b
             MEASURES {count}(A.*) AS n, FINAL {sum}(A.b) AS s
             ALL ROWS PER MATCH PATTERN (A+) DEFINE A AS {sum}(b) < 9)"
        ));
        let [spec] = patterns(&plan)[..] else {
            panic!("one row pattern");
        };
        let folds = spec.folds.iter();
        folds
            .map(|fold| (fold.labels.to_vec(), fold.extent))
            .collect::<Vec<_>>()
    };
    let expected = folds("count", "sum");
    assert_eq!(expected.len(), 3);
    assert_eq!(folds("\"Count\"", "\"SUM\""), expected);
    assert_eq!(
        folds("system.builtin.count", "system.builtin.sum"),
        expected
    );
}

/// The value of a subquery belongs to the input, so a match can navigate to it.
#[test]
fn a_subquery_becomes_a_column_of_the_input() {
    let plan = plan(
        "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
         MEASURES (SELECT max(b) FROM t) AS s
         PATTERN (A B) DEFINE B AS b IN (SELECT a FROM t))",
    );
    let [spec] = patterns(&plan)[..] else {
        panic!("one row pattern");
    };
    assert_eq!((spec.reads.len(), spec.measures.len()), (1, 1));
    let source = |read: &RowPatternRead<_, _>| read.source.input().unwrap();
    assert_ne!(source(&spec.reads[0]), source(&spec.measures[0]));

    let correlated = "SELECT * FROM (VALUES 1) t(x) MATCH_RECOGNIZE (MEASURES (SELECT x) AS s
         PATTERN (A) DEFINE A AS true)";
    let error = rejection(correlated);
    assert_eq!(error.kind(), Kind::UnsupportedExpression, "{error}");
}

#[test]
fn quantified_pattern_operands_read_the_input_but_the_right_query_cannot() {
    let plan = plan(
        "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b
         MEASURES b = ANY (SELECT a FROM t) AS found
         PATTERN (A) DEFINE A AS true)",
    );
    let [spec] = patterns(&plan)[..] else {
        panic!("one row pattern");
    };
    assert_eq!(spec.measures.len(), 1);
    assert!(spec.measures[0].source.input().is_some());

    let error = rejection(
        "SELECT * FROM (VALUES 1) t(x) MATCH_RECOGNIZE (
         MEASURES 1 > ALL (SELECT x) AS s PATTERN (A) DEFINE A AS true)",
    );
    assert_eq!(error.kind(), Kind::UnsupportedExpression, "{error}");
}
