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

//! Exercise the query prepass before normal name and type resolution.

use super::*;
use novarocks_sql_parser::{Span, ast::SyntaxEq};

fn parse_query(sql: &str) -> Query {
    novarocks_sql_parser::parser::parse_query(sql).expect("typed query should parse")
}

fn inline_function() -> novarocks_sql_parser::ast::FunctionSpecification {
    use novarocks_sql_parser::{SYNTHETIC, ast, build};
    ast::FunctionSpecification {
        name: build::object_name(vec![build::ident("f", false)]).unwrap(),
        parameters: vec![],
        returns: build::simple_type("bigint"),
        characteristics: vec![],
        body: ast::RoutineBody::Sql(ast::ControlStatement::Return(ast::ReturnStatement {
            value: build::integer(1),
            span: SYNTHETIC,
        })),
        span: Span::new(4, 18),
    }
}

#[test]
fn inline_functions_are_rejected_in_every_query_scope_before_catalog_discovery() {
    struct AddFunction;
    impl ast::Fold for AddFunction {
        fn fold_query(&mut self, mut query: Query) -> Query {
            query.functions.push(inline_function());
            query
        }
    }

    // The outer Fold only enters child queries; the root is tested
    // separately. Unknown calls and relations must never win this error.
    for sql in [
        "WITH x AS (SELECT missing_function() FROM missing_table) SELECT * FROM x",
        "SELECT * FROM (SELECT missing_function() FROM missing_table) AS x",
        "SELECT (SELECT missing_function() FROM missing_table)",
        "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT missing_function() FROM missing_table), DESCRIPTOR(a)))",
        "(SELECT missing_function() FROM missing_table) UNION ALL SELECT 2",
    ] {
        let query = novarocks_sql_parser::ast::fold_query(&mut AddFunction, parse_query(sql));
        assert!(query.functions.is_empty());
        let error = preanalyze(query).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression
        );
        assert!(
            error.to_string().contains("Inline functions"),
            "{sql}: {error}"
        );
    }
    let mut query = parse_query("SELECT missing_function() FROM missing_table");
    query.functions.push(inline_function());
    let error = preanalyze(query).unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression
    );
    assert!(error.to_string().contains("Inline functions"));
}

#[test]
fn preserves_original_recursive_body_before_catalog_lookup() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n) SELECT x FROM n",
    );
    let prepared = preanalyze(query.clone()).expect("recursive CTE shape should be admitted");
    assert!(query.syntax_eq(&prepared));
    let with = prepared.with.expect("WITH must remain");
    let definition = recursive_cte_definition(&with.ctes[0]).unwrap().unwrap();
    assert_eq!(definition.steps.len(), 1);
    assert!(set_expr_references_table(definition.steps[0], "n"));
}

#[test]
fn every_definition_of_a_recursive_with_names_its_columns() {
    let position = |sql: &str, name: &str| sql.find(name).expect("the definition is in the text");
    for (sql, name) in [
        (
            "WITH RECURSIVE n AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM n) SELECT x FROM n",
            "n AS",
        ),
        // One without a reference to itself, or without any UNION, needs them too.
        (
            "WITH RECURSIVE a AS (SELECT 1 AS x) SELECT x FROM a",
            "a AS",
        ),
        (
            "WITH RECURSIVE a(x) AS (SELECT 1), b AS (SELECT 2 AS y) SELECT x FROM a",
            "b AS",
        ),
        (
            "SELECT (WITH RECURSIVE a AS (SELECT * FROM missing) SELECT x FROM a)",
            "a AS",
        ),
        // The missing names are reported before the shape of the definition.
        (
            "WITH RECURSIVE n AS (SELECT * FROM n UNION ALL SELECT 1) SELECT * FROM n",
            "n AS",
        ),
    ] {
        let error = preanalyze(parse_query(sql)).expect_err(sql);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::MissingColumnAliases,
            "{sql}"
        );
        assert_eq!(
            error.message(),
            "missing column aliases in recursive WITH query",
            "{sql}"
        );
        let start = position(sql, name);
        assert_eq!(error.span(), Some(Span::new(start, start + 1)), "{sql}");
    }
    for sql in [
        "WITH RECURSIVE a(x) AS (SELECT 1) SELECT x FROM a",
        "WITH a AS (SELECT 1 AS x) SELECT x FROM a",
    ] {
        assert!(preanalyze(parse_query(sql)).is_ok(), "{sql}");
    }
}

#[test]
fn a_recursive_union_by_name_is_refused_before_catalog_lookup() {
    for (sql, operator) in [
        (
            "WITH RECURSIVE n(x) AS (SELECT 1 AS x UNION ALL CORRESPONDING SELECT x + 1 AS x FROM n WHERE x < 3) SELECT x FROM n",
            "UNION ALL CORRESPONDING",
        ),
        (
            "WITH RECURSIVE n(x) AS (SELECT 1 AS x UNION CORRESPONDING SELECT x FROM n UNION ALL SELECT 2) SELECT x FROM n",
            "UNION CORRESPONDING",
        ),
        (
            "WITH RECURSIVE n(x) AS (SELECT 1 AS x INTERSECT CORRESPONDING SELECT x FROM n) SELECT x FROM n",
            "INTERSECT CORRESPONDING",
        ),
    ] {
        let error = preanalyze(parse_query(sql)).expect_err(sql);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnsupportedQueryShape,
            "{sql}"
        );
        assert_eq!(
            error.message(),
            "CORRESPONDING is not supported in a recursive CTE",
            "{sql}"
        );
        let span = error.span().expect("the position of the operator");
        assert_eq!(&sql[span.start()..span.end()], operator, "{sql}");
    }
    for sql in [
        // Neither definition reads itself through the operation.
        "WITH RECURSIVE n(x) AS (SELECT 1 AS x UNION ALL CORRESPONDING SELECT 2 AS x) SELECT x FROM n",
        "WITH RECURSIVE n(x) AS (SELECT 1 AS x UNION ALL CORRESPONDING SELECT 2 AS x UNION ALL SELECT x + 1 FROM n WHERE x < 3) SELECT x FROM n",
    ] {
        assert!(preanalyze(parse_query(sql)).is_ok(), "{sql}");
    }
}

#[test]
fn recursive_anchor_self_reference_fails_before_catalog_lookup() {
    let query =
        parse_query("WITH RECURSIVE n(x) AS (SELECT * FROM n UNION ALL SELECT 1) SELECT * FROM n");
    let error = preanalyze(query).expect_err("recursive anchor must be rejected");
    assert_eq!(error.message(), "unknown table: n");
}

#[test]
fn recursive_anchor_nested_predicate_self_reference_fails_before_catalog_lookup() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 WHERE 1 IN (SELECT 1 FROM n) UNION ALL SELECT 2) SELECT * FROM n",
    );
    let error = preanalyze(query).expect_err("recursive nested predicate must be rejected");
    assert_eq!(error.message(), "unknown table: n");
}

#[test]
fn recursive_anchor_nested_with_cte_body_self_reference_fails_before_catalog_lookup() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 WHERE EXISTS (WITH x AS (SELECT * FROM n) SELECT 1 FROM x) UNION ALL SELECT 2) SELECT * FROM n",
    );
    let error = preanalyze(query).expect_err("recursive nested CTE body must be rejected");
    assert_eq!(error.message(), "unknown table: n");
}

#[test]
fn recursive_anchor_nested_same_name_with_shadows_outer_cte() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 WHERE EXISTS (WITH n AS (SELECT 1) SELECT 1 FROM n) UNION ALL SELECT 2) SELECT * FROM n",
    );
    assert!(preanalyze(query).is_ok());
}

#[test]
fn recognizes_outer_reference_before_nested_same_name_cte() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE EXISTS (WITH x AS (SELECT * FROM n), n AS (SELECT 1) SELECT 1 FROM x)) SELECT x FROM n",
    );
    let query = preanalyze(query).expect("recursive CTE should be admitted");
    let with = query.with.expect("WITH must remain");
    assert!(set_expr_references_table(
        with.ctes[0].query.body.as_ref(),
        "n"
    ));
}

#[test]
fn recognizes_recursive_reference_inside_predicate_subquery() {
    let query = parse_query(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE EXISTS (SELECT 1 FROM n)) SELECT x FROM n",
    );
    let query = preanalyze(query).expect("recursive CTE should be admitted");
    let with = query.with.expect("WITH must remain");
    assert!(set_expr_references_table(
        with.ctes[0].query.body.as_ref(),
        "n"
    ));
}

#[test]
fn preserves_recursive_syntax_inside_expression_subquery() {
    let query = parse_query(
        "SELECT EXISTS (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n) SELECT x FROM n)",
    );
    let query = preanalyze(query).expect("recursive expression subquery should be admitted");
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
        panic!("expected EXISTS predicate");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let Expr::Exists(exists) = &projection_column.expression else {
        panic!("expected EXISTS predicate");
    };
    let Expr::Subquery(subquery) = &exists.subquery else {
        panic!("EXISTS query wrapper")
    };
    let with = subquery
        .query
        .with
        .as_ref()
        .expect("nested WITH must remain");
    assert!(set_expr_references_table(
        with.ctes[0].query.body.as_ref(),
        "n"
    ));
}

#[test]
fn removes_only_bare_top_level_dual() {
    let query = preanalyze(parse_query("SELECT 1 FROM dual")).expect("prepass");
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(select.from.is_none());

    let query = preanalyze(parse_query("SELECT 1 FROM dual WHERE 1 = 1")).expect("prepass");
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(select.from.is_some());
}

#[test]
fn inner_join_keeps_constraint_during_prepass() {
    let query = novarocks_sql_parser::parser::parse_query("SELECT * FROM a JOIN b ON a.id = b.id")
        .expect("parse an inner join");
    let query = preanalyze(query).expect("prepass");
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let Some(ast::Relation::Join(join)) = &select.from else {
        panic!("expected join");
    };
    assert_eq!(join.kind, ast::JoinType::Inner);
    assert!(matches!(join.criteria, Some(ast::JoinCriteria::On(_))));
}
