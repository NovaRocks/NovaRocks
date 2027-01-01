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

//! Inspect the analyzer's typed nodes and literal bindings before logical lowering.

use super::super::analyze;
use super::{BinOp, TypedExpr, string_literal_expr};
use crate::analysis::{ExprKind, LiteralValue, QueryBody};
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::catalog::PlannerTableProvider;
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector,
};
use arrow::datatypes::DataType;
use novarocks_sql_parser::ast;
use std::num::{NonZeroU32, NonZeroU64};

use crate::testkit::EmptyCatalog;

struct BigintOffsetCatalog;

impl PlannerTableProvider for BigintOffsetCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        if table != "offsets" {
            return Err(format!("table not found: {table}"));
        }
        let planner = crate::planner::table::TableDef {
            name: table.to_string(),
            columns: vec![novarocks_catalog_types::schema::ColumnDef {
                name: "offset".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new(
                    SqlTableBindingScopeId::new(NonZeroU64::new(43).expect("non-zero scope")),
                    NonZeroU32::new(1).expect("non-zero binding ordinal"),
                ),
                SqlTableIdentity {
                    catalog: catalog.unwrap_or("default_catalog").to_string(),
                    namespace: database.to_string(),
                    table: table.to_string(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        };
        Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
            catalog, database, planner,
        ))
    }
}

fn analyze_projection_expr(
    authors: &dyn crate::compiler::SqlFunctionCatalog,
    sql: &str,
) -> Result<crate::analysis::TypedExpr, String> {
    analyze_projection_expr_with_function_catalog(sql, authors)
}

fn logical_context<'a>(
    authors: &'static dyn crate::compiler::SqlFunctionCatalog,
    control: &'a crate::compiler::SqlCompileControl,
) -> super::super::AnalyzerContext<'a> {
    super::super::AnalyzerContext {
        purpose: super::super::QueryAnalysisPurpose::Ordinary,
        effects: Default::default(),
        grouping_scope: Default::default(),
        view_stack: Default::default(),
        control,
        constant_policy: crate::constant::test_constant_policy(),
        materialized_values: None,
        statement_relation: None,
        prepared_parameters: None,
        relation_arguments: None,
        catalog: &EmptyCatalog,
        current_database: "default",
        function_catalog: authors,
        sql_semantics: Default::default(),
        factory: std::rc::Rc::new(std::cell::RefCell::new(
            crate::column_id::ColumnRefFactory::new(),
        )),
        ctes: Default::default(),
        pending_ctes: Default::default(),
        next_subquery_id: Default::default(),
        collected_subqueries: Default::default(),
        cte_registry: std::cell::RefCell::new(crate::analysis::cte::CTERegistry::new()),
        enclosing: None,
    }
}

#[test]
fn dedicated_trim_syntax_selects_the_overload_of_the_ordinary_call() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let ctx = logical_context(sql_catalog![Text, Temporal, Value], &control);
    let scope = ctx.new_scope();
    for (specification, name) in [
        (ast::TrimSpecification::Both, "trim"),
        (ast::TrimSpecification::Leading, "ltrim"),
        (ast::TrimSpecification::Trailing, "rtrim"),
    ] {
        for (characters, call) in [
            (None, format!("SELECT {name}('  x  ')")),
            (Some("x"), format!("SELECT {name}('  x  ', 'x')")),
        ] {
            let span = novarocks_sql_parser::SYNTHETIC;
            let node = ast::Trim {
                specification,
                trim_source: string_literal_expr("  x  ".into(), span),
                trim_character: characters.map(|text| string_literal_expr(text.into(), span)),
                span,
            };
            let actual = ctx
                .analyze_expr(&ast::Expr::Trim(ast::AstBox::new(node)), &scope)
                .unwrap();
            let expected =
                analyze_projection_expr(sql_catalog![Text, Temporal, Value], &call).unwrap();
            assert_eq!(actual.value_type, expected.value_type);
            let (
                ExprKind::FunctionCall {
                    binding: actual, ..
                },
                ExprKind::FunctionCall {
                    binding: expected, ..
                },
            ) = (&actual.kind, &expected.kind)
            else {
                panic!("real selected scalar binding")
            };
            assert_eq!(actual.selected.overload, expected.selected.overload);
        }
    }
    let leaf = ast::Expr::CurrentTimestamp(ast::CurrentTimestamp {
        precision: Some(-17),
        span: novarocks_sql_parser::SYNTHETIC,
    });
    let error = ctx.analyze_expr(&leaf, &scope).unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::NumericOutOfRange
    );
    assert_eq!(
        error.message(),
        "Temporal clock precision must be in range [0, 12]: -17"
    );
    assert!(
        analyze_projection_expr(
            sql_catalog![Text, Temporal, Value],
            "SELECT typeof(CAST(CURRENT_TIMESTAMP AS INTEGER))"
        )
        .is_err()
    );
    let query =
        &mut novarocks_sql_parser::parser::parse_query("SELECT typeof(CAST(NULL AS INTEGER))")
            .unwrap();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        panic!("select")
    };
    let ast::SelectItem::SingleColumn(column) = &mut select.projection[0] else {
        panic!("projection")
    };
    let ast::Expr::FunctionCall(call) = &mut column.expression else {
        panic!("typeof")
    };
    let ast::Expr::Cast(cast) = &mut call.arguments[0].value else {
        panic!("declaration CAST")
    };
    cast.expression = leaf;
    let error = ctx.analyze_expr(&column.expression, &scope).unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::NumericOutOfRange
    );
    assert_eq!(
        error.message(),
        "Temporal clock precision must be in range [0, 12]: -17"
    );
}

#[test]
fn logical_terms_balance_only_typed_ir_and_keep_source_order_and_nullable_bounds() {
    fn leaves<'a>(
        expression: &'a TypedExpr,
        op: crate::common::BooleanOp,
        out: &mut Vec<&'a TypedExpr>,
    ) -> usize {
        if let ExprKind::BooleanConnective {
            left,
            right,
            op: actual,
            ..
        } = &expression.kind
            && *actual == op
        {
            return 1 + leaves(left, op, out).max(leaves(right, op, out));
        }
        out.push(expression);
        0
    }
    for (keyword, op) in [
        ("AND", crate::common::BooleanOp::And),
        ("OR", crate::common::BooleanOp::Or),
    ] {
        let sql = format!(
            "SELECT 1 = 10 {keyword} 2 = 20 {keyword} 3 = 30 {keyword} 4 = 40 {keyword} 5 = 50"
        );
        let actual = analyze_projection_expr(sql_catalog![Value], &sql).unwrap();
        assert_eq!(actual.value_type.data_type(), &DataType::Boolean);
        assert!(!actual.value_type.nullable());
        let mut operands = Vec::new();
        assert_eq!(leaves(&actual, op, &mut operands), 3);
        let original_order: Vec<_> = operands
            .iter()
            .map(|operand| {
                let Some((BinOp::Eq, [left, right])) =
                    crate::common::binary_operator::typed_comparison(operand)
                else {
                    panic!("comparison term")
                };
                let (
                    ExprKind::Literal(LiteralValue::Int(left)),
                    ExprKind::Literal(LiteralValue::Int(right)),
                ) = (&left.kind, &right.kind)
                else {
                    panic!("original integer arguments")
                };
                (*left, *right)
            })
            .collect();
        assert_eq!(
            original_order,
            vec![(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)]
        );
        let nullable = analyze_projection_expr(
            sql_catalog![Value],
            &format!("SELECT TRUE {keyword} NULL {keyword} FALSE"),
        )
        .unwrap();
        assert!(nullable.value_type.nullable());
        let mut operands = Vec::new();
        leaves(&nullable, op, &mut operands);
        assert!(matches!(
            operands[0].kind,
            ExprKind::Literal(LiteralValue::Bool(true))
        ));
        assert!(matches!(
            operands[1].kind,
            ExprKind::Literal(LiteralValue::Null)
        ));
        assert!(matches!(
            operands[2].kind,
            ExprKind::Literal(LiteralValue::Bool(false))
        ));
    }
    let query = &novarocks_sql_parser::parser::parse_query(
        "SELECT TRUE AND (FALSE OR NULL) AND COALESCE(FALSE, TRUE)",
    )
    .unwrap();
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("select")
    };
    let ast::SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
        panic!("logical projection")
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let expression @ ast::Expr::Logical(logical) = &projection_column.expression else {
        panic!("logical projection")
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let ctx = logical_context(sql_catalog![Value], &control);
    let scope = ctx.new_scope();
    let expected: Vec<_> = logical
        .terms
        .iter()
        .map(|term| ctx.analyze_expr(term, &scope).unwrap())
        .collect();
    let mixed = ctx.analyze_expr(expression, &scope).unwrap();
    let mut terms = Vec::new();
    leaves(&mixed, crate::common::BooleanOp::And, &mut terms);
    assert_eq!(terms.len(), expected.len());
    for (actual, expected) in terms.iter().zip(&expected) {
        assert_eq!(actual.value_type, expected.value_type);
        assert!(
            crate::analysis::expr_identity::typed_expr_semantically_eq(actual, expected, &control)
                .unwrap(),
            "the original term keeps its complete typed subtree and canonical bindings"
        );
    }
    let inner = terms[1];
    assert!(matches!(logical.terms[1], ast::Expr::Logical(_)));
    assert_eq!(
        terms[1].value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true)
    );
    assert_eq!(inner.value_type, terms[1].value_type);
    let ExprKind::BooleanConnective {
        left,
        right,
        op: crate::common::BooleanOp::Or,
    } = &inner.kind
    else {
        panic!("the nested disjunction remains one source term")
    };
    assert!(matches!(
        left.kind,
        ExprKind::Literal(LiteralValue::Bool(false))
    ));
    assert!(matches!(right.kind, ExprKind::Literal(LiteralValue::Null)));
    let ExprKind::FunctionCall {
        binding: actual_binding,
        ..
    } = &terms[2].kind
    else {
        panic!("original scalar call")
    };
    let ExprKind::FunctionCall {
        binding: expected_binding,
        ..
    } = &expected[2].kind
    else {
        panic!("independent scalar call")
    };
    assert_eq!(actual_binding, expected_binding);
}

#[test]
fn final_literal_nodes_keep_minimal_numeric_types_and_original_typed_string_results() {
    for (sql, expected) in [
        ("SELECT 1", DataType::Int32),
        ("SELECT 2147483648", DataType::Int64),
        ("SELECT 1.20", DataType::Decimal128(3, 2)),
        ("SELECT DECIMAL '001.200'", DataType::Decimal128(4, 3)),
        ("SELECT 1e0", DataType::Float64),
        ("SELECT X'00ff'", DataType::BinaryView),
        ("SELECT DATE '2024-01-02'", DataType::Date32),
        (
            "SELECT TIMESTAMP '2024-01-02 03:04:05.123456'",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
        ),
    ] {
        let result = analyze_projection_expr(sql_catalog![Identity], sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(result.value_type.data_type(), &expected, "{sql}");
        assert!(!result.value_type.nullable(), "{sql}");
    }
    let decimal =
        analyze_projection_expr(sql_catalog![Identity], "SELECT DECIMAL '001.200'").unwrap();
    assert!(
        matches!(decimal.kind, ExprKind::Literal(LiteralValue::Decimal(value)) if value == "001.200")
    );
    let binary = analyze_projection_expr(sql_catalog![Identity], "SELECT X'00ff'").unwrap();
    assert!(
        matches!(binary.kind, ExprKind::Literal(LiteralValue::Binary(value)) if value == vec![0, 255])
    );
    let json = analyze_projection_expr(sql_catalog![Identity], "SELECT JSON '{\"a\": 1}'").unwrap();
    assert_eq!(
        json.value_type.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Json
    );
    let ExprKind::Constant(value) = json.kind else {
        panic!("A typed JSON literal must have its frozen binary value");
    };
    let bytes = value.try_binary().unwrap().unwrap();
    assert!(matches!(
        novarocks_functions::json_value::Node::from_root(bytes).unwrap().kind().unwrap(),
        novarocks_functions::json_value::Kind::Object(object) if object.len() == 1,
    ));
}

#[test]
fn mixed_decimal_array_literal_freezes_precision_for_every_integer() {
    for sql in [
        "SELECT [123, NULL, 1.0]",
        "SELECT [1.0, NULL, 123]",
        "SELECT [NULL, 123, 1.0]",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Collection, Conversion], sql)
            .expect("analyze mixed array literal");
        let DataType::List(element) = &expression.value_type.data_type() else {
            panic!("mixed array literal must produce a list");
        };
        assert_eq!(element.data_type(), &DataType::Decimal128(11, 1), "{sql}");
        assert!(element.is_nullable(), "{sql}");
        let ExprKind::FunctionCall { args, binding, .. } = &expression.kind else {
            panic!("array literal must retain its exact function binding");
        };
        for (arg, selected) in args.iter().zip(&binding.selected.argument_types) {
            let novarocks_functions::FunctionArgumentType::Value(selected) = selected else {
                panic!("array literal arguments are values");
            };
            assert_eq!(selected.data_type(), arg.value_type.data_type(), "{sql}");
        }
        let novarocks_functions::FunctionResultType::Scalar(selected) =
            &binding.selected.result_type
        else {
            panic!("array literal produces one scalar container value");
        };
        assert_eq!(
            selected.data_type(),
            expression.value_type.data_type(),
            "{sql}"
        );
    }
}

#[test]
fn typeof_preserves_its_original_value_binding() {
    for argument in [
        "CAST(NULL AS TIMESTAMP(7))",
        "TIME '12:00:00.1234567 +05:30'",
        "CAST(NULL AS INTERVAL SECOND(2, 4))",
        "CAST(NULL AS MAP(TIME(7) WITH TIME ZONE, INTERVAL SECOND(1, 3)))",
        "CAST(NULL AS ROW(ts TIMESTAMP(3) WITH TIME ZONE))",
        "[TIMESTAMP '2024-01-01 00:00:00.1234567']",
        "'é中'",
        "CAST(NULL AS CHAR(3))",
        "CAST(NULL AS VARCHAR(5))",
        "CAST(NULL AS VARCHAR(2147483647))",
    ] {
        let direct = analyze_projection_expr(
            sql_catalog![Collection, Value, Conversion],
            &format!("SELECT {argument}"),
        )
        .unwrap();
        let inspected = analyze_projection_expr(
            sql_catalog![Collection, Value, Conversion],
            &format!("SELECT typeof({argument})"),
        )
        .unwrap();
        assert_eq!(
            typeof_argument(&inspected).value_type,
            direct.value_type,
            "{argument}"
        );
    }
}

fn typeof_argument(expression: &TypedExpr) -> &TypedExpr {
    let ExprKind::FunctionCall {
        name,
        args,
        binding,
        ..
    } = &expression.kind
    else {
        panic!("expected typeof call");
    };
    assert_eq!(name, "typeof");
    let [argument] = args.as_slice() else {
        panic!("expected one original typeof operand");
    };
    assert_eq!(
        expression.value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8View, false)
    );
    assert_eq!(
        binding.selected.argument_types[0],
        novarocks_functions::FunctionArgumentType::Value(argument.value_type.clone())
    );
    argument
}

#[test]
fn explicit_boolean_casts_keep_types_and_original_bound_children() {
    use novarocks_scalar_types::{FunctionValueType, TrinoCastMode};

    // The nullable and required STRING declarations represent c8 and c20
    // in aggregate/sql/compressed_key.sql, not a guessed carrier domain.
    for (profile, nullable, prefix, left_source, right_source, from) in [
        ("literal", false, "", "'DHL'", "','", ""),
        (
            "required_string",
            false,
            "",
            "k",
            "','",
            " FROM unary_input",
        ),
        ("nullable_string", true, "", "k", "','", " FROM unary_input"),
        (
            "coalesce",
            true,
            "",
            "coalesce(k,'')",
            "coalesce(k,',')",
            " FROM unary_input",
        ),
        (
            "inner_cast",
            false,
            "",
            "CAST(v AS VARCHAR)",
            "CAST(7 AS VARCHAR)",
            " FROM unary_input",
        ),
        (
            "cte_grouping",
            true,
            "WITH g AS (SELECT k AS s FROM unary_input GROUP BY k) ",
            "s",
            "','",
            " FROM g",
        ),
    ] {
        let catalog = UnaryInputCatalog {
            key_type: DataType::Utf8,
            nullable,
            logical_type: None,
        };
        let control = crate::compiler::SqlCompileControl::unbounded();
        let boolean = format!("CAST({left_source} AS BOOLEAN) OR CAST({right_source} AS BOOLEAN)");
        let sql = format!(
            "{prefix}SELECT {boolean} AS boolean_result, {left_source} AS source_left, {right_source} AS source_right{from}"
        );
        let query = &novarocks_sql_parser::parser::parse_query(&sql)
            .unwrap_or_else(|error| panic!("{profile}: {sql}: {error:?}"));
        let (resolved, registry, _) =
            super::super::analyze(sql_catalog![Value], query, &catalog, "default")
                .unwrap_or_else(|error| panic!("{profile}: {sql}: {error:?}"));
        let QueryBody::Select(select) = &resolved.body else {
            panic!("actual SELECT");
        };
        assert_eq!(select.projection.len(), 3, "{profile}");
        assert_eq!(resolved.output_columns.len(), 3, "{profile}");
        for (actual, output) in select.projection.iter().zip(&resolved.output_columns) {
            assert_eq!(actual.expr.value_type, output.value_type, "{profile}");
            assert_eq!(
                actual.output_column_id, output.column_id,
                "same query output binding"
            );
        }
        assert_eq!(
            resolved.output_columns[0].field_name.as_deref(),
            Some("boolean_result")
        );
        let expected = FunctionValueType::new(
            DataType::Boolean,
            select.projection[1..]
                .iter()
                .any(|item| item.expr.value_type.nullable()),
        );
        assert_eq!(
            select.projection[0].expr.value_type, expected,
            "{profile}: {sql}"
        );
        let boolean = &select.projection[0].expr;
        let ExprKind::BooleanConnective {
            left,
            right,
            op: crate::common::BooleanOp::Or,
            ..
        } = &boolean.kind
        else {
            panic!("actual Boolean OR binding");
        };
        for (operand, original) in [left.as_ref(), right.as_ref()]
            .into_iter()
            .zip(&select.projection[1..])
        {
            assert_eq!(
                operand.value_type,
                FunctionValueType::new(DataType::Boolean, original.expr.value_type.nullable()),
                "{profile}"
            );
            let ExprKind::Cast {
                expr,
                target,
                cast_mode,
                ..
            } = &operand.kind
            else {
                panic!("one actual String-to-Boolean conversion per source");
            };
            assert_eq!(*target, DataType::Boolean);
            assert_eq!(*cast_mode, Some(TrinoCastMode::Explicit));
            assert_eq!(
                expr.value_type, original.expr.value_type,
                "complete original child declaration"
            );
            assert!(
                crate::analysis::expr_identity::typed_expr_semantically_eq(
                    expr,
                    &original.expr,
                    &control,
                )
                .unwrap(),
                "{profile}: source ColumnId, full FVT, call binding and ordered arguments"
            );
            if let ExprKind::FunctionCall { args, binding, .. } = &expr.kind {
                let ExprKind::FunctionCall {
                    args: expected_args,
                    binding: expected_binding,
                    ..
                } = &original.expr.kind
                else {
                    panic!("same original bound source call");
                };
                assert_eq!(binding, expected_binding);
                assert_eq!(args.len(), expected_args.len());
                assert_eq!(
                    args.len(),
                    2,
                    "the coalesce source keeps both original operands"
                );
                let novarocks_functions::FunctionResultType::Scalar(result) =
                    &binding.selected.result_type
                else {
                    panic!("source scalar result");
                };
                assert_eq!(result, &expr.value_type);
            }
        }
        if profile == "required_string" || profile == "nullable_string" {
            assert_eq!(
                select.projection[1].expr.value_type,
                FunctionValueType::new(DataType::Utf8, nullable)
            );
            let ExprKind::ColumnRef {
                column_id, column, ..
            } = &select.projection[1].expr.kind
            else {
                panic!("actual catalog input");
            };
            assert_eq!(column, "k");
            let Some(crate::analysis::Relation::Scan(scan)) = &select.from else {
                panic!("actual source scan");
            };
            assert_eq!(*column_id, scan.column_ids[1]);
            assert_eq!(scan.table.columns[1].name, "k");
            assert_eq!(scan.table.columns[1].nullable, nullable);
            assert_eq!(scan.table.columns[1].logical_type, None);
        }
        if profile == "cte_grouping" {
            assert_eq!(registry.entries.len(), 1);
            let entry = &registry.entries[0];
            let QueryBody::Select(producer) = &entry.resolved_query.body else {
                panic!("actual grouped CTE producer");
            };
            assert_eq!(producer.group_by.len(), 1);
            assert!(producer.has_aggregation);
            assert!(
                crate::analysis::expr_identity::typed_expr_semantically_eq(
                    &producer.group_by[0],
                    &producer.projection[0].expr,
                    &control,
                )
                .unwrap()
            );
            let Some(crate::analysis::Relation::CTEConsume {
                cte_id,
                output_columns,
                producer_column_ids,
                ..
            }) = &select.from
            else {
                panic!("actual grouped CTE consume");
            };
            assert_eq!(*cte_id, entry.id);
            assert_eq!(
                producer_column_ids.as_slice(),
                &[entry.output_columns[0].column_id]
            );
            assert_eq!(
                output_columns[0].value_type,
                entry.output_columns[0].value_type
            );
            let ExprKind::ColumnRef { column_id, .. } = &select.projection[1].expr.kind else {
                panic!("actual consume source");
            };
            assert_eq!(*column_id, output_columns[0].column_id);
        }
    }
}

#[test]
fn explicit_boolean_cast_context_constants_reloan_only_actual_occurrences() {
    use crate::compiler::materialized_values::MaterializedSourceBorrow;
    use arrow::array::{Array, StringArray};
    use novarocks_functions::ConstantPool;
    use novarocks_scalar_types::{CompilePhase, FunctionValueType};
    use std::sync::Arc;

    let control = crate::compiler::SqlCompileControl::unbounded();
    let source_type = FunctionValueType::new(DataType::Utf8, false);
    let field = Arc::new(
        arrow::datatypes::Field::new("original_string", DataType::Utf8, false).with_metadata(
            std::collections::HashMap::from([(
                "owner".to_string(),
                "boolean_cast_original_source".to_string(),
            )]),
        ),
    );
    let pool = ConstantPool::try_new(
        field.clone(),
        source_type.clone(),
        StringArray::from(vec!["unused", "DHL"]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let value = pool.value(1).unwrap();
    let sql = "SELECT CAST('DHL' AS BOOLEAN) OR CAST('DHL' AS BOOLEAN)";
    let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let other_query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    fn projection(query: &ast::Query) -> &ast::Expr {
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("select");
        };
        let ast::SelectItem::SingleColumn(column) = &select.projection[0] else {
            panic!("projection");
        };
        &column.expression
    }
    fn original_leaf(expression: &ast::Expr) -> &ast::Expr {
        let ast::Expr::Logical(logical) = expression else {
            panic!("actual OR");
        };
        assert_eq!(logical.terms.len(), 2);
        let ast::Expr::Cast(cast) = &logical.terms[0] else {
            panic!("actual CAST");
        };
        &cast.expression
    }
    let expression = projection(query);
    let source = original_leaf(expression);
    assert!(matches!(source, ast::Expr::Literal(_)));
    let cloned_source = source.clone();
    // This original context-borrow port trusts the caller's actual
    // query-member reference; it does not validate membership itself.
    let mut owned = MaterializedSourceBorrow::empty(query);
    owned
        .insert_context_constant(source, value.clone(), &control)
        .unwrap();
    assert!(owned.view().constant_at(source).is_some());
    assert!(owned.view().constant_at(&cloned_source).is_none());
    assert!(
        owned
            .view()
            .constant_at(original_leaf(projection(other_query)))
            .is_none()
    );
    assert!(owned.view().constant_at(expression).is_none());
    let mut context = logical_context(sql_catalog![Identity], &control);
    context.materialized_values = Some(owned.view());
    let scope = context.new_scope();
    let actual = context.analyze_expr(expression, &scope).unwrap();
    assert_eq!(
        actual.value_type,
        FunctionValueType::new(DataType::Boolean, false)
    );
    let boolean = &actual;
    let ExprKind::BooleanConnective {
        left,
        right,
        op: crate::common::BooleanOp::Or,
        ..
    } = &boolean.kind
    else {
        panic!("OR");
    };
    let ExprKind::Cast { expr: child, .. } = &left.kind else {
        panic!("original source cast");
    };
    let ExprKind::Constant(retained) = &child.kind else {
        panic!("original source CV");
    };
    assert_eq!(child.value_type, source_type);
    assert_eq!(retained.value_type(), &source_type);
    assert_eq!(retained.ordinal(), 1);
    assert_eq!(retained.pool().backing_identity(), pool.backing_identity());
    assert!(Arc::ptr_eq(retained.pool().field_ref(), &field));
    assert_eq!(retained.field().metadata(), field.metadata());
    assert!(!retained.field().metadata().is_empty());
    let ExprKind::Cast { expr: sibling, .. } = &right.kind else {
        panic!("unloaned sibling conversion");
    };
    assert!(
        matches!(&sibling.kind, ExprKind::Literal(LiteralValue::String(text)) if text == "DHL")
    );
}

#[test]
fn computed_arithmetic_operands_keep_complete_types_source_bindings_and_effects() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, OperatorFunction};
    for nullable in [false, true] {
        let catalog = UnaryInputCatalog {
            key_type: DataType::Int32,
            nullable,
            logical_type: None,
        };
        for (mode, policy) in [
            ("32", DecimalOverflowPolicy::OutputNull),
            ("ERROR_IF_OVERFLOW", DecimalOverflowPolicy::ReportError),
        ] {
            for (sql, decimal, expected_type, expected_op, right_op) in [
                (
                    "SELECT (k+1)*(v-2) AS result, k, v FROM unary_input",
                    false,
                    DataType::Int64,
                    OperatorFunction::Multiply,
                    OperatorFunction::Subtract,
                ),
                (
                    "SELECT (CAST(k AS DECIMAL(4,1))+CAST(1 AS DECIMAL(4,1)))+(CAST(v AS DECIMAL(4,1))+CAST(2 AS DECIMAL(4,1))) AS result, k, v FROM unary_input",
                    true,
                    DataType::Decimal128(6, 1),
                    OperatorFunction::Add,
                    OperatorFunction::Add,
                ),
            ] {
                let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
                let ast::SetExpr::Select(original) = query.body.as_ref() else {
                    panic!("SELECT");
                };
                let ast::SelectItem::SingleColumn(column) = &original.projection[0] else {
                    panic!("projection");
                };
                let ast::Expr::Binary(binary) = &column.expression else {
                    panic!("actual outer arithmetic");
                };
                assert!(matches!(binary.left.as_ref(), ast::Expr::Binary(_)));
                assert!(matches!(binary.right.as_ref(), ast::Expr::Binary(_)));
                let control = crate::compiler::SqlCompileControl::unbounded();
                let settings = crate::sql_mode::SqlSemanticSettings::default()
                    .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(mode));
                let (resolved, _, _) =
                    super::super::analyze_with_function_catalog_and_sql_semantics(
                        query,
                        &catalog,
                        "default",
                        sql_catalog![Numeric],
                        &settings,
                        crate::constant::test_constant_policy(),
                        &control,
                    )
                    .unwrap();
                let QueryBody::Select(select) = &resolved.body else {
                    panic!("resolved SELECT");
                };
                let actual = &select.projection[0].expr;
                let expected = FunctionValueType::new(expected_type, nullable);
                assert_eq!(actual.value_type, expected, "{mode}: {sql}");
                assert_eq!(resolved.output_columns[0].value_type, expected);
                assert_eq!(
                    resolved.output_columns[0].field_name.as_deref(),
                    Some("result")
                );
                let (operator, [left, right]) =
                    crate::common::binary_operator::typed_operands(actual)
                        .expect("original outer arithmetic");
                assert_eq!(operator, expected_op);
                for (computed, source, expected_op) in [
                    (left, &select.projection[1].expr, OperatorFunction::Add),
                    (right, &select.projection[2].expr, right_op),
                ] {
                    let computed = match &computed.kind {
                        ExprKind::Cast {
                            expr,
                            target: DataType::Int64,
                            ..
                        } => expr.as_ref(),
                        _ => computed,
                    };
                    let (operator, [left, _]) =
                        crate::common::binary_operator::typed_operands(computed)
                            .expect("original computed child");
                    assert_eq!(operator, expected_op);
                    let source_child = if decimal {
                        assert_eq!(
                            computed.value_type,
                            FunctionValueType::new(
                                DataType::Decimal128(5, 1),
                                source.value_type.nullable(),
                            )
                        );
                        let ExprKind::Cast {
                            expr,
                            target,
                            cast_mode,
                            decimal_overflow_policy,
                        } = &left.kind
                        else {
                            panic!("original explicit Decimal cast");
                        };
                        assert_eq!(*target, DataType::Decimal128(4, 1));
                        assert_eq!(
                            *cast_mode,
                            Some(novarocks_scalar_types::TrinoCastMode::Explicit)
                        );
                        assert_eq!(*decimal_overflow_policy, policy);
                        expr.as_ref()
                    } else {
                        left
                    };
                    assert_eq!(source_child.value_type, source.value_type);
                    assert!(
                        crate::analysis::expr_identity::typed_expr_semantically_eq(
                            source_child,
                            source,
                            &control,
                        )
                        .unwrap(),
                        "same-query original column binding and complete FVT"
                    );
                }
                assert_eq!(
                    select.projection[1].expr.value_type,
                    FunctionValueType::new(DataType::Int32, nullable)
                );
                assert_eq!(
                    select.projection[2].expr.value_type,
                    FunctionValueType::new(DataType::Int64, false)
                );
                let mut arena = crate::optimizer::scalar::ScalarArena::new();
                let scalar = crate::planner::optimizer_bridge::scalar::intern_typed(
                    &mut arena, actual, &control,
                )
                .unwrap();
                assert_eq!(arena.value_type(scalar), &expected);
                assert!(arena.effects(scalar).may_raise_data());
                let rebuilt = crate::planner::optimizer_bridge::scalar::materialize_exprs(
                    &arena,
                    &[scalar],
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap();
                assert!(
                    crate::analysis::expr_identity::typed_expr_semantically_eq(
                        actual,
                        &rebuilt[0],
                        &control
                    )
                    .unwrap()
                );
            }
        }
    }
}

#[test]
fn computed_arithmetic_keeps_the_actual_constant_field_ordinal_and_compiler_source() {
    use crate::compiler::materialized_values::MaterializedSourceBorrow;
    use arrow::array::{Array, Int32Array};
    use novarocks_functions::ConstantPool;
    use novarocks_scalar_types::{CompilePhase, FunctionValueType};
    use std::sync::Arc;
    let control = crate::compiler::SqlCompileControl::unbounded();
    let source_type = FunctionValueType::new(DataType::Int32, false);
    let field = Arc::new(
        arrow::datatypes::Field::new("computed_source", DataType::Int32, false).with_metadata(
            std::collections::HashMap::from([(
                "owner".to_string(),
                "actual_computed_input".to_string(),
            )]),
        ),
    );
    let pool = ConstantPool::try_new(
        field.clone(),
        source_type.clone(),
        Int32Array::from(vec![17, 21]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let query =
        &novarocks_sql_parser::parser::parse_query("SELECT (source_value+1)*(3+4)").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT");
    };
    let ast::SelectItem::SingleColumn(column) = &select.projection[0] else {
        panic!("projection");
    };
    let ast::Expr::Binary(outer) = &column.expression else {
        panic!("actual outer product");
    };
    let ast::Expr::Binary(left) = outer.left.as_ref() else {
        panic!("actual computed left operand");
    };
    let source = left.left.as_ref();
    assert!(matches!(source, ast::Expr::Identifier(name) if name.value == "source_value"));
    let clone = source.clone();
    // This existing context port trusts the caller's actual query member.
    let mut owned = MaterializedSourceBorrow::empty(query);
    owned
        .insert_context_constant(source, pool.value(1).unwrap(), &control)
        .unwrap();
    assert!(owned.view().constant_at(&clone).is_none());
    let mut context = logical_context(sql_catalog![Numeric], &control);
    context.materialized_values = Some(owned.view());
    let scope = context.new_scope();
    let actual = context.analyze_expr(&column.expression, &scope).unwrap();
    assert_eq!(
        actual.value_type,
        FunctionValueType::new(DataType::Int32, false)
    );
    let mut arena = crate::optimizer::scalar::ScalarArena::new();
    let scalar =
        crate::planner::optimizer_bridge::scalar::intern_typed(&mut arena, &actual, &control)
            .unwrap();
    assert!(arena.effects(scalar).may_raise_data());
    let rebuilt = crate::planner::optimizer_bridge::scalar::materialize_exprs(
        &arena,
        &[scalar],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    for expression in [&actual, &rebuilt[0]] {
        let operands = crate::common::binary_operator::typed_operands;
        let (operator, [left, _]) = operands(expression).expect("original product");
        assert_eq!(operator, novarocks_scalar_types::OperatorFunction::Multiply);
        let (operator, [left, _]) = operands(left).expect("original computed sum");
        assert_eq!(operator, novarocks_scalar_types::OperatorFunction::Add);
        let ExprKind::Constant(retained) = &left.kind else {
            panic!("original source");
        };
        assert_eq!(left.value_type, source_type);
        assert_eq!(retained.value_type(), &source_type);
        assert_eq!(retained.ordinal(), 1);
        assert_eq!(retained.pool().backing_identity(), pool.backing_identity());
        assert!(Arc::ptr_eq(retained.pool().field_ref(), &field));
        assert_eq!(retained.field().metadata(), field.metadata());
        assert!(!retained.field().metadata().is_empty());
    }
}

#[test]
fn try_cast_boolean_or_preserves_runtime_nullability() {
    for sql in [
        "select TRY_CAST('DHL' AS BOOLEAN) OR TRY_CAST(',' AS BOOLEAN) OR TRY_CAST('BARIAN' AS BOOLEAN)",
        "select TRY_CAST(coalesce(NULL, '') AS BOOLEAN) OR TRY_CAST(', ' AS BOOLEAN) OR TRY_CAST(coalesce(NULL, '') AS BOOLEAN)",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Value], sql)
            .expect("analyze string boolean coercion");
        assert_eq!(
            expression.value_type,
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
            "complete nullable Boolean declaration: {sql}",
        );
    }
    for sql in [
        "SELECT TRUE OR FALSE",
        "SELECT CAST(1 AS BOOLEAN) OR CAST(0 AS BOOLEAN)",
        "SELECT CAST('DHL' AS BOOLEAN) OR CAST(',' AS BOOLEAN)",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Value], sql).unwrap();
        assert_eq!(
            expression.value_type,
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
            "{sql}"
        );
    }
}

#[test]
fn canonical_string_calls_keep_metadata_and_typeof_resolves_children() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_sql_parser::build;
    let control = crate::compiler::SqlCompileControl::unbounded();
    let ctx = logical_context(sql_catalog![Text, Value], &control);
    let scope = ctx.new_scope();
    let missing = build::identifier(build::ident("only_missing_child", false));
    let missing_kind = ctx.analyze_expr(&missing, &scope).unwrap_err().kind();
    for (name, quoted) in [("strpos", false), ("normalize", true)] {
        let mut expression = build::function(
            build::object_name(vec![build::ident(name, quoted)]).unwrap(),
            vec![missing.clone(), build::string("NFC")],
        );
        let error = ctx.analyze_expr(&expression, &scope).unwrap_err();
        assert_eq!(error.kind(), missing_kind);
        assert!(error.message().contains("only_missing_child"), "{error}");
        assert_eq!(error.span(), Some(missing.span()));

        let ast::Expr::FunctionCall(call) = &mut expression else {
            panic!("call");
        };
        call.arguments[0].name = Some(build::ident("named", false));
        let error = ctx.analyze_expr(&expression, &scope).unwrap_err();
        assert_eq!(
            error.message(),
            "named function arguments are not supported"
        );
        let ast::Expr::FunctionCall(call) = &mut expression else {
            panic!("call");
        };
        call.arguments[0].name = None;

        let query =
            &novarocks_sql_parser::parser::parse_query("SELECT typeof(CAST(NULL AS INTEGER))")
                .unwrap();
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("select");
        };
        let ast::SelectItem::SingleColumn(projection_column) = select.projection[0].clone() else {
            panic!("projection");
        };
        assert!(projection_column.alias.is_none(), "anonymous projection");
        let mut opaque = projection_column.into_inner().expression;
        let ast::Expr::FunctionCall(call) = &mut opaque else {
            panic!("typeof");
        };
        let ast::Expr::Cast(cast) = &mut call.arguments[0].value else {
            panic!("cast");
        };
        cast.expression = expression;
        let actual = ctx.analyze_expr(&opaque, &scope).unwrap_err();
        assert_eq!(actual.kind(), missing_kind);
        assert_eq!(actual.span(), Some(missing.span()));
    }
    let unknown = build::function(
        build::object_name(vec![build::ident("only_unknown_function", false)]).unwrap(),
        vec![build::string("original")],
    );
    assert_eq!(
        ctx.analyze_expr(&unknown, &scope).unwrap_err().kind(),
        AnalyzeErrorKind::UnknownFunction
    );
    for parts in [
        vec![build::ident("strpos", true)],
        vec![build::ident("normalize", false)],
        vec![build::ident("NORMALIZE", true)],
        vec![
            build::ident("catalog", false),
            build::ident("strpos", false),
        ],
        vec![
            build::ident("catalog", false),
            build::ident("normalize", true),
        ],
        vec![build::ident("only_unknown_function", false)],
    ] {
        let expression = build::function(build::object_name(parts).unwrap(), vec![missing.clone()]);
        assert_eq!(
            ctx.analyze_expr(&expression, &scope).unwrap_err().kind(),
            missing_kind,
            "calls must analyze their original child before catalog lookup"
        );
    }
}

#[test]
fn canonical_position_and_normalize_share_the_ordinary_catalogue_binding() {
    for (syntax, ordinary, result_type) in [
        (
            "POSITION('é' IN ' aé')",
            "strpos(' aé', 'é')",
            DataType::Int64,
        ),
        (
            "NORMALIZE('é')",
            "\"normalize\"('é', 'NFC')",
            DataType::Utf8View,
        ),
        (
            "NORMALIZE('é', NFD)",
            "\"normalize\"('é', 'NFD')",
            DataType::Utf8View,
        ),
    ] {
        let selected = |source| {
            let typed =
                analyze_projection_expr(sql_catalog![Text], &format!("SELECT {source}")).unwrap();
            assert_eq!(typed.value_type.data_type(), &result_type);
            let ExprKind::FunctionCall { binding, .. } = typed.kind else {
                panic!("expected catalogue binding: {source}");
            };
            binding
        };
        let syntax = selected(syntax);
        let ordinary = selected(ordinary);
        assert_eq!(syntax.function_id, ordinary.function_id);
        assert_eq!(syntax.selected, ordinary.selected);
    }
}

#[test]
fn a_function_name_ignores_quotes_case_and_the_builtin_schema() {
    let selected = |source: &str| {
        let sql = format!("SELECT {source}");
        let typed = analyze_projection_expr(sql_catalog![Aggregate, Numeric, Window], &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        match typed.kind {
            ExprKind::FunctionCall { binding, .. } | ExprKind::WindowCall { binding, .. } => {
                binding
            }
            ExprKind::AggregateCall { resolved, .. } => resolved,
            other => panic!("{sql}: {other:?}"),
        }
    };
    for (name, call) in [
        ("abs", "(-1)"),
        ("sum", "(1)"),
        ("sum", "(DISTINCT 1) FILTER (WHERE true)"),
        ("array_agg", "(1 ORDER BY 1)"),
        ("count", "(*)"),
        ("every", "(true)"),
        ("rank", "() OVER (ORDER BY 1)"),
        ("sum", "(1) OVER (ORDER BY 1)"),
    ] {
        let expected = selected(&format!("{name}{call}"));
        let upper = name.to_ascii_uppercase();
        for spelling in [
            format!("\"{name}\""),
            format!("\"{upper}\""),
            format!("system.builtin.{name}"),
            format!("\"System\".\"Builtin\".\"{upper}\""),
        ] {
            let actual = selected(&format!("{spelling}{call}"));
            assert_eq!(actual.function_id, expected.function_id, "{spelling}{call}");
            assert_eq!(actual.selected, expected.selected, "{spelling}{call}");
        }
    }
}

/// Kinds observed in Trino 484, except that Trino can call its `$` names.
#[test]
fn a_name_outside_the_builtin_functions_is_reported_as_written() {
    use crate::analyze_error::AnalyzeErrorKind;

    let rejection = |source: &str| {
        let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
        analyze(
            sql_catalog![Aggregate, Collection, Json, Numeric, Value],
            &query,
            &EmptyCatalog,
            "default",
        )
        .unwrap_err()
    };
    for (name, arguments) in [
        ("\"row\"", "(1, 2)"),
        ("\"grouping\"", "(1)"),
        ("\"extract\"", "(1)"),
        ("\"system.builtin.abs\"", "(-1)"),
        ("builtin.abs", "(-1)"),
        ("nope.builtin.abs", "(-1)"),
        ("system.nope.abs", "(-1)"),
        ("system.builtin.if", "(true, 1, 2)"),
        ("system.builtin.nullif", "(1, 2)"),
        ("system.builtin.coalesce", "(1, 2)"),
        ("system.builtin.try", "(1)"),
        ("system.builtin.\"format\"", "('%s', 1)"),
        ("\"$not\"", "(true)"),
    ] {
        let error = rejection(&format!("SELECT {name}{arguments}"));
        assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction, "{error}");
        assert_eq!(error.message(), format!("Unknown function: {name}"));
    }
    for source in [
        "SELECT \"json_exists\"('{}', 'lax $')",
        "SELECT \"json_query\"('{}', 'lax $')",
        "SELECT \"grouping\"(k) FROM (VALUES 1) t(k) GROUP BY ROLLUP (k)",
        "SELECT transform(ARRAY[1], v -> \"grouping\"(v))",
    ] {
        let error = rejection(source);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnknownFunction,
            "{source}: {error}"
        );
    }
    // An argument is analyzed before the name is refused.
    let error = rejection("SELECT nope.builtin.abs(missing)");
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn, "{error}");
}

use crate::compiler::SqlFunctionCatalog;
use novarocks_functions::{
    FunctionArgument, FunctionBindingError, FunctionResolutionError, FunctionVolatility,
    ResolvedAggregateSignature, ResolvedFunctionBinding, ResolvedFunctionSignature,
};
use novarocks_scalar_types::{FunctionValueType, PureCompileControl};
use std::sync::Arc;

#[test]
fn format_without_a_diagnostic_keeps_the_original_selection_failure() {
    let error = analyze_projection_expr_with_function_catalog(
        "SELECT format('%s', 7)",
        sql_catalog![Value],
    )
    .unwrap_err();
    assert!(error.contains("Unknown function: format"), "{error}");
}

#[derive(Clone, Debug)]
struct Variadic;

impl Variadic {
    fn bind(
        args: &[FunctionArgument],
        aggregate: bool,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let functions = sql_catalog![Window, Aggregate];
        let mut binding = if aggregate {
            functions.resolve_aggregate_binding("count", 0, &[], control)?
        } else {
            functions.resolve_window_binding("row_number", &[], control)?
        };
        binding.logical_argument_count = args.len();
        binding.selected.argument_types = novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
            args.iter().map(FunctionArgument::argument_type).collect(),
        );
        Ok(binding)
    }
}

impl SqlFunctionCatalog for Variadic {
    fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog> {
        Arc::new(self.clone())
    }
    fn resolve_scalar_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionSignature, FunctionResolutionError> {
        sql_catalog![Text, Value].resolve_scalar_signature(name, args, control)
    }
    fn resolve_scalar_binding(
        &self,
        name: &str,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        sql_catalog![Text, Value].resolve_scalar_binding(name, args, control)
    }
    fn resolve_value_conversion_binding(
        &self,
        arg: &FunctionArgument,
        target: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        sql_catalog![Conversion].resolve_value_conversion_binding(arg, target, control)
    }

    fn contains_aggregate(&self, name: &str) -> bool {
        name == "many_agg"
    }
    fn contains_window(&self, name: &str) -> bool {
        name == "many_win"
    }
    fn resolve_aggregate_binding(
        &self,
        name: &str,
        n: usize,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        assert_eq!(name, "many_agg");
        assert_eq!(n, args.len());
        Self::bind(args, true, control)
    }
    fn resolve_window_binding(
        &self,
        name: &str,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        assert_eq!(name, "many_win");
        Self::bind(args, false, control)
    }
    fn select_exact_overload_observed(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<novarocks_functions::FunctionBindingSelection>, FunctionBindingError> {
        let aggregate = kind == novarocks_functions::FunctionKind::Aggregate;
        if aggregate {
            // Ordered aggregate channels arrive after the syntax limit.
            assert_eq!(request.logical_argument_count, 127);
            assert_eq!(request.arguments.len(), 128);
        } else {
            // Window coercions finish before the original call is checked.
            assert_eq!(request.arguments.len(), request.logical_argument_count);
        }
        let bound = Self::bind(request.arguments, aggregate, control)?;
        assert_eq!(&bound.function_id, function);
        assert_eq!(&bound.selected.overload, overload);
        Ok(Arc::new(bound.selected))
    }
    fn resolve_aggregate_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        sql_catalog![Aggregate].resolve_aggregate_signature(name, args, control)
    }
    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        sql_catalog![Aggregate].resolve_aggregate_trusted(name, args, control)
    }
    fn volatility(&self, name: &str) -> FunctionVolatility {
        sql_catalog![Text, Value].volatility(name)
    }
}
#[test]
fn ordinary_call_limit_counts_syntax_after_selection_before_ordering() {
    use crate::analyze_error::AnalyzeErrorKind::{TooManyArguments, UnknownColumn};
    let analyze_call = |sql: &str, catalog: &dyn SqlFunctionCatalog| {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        super::super::analyze_with_function_catalog(
            &query,
            &EmptyCatalog,
            "default",
            catalog,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .map(|_| ())
    };
    for (name, value, suffix) in [
        ("concat", "'x'", ""),
        ("concat_ws", "'x'", ""),
        ("many_agg", "1", ""),
        ("many_win", "1", " OVER ()"),
    ] {
        let catalog: &dyn SqlFunctionCatalog = if matches!(name, "concat" | "concat_ws") {
            sql_catalog![Text, Collection, Window, Aggregate]
        } else {
            &Variadic
        };
        let call =
            |n, tail: &str| format!("SELECT {name}({}{tail}){suffix}", vec![value; n].join(","));
        analyze_call(&call(127, ""), catalog).unwrap();
        for tail in ["", " ORDER BY missing_col"] {
            let sql = call(128, tail);
            let error = analyze_call(&sql, catalog).unwrap_err();
            assert_eq!(error.kind(), TooManyArguments, "{sql}: {error}");
            assert_eq!(
                error.message(),
                format!("Too many arguments for function call {name}()")
            );
            assert_eq!(
                error.span(),
                Some(novarocks_sql_parser::Span::new(7, sql.len()))
            );
        }
        for tail in [" ORDER BY missing_col", ",missing_arg ORDER BY missing_col"] {
            let error = analyze_call(&call(127, tail), catalog).unwrap_err();
            assert_eq!(error.kind(), UnknownColumn, "{name}: {error}");
        }
    }
    let greatest = format!("SELECT greatest({}9)", "1,".repeat(4096));
    let error = analyze_call(&greatest, sql_catalog![Value]).unwrap_err();
    assert_eq!(error.kind(), TooManyArguments);
    assert_eq!(
        error.span(),
        Some(novarocks_sql_parser::Span::new(7, greatest.len()))
    );
    let args = vec!["1"; 127].join(",");
    analyze_call(
        &format!("SELECT many_agg({args} ORDER BY 1) FILTER (WHERE TRUE)"),
        &Variadic,
    )
    .unwrap();
    analyze_call(
        &format!("SELECT many_win({args}) OVER (PARTITION BY 1 ORDER BY 1)"),
        &Variadic,
    )
    .unwrap();
}
#[test]
fn derived_char_concat_width_preserves_type_resolution_failure() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_scalar_types::{CharacterKind, ValueTypeError};

    for (left, right) in [("'a'", "'b'"), ("NULL", "NULL")] {
        let query = format!(
            "SELECT typeof(concat(CAST({left} AS CHAR(32768)), CAST({right} AS CHAR(32768))))"
        );
        let expression = analyze_projection_expr(sql_catalog![Text, Value], &query).unwrap();
        let novarocks_scalar_types::ValueKind::BoundedCharacter(character) =
            typeof_argument(&expression).value_type.value_type().kind()
        else {
            panic!("expected bounded character operand");
        };
        assert_eq!(character.length(), 65536);

        let query = novarocks_sql_parser::parser::parse_query(&format!(
            "SELECT typeof(concat(CAST({left} AS CHAR(32768)), CAST({right} AS CHAR(32769))))"
        ))
        .unwrap();
        let error =
            analyze(sql_catalog![Text, Value], &query, &EmptyCatalog, "default").unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::UnknownType);
        assert_eq!(error.code().as_str(), "sql.analyze.unknown_type");
        assert_eq!(error.message(), "Unknown type: char(65537)");
        assert_eq!(
            error
                .source_failure()
                .unwrap()
                .downcast_ref::<ValueTypeError>(),
            Some(&ValueTypeError::InvalidCharacterWidth {
                kind: CharacterKind::Char,
                length: 65537,
            })
        );
    }
}

fn analyze_projection_expr_with_function_catalog(
    sql: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
) -> Result<crate::analysis::TypedExpr, String> {
    analyze_projection_expr_with_catalog(sql, &EmptyCatalog, function_catalog)
}

fn analyze_projection_expr_with_catalog(
    sql: &str,
    catalog: &dyn PlannerTableProvider,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
) -> Result<crate::analysis::TypedExpr, String> {
    let query =
        &novarocks_sql_parser::parser::parse_query(sql).map_err(|error| error.to_string())?;
    let (resolved, _registry, _factory) = super::super::analyze_with_function_catalog(
        query,
        catalog,
        "default",
        function_catalog,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .map_err(|error| error.to_string())?;
    let QueryBody::Select(select) = resolved.body else {
        return Err("expected select".to_string());
    };
    select
        .projection
        .into_iter()
        .next()
        .map(|item| item.expr)
        .ok_or_else(|| "expected projection".to_string())
}

#[test]
fn map_constructor_preserves_json_and_string_child_declarations() {
    use novarocks_scalar_types::ValueLogicalType;
    let mut outputs = Vec::new();
    for (input, domain) in [
        ("json_parse('{}')", Some(ValueLogicalType::Json)),
        ("'{}'", None),
    ] {
        let sql = format!("SELECT map(ARRAY[1], ARRAY[{input}])");
        let expression = analyze_projection_expr(sql_catalog![Collection, Json], &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let ExprKind::FunctionCall { binding, .. } = &expression.kind else {
            panic!("selected MAP call")
        };
        let novarocks_functions::FunctionResultType::Scalar(selected) =
            &binding.selected.result_type
        else {
            panic!("scalar MAP result")
        };
        assert_eq!(selected, &expression.value_type);
        let child = expression
            .value_type
            .typed_binding()
            .borrowed()
            .child_at(1)
            .unwrap();
        assert_eq!(child.value_type().domain(), domain, "{sql}");
        let DataType::Map(entries, _) = expression.value_type.data_type() else {
            panic!("MAP")
        };
        let DataType::Struct(fields) = entries.data_type() else {
            panic!("entries")
        };
        assert!(entries.metadata().as_arc().is_none());
        assert!(
            fields
                .iter()
                .all(|field| field.metadata().as_arc().is_none())
        );
        outputs.push(expression.value_type);
    }
    assert_ne!(outputs[0].data_type(), outputs[1].data_type());
    assert_ne!(
        outputs[0], outputs[1],
        "JSON and VARCHAR preserve their distinct domains"
    );
}

#[test]
fn map_selector_preserves_row_children_and_nested_nulls() {
    let row = "CAST(ROW(json_parse('{}'), CAST(NULL AS VARCHAR)) AS ROW(j JSON, s VARCHAR))";
    let map = format!("map(ARRAY[1], ARRAY[{row}])");
    let source =
        analyze_projection_expr(sql_catalog![Collection, Json], &format!("SELECT {map}")).unwrap();
    let output = analyze_projection_expr(
        sql_catalog![Collection, Json],
        &format!("SELECT element_at({map}, 1)"),
    )
    .unwrap();
    let expected = super::container_child_value_type_observed(
        &source.value_type,
        1,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let actual = &output.value_type;
    assert_eq!(actual, &expected.with_nullable(true).unwrap());
    let DataType::Struct(fields) = actual.data_type() else {
        panic!("named ROW")
    };
    assert_eq!(fields[0].name(), "j");
    assert_eq!(fields[1].name(), "s");
    assert!(fields[1].is_nullable());
    assert_eq!(
        actual.value_type().child_type_at(0).unwrap().domain(),
        Some(novarocks_scalar_types::ValueLogicalType::Json)
    );
}

#[test]
fn map_complete_child_projection_keeps_original_control_at_every_poll() {
    use crate::compiler::{SqlCancellationObservation, SqlCompileControl};
    use novarocks_scalar_types::CompileControlError;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Observation {
        polls: AtomicUsize,
        cancel_at: Option<usize>,
    }
    impl SqlCancellationObservation for Observation {
        fn is_cancelled(&self) -> bool {
            let poll = self.polls.fetch_add(1, Ordering::SeqCst);
            self.cancel_at.is_some_and(|at| poll >= at)
        }
    }
    let source = analyze_projection_expr(
        sql_catalog![Collection, Json],
        "select map(ARRAY[1], ARRAY[json_parse('{}')])",
    )
    .unwrap()
    .value_type;
    let observation = Arc::new(Observation {
        polls: AtomicUsize::new(0),
        cancel_at: None,
    });
    let control = SqlCompileControl::new(None, observation.clone());
    super::container_child_value_type_observed(&source, 1, &control).unwrap();
    let baseline = observation.polls.load(Ordering::SeqCst);
    assert!(baseline >= 2);
    for at in 0..baseline {
        let observation = Arc::new(Observation {
            polls: AtomicUsize::new(0),
            cancel_at: Some(at),
        });
        let control = SqlCompileControl::new(None, observation.clone());
        let error = super::container_child_value_type_observed(&source, 1, &control).unwrap_err();
        assert_eq!(error.control_error(), Some(CompileControlError::Cancelled));
        assert_eq!(observation.polls.load(Ordering::SeqCst), at + 1);
    }
    let observation = Arc::new(Observation {
        polls: AtomicUsize::new(0),
        cancel_at: None,
    });
    let control = SqlCompileControl::new(
        Some(std::time::Instant::now() - std::time::Duration::from_millis(1)),
        observation.clone(),
    );
    let error = super::container_child_value_type_observed(&source, 1, &control).unwrap_err();
    assert_eq!(
        error.control_error(),
        Some(CompileControlError::DeadlineExceeded)
    );
    assert_eq!(observation.polls.load(Ordering::SeqCst), 1);
}

fn assert_exact_list_scalar_owner(expression: &crate::analysis::TypedExpr, expected_id: &str) {
    let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
        panic!("expected direct exact scalar owner");
    };
    assert_eq!(binding.function_id.as_str(), expected_id);
    let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
    else {
        panic!("expected scalar");
    };
    assert_eq!(&expression.value_type, result);
    for (argument, selected) in args.iter().zip(&binding.selected.argument_types) {
        let novarocks_functions::FunctionArgumentType::Value(selected) = selected else {
            panic!("expected value argument");
        };
        assert!(
            argument
                .value_type
                .fits_physical_binding_observed::<novarocks_scalar_types::ValueTypeError>(
                    selected,
                    || Ok(())
                )
                .unwrap()
        );
    }
}
fn assert_json_list_declaration(expression: &crate::analysis::TypedExpr) {
    let DataType::List(item) = expression.value_type.data_type() else {
        panic!("expected List");
    };
    assert_eq!(item.data_type(), &DataType::LargeBinary);
    assert_eq!(
        expression
            .value_type
            .value_type()
            .child_type_at(0)
            .unwrap()
            .domain(),
        Some(novarocks_scalar_types::ValueLogicalType::Json)
    );
    assert!(item.metadata().as_arc().is_none());
}
fn assert_json_list_scalar_owner(expression: &crate::analysis::TypedExpr, expected_id: &str) {
    assert_json_list_declaration(expression);
    assert_exact_list_scalar_owner(expression, expected_id);
}

#[test]
fn json_array_literal_and_concat_keep_complete_exact_owner_bindings() {
    let expression =
            analyze_projection_expr(sql_catalog![Text, Collection, Conversion, Json], "select [JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON), null]")
                .unwrap();
    assert_json_list_scalar_owner(&expression, "builtin.scalar/__array_literal/v1");
    for (sql, source_carrier, source_domain) in [
        (
            "select CAST([JSON_OBJECT('k' VALUE 1 RETURNING JSON), null] AS ARRAY<json>)",
            DataType::LargeBinary,
            novarocks_scalar_types::ValueLogicalType::Json,
        ),
        (
            "select CAST([] AS ARRAY<json>)",
            DataType::Null,
            novarocks_scalar_types::ValueLogicalType::Physical,
        ),
        (
            "select CAST([null] AS ARRAY<json>)",
            DataType::Null,
            novarocks_scalar_types::ValueLogicalType::Physical,
        ),
    ] {
        let expression =
            analyze_projection_expr(sql_catalog![Text, Collection, Conversion, Json], sql).unwrap();
        assert_json_list_declaration(&expression);
        let ExprKind::Cast {
            expr, cast_mode, ..
        } = &expression.kind
        else {
            panic!("ordinary outer CAST")
        };
        assert_eq!(
            *cast_mode,
            Some(novarocks_scalar_types::TrinoCastMode::Explicit)
        );
        assert_exact_list_scalar_owner(expr, "builtin.scalar/__array_literal/v1");
        let child = expr.value_type.child_at(0).unwrap();
        assert_eq!(child.data_type(), &source_carrier);
        assert_eq!(child.logical_type(), source_domain);
        assert!(!expr.value_type.nullable());
    }
    for sql in [
        "select concat([JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)], CAST(ARRAY[] AS ARRAY(JSON)))",
        "select concat(cast(['not JSON', '123'] as array<json>), CAST(ARRAY[] AS ARRAY(JSON)))",
        "with q as (select cast(['not JSON', '123'] as array<json>) as j) select concat(j, CAST(ARRAY[] AS ARRAY(JSON))) from q",
        "select concat(j2, CAST(ARRAY[] AS ARRAY(JSON))) from (select j as j2 from (select cast(['not JSON','123'] as array<json>) as j) p) q",
        "select concat(CAST([JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] AS ARRAY<json>), CAST(ARRAY[] AS ARRAY(JSON)))",
        "select concat(cast([JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as array<json>), CAST(ARRAY[] AS ARRAY(JSON)))",
        "with q as (select [JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as j) select concat(j, CAST(ARRAY[] AS ARRAY(JSON))) from q",
        "select concat(j2, CAST(ARRAY[] AS ARRAY(JSON))) from (select j as j2 from (select [JSON_OBJECT('k' VALUE 1 RETURNING JSON),JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as j) p) q",
        "select concat(j, CAST(ARRAY[] AS ARRAY(JSON))) from (values ([JSON_OBJECT('k' VALUE 1 RETURNING JSON),JSON_OBJECT('k' VALUE 2 RETURNING JSON)]), (null)) q(j)",
        "select concat(j, CAST(ARRAY[] AS ARRAY(JSON))) from (select [JSON_OBJECT('k' VALUE 1 RETURNING JSON),JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as j union all select null) q",
        "select concat(case when true then [JSON_OBJECT('k' VALUE 1 RETURNING JSON),JSON_OBJECT('k' VALUE 2 RETURNING JSON)] else null end, CAST(ARRAY[] AS ARRAY(JSON)))",
    ] {
        let expression =
            analyze_projection_expr(sql_catalog![Text, Collection, Conversion, Json], sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_json_list_scalar_owner(&expression, "builtin.scalar/concat/v1");
    }
    for (sql, cast_boundary, owner_id) in [
        (
            r#"select ['{"k":1}', '{"k":2}']"#,
            false,
            "builtin.scalar/__array_literal/v1",
        ),
        (
            "select CAST([JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] AS ARRAY<varchar>)",
            true,
            "builtin.scalar/__array_literal/v1",
        ),
        (
            r#"select concat(['{"k":1}', '{"k":2}'], CAST(ARRAY[] AS ARRAY(VARCHAR)))"#,
            false,
            "builtin.scalar/concat/v1",
        ),
        (
            "select concat(cast([JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as array<varchar>), CAST(ARRAY[] AS ARRAY(VARCHAR)))",
            false,
            "builtin.scalar/concat/v1",
        ),
    ] {
        let expression =
            analyze_projection_expr(sql_catalog![Text, Collection, Conversion, Json], sql).unwrap();
        let DataType::List(item) = expression.value_type.data_type() else {
            panic!("expected List")
        };
        assert_eq!(
            novarocks_scalar_types::arrow_logical_type::logical_type_of_field(item),
            None
        );
        assert_eq!(
            expression.value_type.child_at(0).unwrap().logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        );
        if cast_boundary {
            let ExprKind::Cast {
                expr, cast_mode, ..
            } = &expression.kind
            else {
                panic!("ordinary outer CAST")
            };
            assert_eq!(
                *cast_mode,
                Some(novarocks_scalar_types::TrinoCastMode::Explicit)
            );
            assert_json_list_scalar_owner(expr, owner_id);
        } else {
            assert_exact_list_scalar_owner(&expression, owner_id);
        }
    }
}

#[test]
fn array_agg_distinct_preserves_the_scalar_json_owner() {
    let error = analyze_projection_expr(
        sql_catalog![Collection, Json, Aggregate],
        "select array_agg(distinct ARRAY[JSON_OBJECT('2' VALUE 3 RETURNING JSON)])",
    )
    .unwrap_err();
    assert!(
        error.contains("can't rewrite distinct to group by on (array<json>)."),
        "{error}"
    );
    let expression = analyze_projection_expr(
        sql_catalog![Collection, Json, Aggregate],
        "select array_agg(distinct JSON_OBJECT('2' VALUE 3 RETURNING JSON))",
    )
    .unwrap();
    let ExprKind::AggregateCall {
        resolved,
        distinct: true,
        ..
    } = &expression.kind
    else {
        panic!("expected the original DISTINCT aggregate");
    };
    assert_eq!(
        resolved.function_id.as_str(),
        "builtin.aggregate/array_agg/v1"
    );
    assert_eq!(
        resolved.selected.overload.as_str(),
        "builtin.aggregate/array_agg/(any)->derived"
    );
    assert!(
        resolved
            .aggregate_state_source()
            .is_some_and(|state| state.distinct)
    );
    assert_array_agg_json_owner(&expression);
}

fn assert_array_agg_json_owner(expression: &crate::analysis::TypedExpr) {
    let DataType::List(item) = &expression.value_type.data_type() else {
        panic!("expected List");
    };
    assert_eq!(item.data_type(), &DataType::LargeBinary);
    assert_eq!(
        expression
            .value_type
            .value_type()
            .child_type_at(0)
            .unwrap()
            .domain(),
        Some(novarocks_scalar_types::ValueLogicalType::Json)
    );
    assert!(item.metadata().as_arc().is_none());
    let (binding, arguments) = match &expression.kind {
        ExprKind::AggregateCall { resolved, args, .. } => (resolved, args),
        ExprKind::WindowCall {
            aggregate_binding: Some(binding),
            args,
            ..
        } => (binding, args),
        _ => panic!("expected direct exact aggregate owner"),
    };
    let result = crate::functions::aggregate_result_type(binding);
    assert_eq!(&expression.value_type, result);
    assert_eq!(
        arguments[0].value_type.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Json
    );
    if binding.logical_argument_count == binding.selected.argument_types.len() {
        let state = binding.selected.aggregate.as_ref().unwrap();
        let DataType::List(item) = state.intermediate_type.data_type() else {
            panic!("expected mergeable List state");
        };
        assert!(item.metadata().as_arc().is_none());
        assert_eq!(
            state
                .intermediate_type
                .value_type()
                .child_type_at(0)
                .unwrap()
                .domain(),
            arguments[0].value_type.value_type().domain(),
        );
    } else {
        assert!(binding.selected.aggregate.is_none());
    }
}

#[test]
fn lag_and_lead_bind_common_value_and_validate_original_window_shape() {
    for name in ["lag", "lead"] {
        let statement =
            format!("SELECT {name}(CAST(1 AS INTEGER), 0, BIGINT '2') OVER (ORDER BY 1)");
        let expression = analyze_projection_expr(sql_catalog![Window], &statement).unwrap();
        assert_eq!(expression.value_type.data_type(), &DataType::Int64);
        let ExprKind::WindowCall { args, .. } = expression.kind else {
            panic!("window selection");
        };
        assert!(
            args.iter()
                .all(|argument| argument.value_type.data_type() == &DataType::Int64)
        );
        let missing_order =
            analyze_projection_expr(sql_catalog![Window], &format!("SELECT {name}(1) OVER ()"))
                .unwrap_err();
        assert!(missing_order.contains("requires an ORDER BY window clause"));
        let explicit_frame = analyze_projection_expr(sql_catalog![Window], &format!(
                "SELECT {name}(1) OVER (ORDER BY 1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
            )).unwrap_err();
        assert!(explicit_frame.contains("Cannot specify a window frame"));
        assert!(
            analyze_projection_expr(
                sql_catalog![Window],
                &format!("SELECT {name}('a', 1, 2) OVER (ORDER BY 1)")
            )
            .is_err()
        );
    }
}

#[test]
fn approximate_aggregate_sql_selects_exact_supported_and_declared_overloads() {
    let installation = installation![Collection, Aggregate];

    for (sql, expected) in [
        ("SELECT approx_distinct(TRUE)", DataType::Int64),
        ("SELECT approx_percentile(2, 0.5)", DataType::Int64),
        (
            "SELECT approx_percentile(CAST(2 AS REAL), 1.9, DOUBLE '0.5')",
            DataType::Float32,
        ),
    ] {
        assert_eq!(
            analyze_projection_expr(sql_catalog![Collection, Aggregate], sql)
                .unwrap()
                .value_type
                .data_type(),
            &expected
        );
    }
    let output = analyze_projection_expr(
        sql_catalog![Collection, Aggregate],
        "SELECT approx_percentile(2, ARRAY[0, 1])",
    )
    .unwrap()
    .value_type;
    assert!(
        matches!(output.data_type(), DataType::List(item) if item.data_type() == &DataType::Int64)
    );
    let output = analyze_projection_expr(
        sql_catalog![Collection, Aggregate],
        "SELECT approx_most_frequent(2, 'a', 100001)",
    )
    .unwrap()
    .value_type;
    assert!(matches!(output.data_type(), DataType::Map(..)));
    for (sql, missing) in [
        ("SELECT approx_distinct(TRUE, 0.02)", "(bool,f64)->i64"),
        (
            "SELECT approx_percentile(2, 1.0, 0.5, 0.02)",
            "(i64,f64,f64,f64)->i64",
        ),
    ] {
        let resolved = analyze_projection_expr(sql_catalog![Collection, Aggregate], sql).unwrap();
        let ExprKind::AggregateCall { resolved, .. } = resolved.kind else {
            panic!("expected typed aggregate");
        };
        assert!(resolved.selected.overload.as_str().ends_with(missing));
    }
    let functions = (installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog)
        .snapshot_with_execution(installation.clone());
    let distinct = analyze_projection_expr_with_function_catalog(
        "SELECT approx_most_frequent(DISTINCT 2, 'a', 100001)",
        functions.as_ref(),
    )
    .unwrap();
    let ExprKind::AggregateCall { resolved, .. } = distinct.kind else {
        panic!("expected typed aggregate");
    };
    assert!(
        resolved
            .selected
            .overload
            .as_str()
            .ends_with("(i64,varchar,i64)->map<varchar,i64>")
    );
}

#[test]
fn array_agg_freezes_json_output_separately_from_physical_binding() {
    for sql in [
        "select array_agg(JSON_OBJECT('2' VALUE 3 RETURNING JSON))",
        "select array_agg(json_parse('[1]'))",
        "select array_agg(j2) from (select j as j2 from (select cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json) as j) p) s",
        "select array_agg(j) from (values (cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json)), (null)) q(j)",
        "select array_agg(j) from (select cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json) as j union all select null) q",
        "select array_agg(case when true then JSON_OBJECT('k' VALUE 1 RETURNING JSON) else null end)",
        "select array_agg(case when true then JSON_OBJECT('k' VALUE 1 RETURNING JSON) else JSON_OBJECT('k' VALUE 2 RETURNING JSON) end)",
        "select array_agg(json_parse('{\"k\":1}'))",
        "select array_agg(cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json))",
        "select array_agg(JSON_OBJECT('k' VALUE 1 RETURNING JSON) order by 1 desc)",
        "select array_agg(JSON_OBJECT('k' VALUE 1 RETURNING JSON)) over ()",
        "select array_agg(j) from (select JSON_OBJECT('k' VALUE 1 RETURNING JSON) as j) s",
        "select array_agg(j) from (select cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json) as j) s",
        "with s as (select cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json) as j) select array_agg(j) from s",
        "with s as (select JSON_OBJECT('k' VALUE 1 RETURNING JSON) as j) select array_agg(a.j) from s a, s b",
        "select array_agg(j) from (select JSON_OBJECT('k' VALUE 1 RETURNING JSON) as j union all select JSON_OBJECT('k' VALUE 2 RETURNING JSON)) s",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Json, Aggregate], sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_array_agg_json_owner(&expression);
    }
    for sql in [
        "select array_agg(JSON_ARRAY(1 NULL ON NULL RETURNING JSON))",
        "select array_agg(JSON_ARRAY(1 NULL ON NULL RETURNING JSON)) where false",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Json, Aggregate], sql).unwrap();
        assert_array_agg_json_owner(&expression);
    }
}

#[test]
fn array_agg_string_values_do_not_gain_json_semantics() {
    use novarocks_scalar_types::{ValueKind, ValueLogicalType};
    for sql in [
        "select array_agg('{\"k\":1}')",
        "select array_agg(cast(cast('not JSON' as json) as varchar))",
        "with q as (select cast(cast('not JSON' as json) as varchar) as j) select array_agg(j) from q",
        "select array_agg(j2) from (select j as j2 from (select cast(cast('not JSON' as json) as varchar) as j) p) q",
        "select array_agg(j) from (values (cast('{\"k\":1}' as varchar)), (null)) q(j)",
        "select array_agg(cast(JSON_OBJECT('k' VALUE 1) as varchar))",
        "select array_agg(case when true then cast(JSON_OBJECT('k' VALUE 1) as varchar) else cast(JSON_OBJECT('k' VALUE 2) as varchar) end)",
        "select array_agg(j) from (select cast(JSON_OBJECT('k' VALUE 1) as varchar) as j) s",
        "with s as (select cast(JSON_OBJECT('k' VALUE 1) as varchar) as j) select array_agg(j) from s",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Json, Aggregate], sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let ValueKind::List(item) = expression.value_type.value_type().kind() else {
            panic!("expected List");
        };
        assert!(
            matches!(
                item.kind(),
                ValueKind::String | ValueKind::BoundedCharacter(_)
            ),
            "{sql}"
        );
        assert!(matches!(expression.kind, ExprKind::AggregateCall { .. }));
    }
    let typed_json = analyze_projection_expr(
        sql_catalog![Json, Aggregate],
        "select array_agg(cast('not JSON' as json))",
    )
    .unwrap();
    assert_eq!(
        typed_json.value_type.child_at(0).unwrap().logical_type(),
        ValueLogicalType::Json
    );
    let mixed = analyze_projection_expr(sql_catalog![Json, Aggregate],
            "select array_agg(j) from (values (cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json)), ('{\"k\":2}')) q(j)",
        ).unwrap_err();
    assert!(mixed.contains("do not have a common Trino type"), "{mixed}");
}

#[test]
fn array_agg_catalog_json_provenance_survives_alias_and_cte_rebinding() {
    struct JsonCatalog;
    impl PlannerTableProvider for JsonCatalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            // Use the existing resolved table constructor so the logical tag
            // comes from catalog metadata, not a name or physical-type guess.
            let planner = crate::planner::table::TableDef {
                name: table.into(),
                columns: vec![
                    novarocks_catalog_types::schema::ColumnDef {
                        name: "j".into(),
                        data_type: DataType::LargeBinary,
                        nullable: true,
                        write_default: None,
                        logical_type: Some(novarocks_catalog_types::schema::SqlType::Json),
                    },
                    novarocks_catalog_types::schema::ColumnDef {
                        name: "ja".into(),
                        data_type: DataType::List(std::sync::Arc::new(
                            arrow::datatypes::Field::new("item", DataType::LargeBinary, true),
                        )),
                        nullable: true,
                        write_default: None,
                        logical_type: Some(novarocks_catalog_types::schema::SqlType::Array(
                            Box::new(novarocks_catalog_types::schema::SqlType::Json),
                        )),
                    },
                ],
                iceberg_row_lineage_metadata_columns: vec![],
                source: ScanSource::Sql(SqlScanSource::new(
                    SqlTableBindingId::new(
                        SqlTableBindingScopeId::new(NonZeroU64::new(44).unwrap()),
                        NonZeroU32::new(1).unwrap(),
                    ),
                    SqlTableIdentity {
                        catalog: catalog.unwrap_or("default_catalog").into(),
                        namespace: database.into(),
                        table: table.into(),
                    },
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    },
                )),
            };
            Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }
    for sql in [
        "select array_agg(j) from json_input",
        "select array_agg(q.payload) from (select j as renamed from json_input) q(payload)",
        "with q as (select j as payload from json_input) select array_agg(payload) from q",
    ] {
        let expression = analyze_projection_expr_with_catalog(
            sql,
            &JsonCatalog,
            sql_catalog![Collection, Aggregate],
        )
        .unwrap();
        assert_array_agg_json_owner(&expression);
    }
    for sql in [
        "select concat(ja, CAST(ARRAY[] AS ARRAY(JSON))) from json_input",
        "select concat(q.payload, CAST(ARRAY[] AS ARRAY(JSON))) from (select ja as renamed from json_input) q(payload)",
        "with q as (select ja as payload from json_input) select concat(payload, CAST(ARRAY[] AS ARRAY(JSON))) from q",
    ] {
        let expression = analyze_projection_expr_with_catalog(
            sql,
            &JsonCatalog,
            sql_catalog![Collection, Aggregate],
        )
        .unwrap();
        assert_json_list_scalar_owner(&expression, "builtin.scalar/concat/v1");
    }
}

struct UnaryInputCatalog {
    key_type: DataType,
    nullable: bool,
    logical_type: Option<novarocks_catalog_types::schema::SqlType>,
}

impl PlannerTableProvider for UnaryInputCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        if table != "unary_input" {
            return Err(format!("table not found: {table}"));
        }
        let column = |name: &str, data_type, nullable| novarocks_catalog_types::schema::ColumnDef {
            name: name.to_string(),
            data_type,
            nullable,
            write_default: None,
            logical_type: None,
        };
        let planner = crate::planner::table::TableDef {
            name: table.to_string(),
            columns: vec![
                column("v", DataType::Int64, false),
                novarocks_catalog_types::schema::ColumnDef {
                    logical_type: self.logical_type.clone(),
                    ..column("k", self.key_type.clone(), self.nullable)
                },
            ],
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new(
                    SqlTableBindingScopeId::new(NonZeroU64::new(44).unwrap()),
                    NonZeroU32::new(1).unwrap(),
                ),
                SqlTableIdentity {
                    catalog: catalog.unwrap_or("default_catalog").to_string(),
                    namespace: database.to_string(),
                    table: table.to_string(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        };
        Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
            catalog, database, planner,
        ))
    }
}

#[test]
fn scalar_sequence_selects_exact_bigint_and_date_declarations() {
    for (sql, item) in [
        ("SELECT sequence(1, 3)", DataType::Int64),
        ("SELECT sequence(1, 3, 2)", DataType::Int64),
        (
            "SELECT sequence(DATE '2025-10-01', DATE '2025-10-03')",
            DataType::Date32,
        ),
    ] {
        let selected = analyze_projection_expr(sql_catalog![Collection], sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let ExprKind::FunctionCall { binding, .. } = &selected.kind else {
            panic!("selected sequence call")
        };
        assert_eq!(binding.function_id.as_str(), "builtin.scalar/sequence/v1");
        let DataType::List(actual) = selected.value_type.data_type() else {
            panic!("sequence result ARRAY")
        };
        assert_eq!(actual.data_type(), &item);
    }
    for sql in [
        "SELECT sequence('a', 'b')",
        "SELECT sequence(1)",
        "SELECT array_generate(1, 3)",
    ] {
        assert!(
            analyze_projection_expr(sql_catalog![Collection], sql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn strict_unary_minus_preserves_column_type_and_null_domain() {
    for key_type in [
        DataType::Int64,
        DataType::Float64,
        DataType::Decimal128(18, 9),
        DataType::Decimal256(60, 2),
    ] {
        for nullable in [false, true] {
            let catalog = UnaryInputCatalog {
                key_type: key_type.clone(),
                nullable,
                logical_type: None,
            };
            let expression = analyze_projection_expr_with_catalog(
                "select -k from unary_input",
                &catalog,
                sql_catalog![Numeric],
            )
            .unwrap();
            assert_eq!(expression.value_type.data_type().clone(), key_type);
            assert_eq!(expression.value_type.nullable(), nullable);
            let operand = crate::common::negation::typed_operand(&expression)
                .expect("expected a bound numeric negation");
            assert!(matches!(operand.kind, ExprKind::ColumnRef { .. }));
            assert_eq!(operand.value_type.data_type().clone(), key_type);
            assert_eq!(operand.value_type.nullable(), nullable);
        }
    }
    for nullable in [false, true] {
        let catalog = UnaryInputCatalog {
            key_type: DataType::Int64,
            nullable,
            logical_type: None,
        };
        let expression = analyze_projection_expr_with_catalog(
            "select bitwise_not(k) from unary_input",
            &catalog,
            sql_catalog![Numeric],
        )
        .unwrap();
        assert_eq!(expression.value_type.data_type().clone(), DataType::Int64);
        assert!(expression.value_type.nullable());
        let operand = named_bitwise_not_operand(&expression);
        assert!(matches!(operand.kind, ExprKind::ColumnRef { .. }));
        assert_eq!(operand.value_type.data_type().clone(), DataType::Int64);
        assert_eq!(operand.value_type.nullable(), nullable);
    }
}

fn checked_largeint_null(
    control: &crate::compiler::SqlCompileControl,
) -> novarocks_functions::ConstantValue {
    use novarocks_scalar_types::{CompilePhase, FunctionValueType, ValueLogicalType};

    let value_type = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    novarocks_functions::ConstantValue::null(
        std::sync::Arc::new(value_type.try_to_field("largeint_null").unwrap()),
        value_type,
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        control,
    )
    .unwrap()
}

#[test]
fn unknown_arguments_keep_operator_specific_ambiguity_and_width() {
    let error =
        analyze_projection_expr(sql_catalog![Numeric, Temporal], "select NULL+NULL").unwrap_err();
    assert!(
        error.contains("arguments (unknown, unknown). Add explicit type casts. Candidates are: "),
        "{error}"
    );
    assert!(error.contains("(tinyint, tinyint) -> tinyint"), "{error}");
    assert!(error.contains("interval day"), "{error}");
    let result =
        analyze_projection_expr(sql_catalog![Numeric, Temporal], "select NULL%NULL").unwrap();
    assert_eq!(
        result.value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Int8, true)
    );
}

fn comparison_operands(expression: &TypedExpr) -> Vec<&TypedExpr> {
    if let Some((_, [left, right])) = crate::common::binary_operator::typed_comparison(expression) {
        return vec![left, right];
    }
    if let Some((probe, candidates)) = crate::common::binary_operator::typed_in_list(expression) {
        return std::iter::once(probe).chain(candidates).collect();
    }
    let (initializer, body) = match &expression.kind {
        ExprKind::Let {
            initializer, body, ..
        } => (Some(initializer.as_ref()), body.as_ref()),
        _ => (None, expression),
    };
    if let ExprKind::BooleanConnective {
        left,
        op: crate::common::BooleanOp::ExpandedConjunction,
        right,
        ..
    } = &body.kind
    {
        let Some((BinOp::Le, [low, probe])) =
            crate::common::binary_operator::typed_comparison(left)
        else {
            panic!("expected the original lower comparison");
        };
        let Some((BinOp::Le, [_, high])) = crate::common::binary_operator::typed_comparison(right)
        else {
            panic!("expected the original upper comparison");
        };
        return vec![initializer.unwrap_or(probe), low, high];
    }
    match &expression.kind {
        ExprKind::Case {
            operand: Some(operand),
            when_then,
            ..
        } => std::iter::once(operand.as_ref())
            .chain(when_then.iter().map(|(label, _)| label))
            .collect(),
        _ => panic!("expected comparison-bearing expression"),
    }
}

#[test]
fn comparisons_freeze_exact_largeint_domains_without_identity_casts() {
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

    for nullable in [false, true] {
        let catalog = UnaryInputCatalog {
            key_type: DataType::FixedSizeBinary(16),
            nullable,
            logical_type: Some(novarocks_catalog_types::schema::SqlType::LargeInt),
        };
        let analyze =
            |sql| analyze_projection_expr_with_catalog(sql, &catalog, sql_catalog![Value]);
        let expected_largeint = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            nullable,
            ValueLogicalType::LargeInt,
        )
        .unwrap();
        // Different numeric domains have no implicit Trino common type.
        for sql in [
            "SELECT k = 1 FROM unary_input",
            "SELECT k IN (1, CAST(2 AS INTEGER)) FROM unary_input",
            "SELECT k BETWEEN 1 AND CAST(2 AS INTEGER) FROM unary_input",
            "SELECT CASE k WHEN 1 THEN 7 WHEN CAST(2 AS INTEGER) THEN 8 ELSE 9 END FROM unary_input",
        ] {
            let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
            let error = super::super::analyze(sql_catalog![Value], &query, &catalog, "default")
                .unwrap_err();
            assert_eq!(
                error.kind(),
                crate::analyze_error::AnalyzeErrorKind::TypeMismatch,
                "{sql}"
            );
            assert!(
                error.message().contains("common Trino type"),
                "{sql}: {error}"
            );
        }
        for (sql, operand_count, result) in [
            ("select k=k from unary_input", 2, DataType::Boolean),
            ("select k IN (k,k) from unary_input", 3, DataType::Boolean),
            (
                "select k BETWEEN k AND k from unary_input",
                3,
                DataType::Boolean,
            ),
            (
                "select CASE k WHEN k THEN 7 WHEN k THEN 8 ELSE 9 END from unary_input",
                3,
                DataType::Int32,
            ),
        ] {
            let expression = analyze(sql).unwrap();
            let operands = comparison_operands(&expression);
            assert_eq!(operands.len(), operand_count, "{sql}");
            for operand in operands {
                assert!(matches!(operand.kind, ExprKind::ColumnRef { .. }), "{sql}");
                assert_eq!(operand.value_type, expected_largeint, "{sql}");
            }
            let result_nullable = nullable || result == DataType::Int32;
            assert_eq!(
                expression.value_type,
                FunctionValueType::new(result, result_nullable),
                "{sql}"
            );
        }
    }
}

#[test]
fn comparison_null_targets_keep_largeint_identity_and_original_nullability() {
    use novarocks_scalar_types::{FunctionValueType, TrinoCastMode, ValueLogicalType};

    let catalog = UnaryInputCatalog {
        key_type: DataType::FixedSizeBinary(16),
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::LargeInt),
    };
    let original_type = FunctionValueType::try_with_logical_type(
        catalog.key_type.clone(),
        false,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let target_type = original_type.with_nullable(true).unwrap();
    let unknown = FunctionValueType::new(DataType::Null, true);
    let control = crate::compiler::SqlCompileControl::unbounded();
    let computed_null =
        analyze_projection_expr(sql_catalog![Collection, Value], "select element_at([],1)")
            .unwrap();
    assert!(matches!(computed_null.kind, ExprKind::FunctionCall { .. }));

    for (sql, null_count, computed) in [
        ("select k=NULL from unary_input", 1, false),
        ("select k IN (NULL,NULL) from unary_input", 2, false),
        ("select k BETWEEN NULL AND NULL from unary_input", 2, false),
        (
            "select CASE k WHEN NULL THEN 7 WHEN NULL THEN 8 ELSE 9 END from unary_input",
            2,
            false,
        ),
        ("select k=element_at([],1) from unary_input", 1, true),
    ] {
        let expression =
            analyze_projection_expr_with_catalog(sql, &catalog, sql_catalog![Collection, Value])
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let operands = comparison_operands(&expression);
        assert_eq!(operands.len(), 1 + null_count, "{sql}");
        assert!(
            matches!(&operands[0].kind, ExprKind::ColumnRef { column, .. } if column == "k"),
            "{sql}"
        );
        assert_eq!(operands[0].value_type, original_type, "{sql}");
        for operand in &operands[1..] {
            assert_eq!(operand.value_type, target_type, "{sql}");
            let ExprKind::Cast {
                cast_mode: Some(TrinoCastMode::Implicit),
                expr,
                target,
                ..
            } = &operand.kind
            else {
                panic!("expected exact implicit NULL conversion: {sql}");
            };
            assert_eq!(expr.value_type, unknown, "{sql}");
            assert_eq!(target, target_type.data_type(), "{sql}");
            novarocks_functions::PreparedCastRecipe::try_new_trino(
                &expr.value_type,
                &operand.value_type,
                TrinoCastMode::Implicit,
                &control,
            )
            .unwrap_or_else(|error| panic!("{sql}: {error}"));

            if computed {
                assert!(
                    crate::analysis::expr_identity::typed_expr_semantically_eq(
                        expr,
                        &computed_null,
                        &control,
                    )
                    .unwrap(),
                    "nonliteral NULL keeps its original invocation and arguments: {sql}"
                );
            } else {
                assert!(
                    super::super::value_conversion::constant_is_null(
                        expr,
                        crate::constant::test_constant_policy(),
                        &control
                    )
                    .unwrap(),
                    "literal NULL keeps its original constant source: {sql}"
                );
            }
        }
        assert!(expression.value_type.nullable(), "{sql}");
    }

    let expression = analyze_projection_expr_with_catalog(
        "SELECT k = CASE WHEN TRUE THEN NULL ELSE k END FROM unary_input",
        &catalog,
        sql_catalog![Collection, Value],
    )
    .unwrap();
    let operands = comparison_operands(&expression);
    assert!(!operands[0].value_type.nullable());
    assert_eq!(operands[1].value_type, target_type);
    assert!(matches!(operands[1].kind, ExprKind::Case { .. }));
}

#[test]
fn explicit_json_text_comparison_channels_invoke_exact_semantic_conversion() {
    use novarocks_scalar_types::ValueLogicalType;
    let catalog = UnaryInputCatalog {
        key_type: DataType::LargeBinary,
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::Json),
    };
    for sql in [
        "select CAST(k AS VARCHAR)='text' from unary_input",
        "select CAST(k AS VARCHAR) IN ('text','other') from unary_input",
        "select CAST(k AS VARCHAR) BETWEEN 'a' AND 'z' from unary_input",
        "select CASE CAST(k AS VARCHAR) WHEN 'text' THEN 7 ELSE 9 END from unary_input",
    ] {
        let expression =
            analyze_projection_expr_with_catalog(sql, &catalog, sql_catalog![Value]).unwrap();
        let operands = comparison_operands(&expression);
        for (ordinal, operand) in operands.iter().enumerate() {
            assert_eq!(
                operand.value_type.logical_type(),
                ValueLogicalType::Physical,
                "{sql}"
            );
            assert_eq!(
                operand.value_type.data_type().clone(),
                DataType::Utf8View,
                "{sql}"
            );
            // Explicit CAST declares a nullable result; literal labels
            // retain their original non-null declaration.
            assert_eq!(operand.value_type.nullable(), ordinal == 0, "{sql}");
        }
        let ExprKind::Cast {
            expr: original,
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
            target: DataType::Utf8View,
            ..
        } = &operands[0].kind
        else {
            panic!("expected explicit JSON to VARCHAR CAST: {sql}");
        };
        assert_eq!(original.value_type.logical_type(), ValueLogicalType::Json);
        assert!(matches!(original.kind, ExprKind::ColumnRef { .. }));
        for label in operands.iter().skip(1) {
            let ExprKind::Cast {
                expr: original,
                cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
                ..
            } = &label.kind
            else {
                panic!("expected the selected comparison type for {sql}");
            };
            assert!(matches!(
                original.kind,
                ExprKind::Literal(LiteralValue::String(_))
            ));
            assert!(matches!(
                original.value_type.value_type().kind(),
                novarocks_scalar_types::ValueKind::BoundedCharacter(_)
            ));
        }
    }
}

#[test]
fn implicit_json_comparison_channels_reject_foreign_domains() {
    let catalog = UnaryInputCatalog {
        key_type: DataType::LargeBinary,
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::Json),
    };
    for sql in [
        "select k='text' from unary_input",
        "select k IN ('text','other') from unary_input",
        "select k BETWEEN 'a' AND 'z' from unary_input",
        "select CASE k WHEN 'text' THEN 7 ELSE 9 END from unary_input",
    ] {
        let error =
            analyze_projection_expr_with_catalog(sql, &catalog, sql_catalog![Value]).unwrap_err();
        assert!(
            error.contains("Cannot apply operator: json"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn strict_negation_requires_numeric_type_and_preserves_typed_null_operands() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    for sql in ["select -NULL", "select -element_at([],1)"] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let error = super::super::analyze_with_function_catalog(
            &query,
            &EmptyCatalog,
            "default",
            sql_catalog![Numeric, Collection, Temporal],
            crate::constant::test_constant_policy(),
            &control,
        )
        .expect_err("untyped negation operand");
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::AmbiguousFunctionCall
        );
        let message = error.message();
        assert!(message.starts_with("Could not choose a best candidate for arguments (unknown). Add explicit type casts. Candidates are: "), "{sql}: {error}");
        assert!(message.contains("(tinyint) -> tinyint"), "{sql}: {error}");
        assert!(message.contains("interval day"), "{sql}: {error}");
        assert!(!message.contains("largeint"), "{sql}: {error}");
    }

    let expected = novarocks_scalar_types::FunctionValueType::new(DataType::Int16, true);
    for sql_operand in [
        "cast(NULL as smallint)",
        "cast(element_at([],1) as smallint)",
    ] {
        let original = analyze_projection_expr(
            sql_catalog![Numeric, Collection, Temporal],
            &format!("select {sql_operand}"),
        )
        .unwrap();
        let expression = analyze_projection_expr(
            sql_catalog![Numeric, Collection, Temporal],
            &format!("select -{sql_operand}"),
        )
        .unwrap();
        let operand = crate::common::negation::typed_operand(&expression)
            .expect("strict negation retains its exact binding and operand");
        assert_eq!(expression.value_type, expected);
        assert_eq!(operand.value_type, expected);
        assert!(
            crate::analysis::expr_identity::typed_expr_semantically_eq(
                operand, &original, &control
            )
            .unwrap(),
            "{sql_operand}"
        );
    }
}

#[test]
fn named_bitwise_not_resolves_unknown_null_without_erasing_a_nonliteral_argument() {
    use novarocks_scalar_types::FunctionValueType;

    let expected = FunctionValueType::new(DataType::Int64, true);
    let literal = analyze_projection_expr(
        sql_catalog![Numeric, Collection],
        "select bitwise_not(NULL)",
    )
    .unwrap();
    assert_eq!(literal.value_type, expected);
    let operand = named_bitwise_not_operand(&literal);
    assert_eq!(operand.value_type, expected);
    assert!(matches!(
        operand.kind,
        ExprKind::Literal(LiteralValue::Null)
    ));

    let nonliteral = analyze_projection_expr(
        sql_catalog![Numeric, Collection],
        "select bitwise_not(element_at([],1))",
    )
    .unwrap();
    assert_eq!(nonliteral.value_type, expected);
    let operand = named_bitwise_not_operand(&nonliteral);
    assert_eq!(operand.value_type, expected);
    let ExprKind::Cast { expr, target, .. } = &operand.kind else {
        panic!("named bitwise_not must bind the Unknown argument at its selected integer width");
    };
    assert_eq!(target, &DataType::Int64);
    assert_eq!(
        expr.value_type,
        FunctionValueType::new(DataType::Null, true)
    );
    let ExprKind::FunctionCall { name, .. } = &expr.kind else {
        panic!("bitwise_not must keep the original nonliteral NULL argument");
    };
    assert_eq!(name, "element_at");

    let control = crate::compiler::SqlCompileControl::unbounded();
    for sql in ["CAST(NULL AS BIGINT)", "CAST(element_at([], 1) AS BIGINT)"] {
        let original =
            analyze_projection_expr(sql_catalog![Numeric, Collection], &format!("SELECT {sql}"))
                .unwrap();
        let bound = analyze_projection_expr(
            sql_catalog![Numeric, Collection],
            &format!("SELECT bitwise_not({sql})"),
        )
        .unwrap();
        assert_eq!(bound.value_type, expected);
        assert!(
            crate::analysis::expr_identity::typed_expr_semantically_eq(
                named_bitwise_not_operand(&bound),
                &original,
                &control,
            )
            .unwrap(),
            "{sql}"
        );
    }
}

fn named_bitwise_not_operand(expression: &TypedExpr) -> &TypedExpr {
    let ExprKind::FunctionCall { name, args, .. } = &expression.kind else {
        panic!("expected analyzed scalar bitwise_not");
    };
    assert_eq!(name, "bitwise_not");
    let [operand] = args.as_slice() else {
        panic!("expected one bitwise_not argument");
    };
    operand
}

#[test]
fn arithmetic_and_unary_do_not_infer_numeric_identity_from_fixed_binary() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    use std::{
        cell::{Cell, RefCell},
        collections::{HashMap, HashSet},
        rc::Rc,
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let factory = Rc::new(RefCell::new(crate::column_id::ColumnRefFactory::new()));
    let context = super::super::AnalyzerContext {
        purpose: super::super::QueryAnalysisPurpose::Ordinary,
        effects: Default::default(),
        grouping_scope: std::cell::RefCell::new(None),
        materialized_values: None,
        statement_relation: None,
        prepared_parameters: None,
        relation_arguments: None,
        catalog: &EmptyCatalog,
        current_database: "default",
        function_catalog: sql_catalog![Numeric],
        control: &control,
        constant_policy: crate::constant::test_constant_policy(),
        sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
        factory,
        view_stack: Default::default(),
        ctes: HashMap::new(),
        pending_ctes: HashSet::new(),
        next_subquery_id: Cell::new(0),
        collected_subqueries: RefCell::new(Vec::new()),
        cte_registry: RefCell::new(crate::analysis::cte::CTERegistry::new()),
        enclosing: None,
    };
    for logical_type in [ValueLogicalType::Physical, ValueLogicalType::Uuid] {
        let mut scope = context.new_scope();
        scope.add_column(
            None,
            "raw",
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                logical_type,
            )
            .unwrap(),
        );
        for (sql, expected_error) in [
            ("select raw+1", AnalyzeErrorKind::TypeMismatch),
            ("select raw+NULL", AnalyzeErrorKind::TypeMismatch),
            ("select -raw", AnalyzeErrorKind::TypeMismatch),
            ("select bitwise_not(raw)", AnalyzeErrorKind::UnknownFunction),
        ] {
            let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
            let ast::SetExpr::Select(select) = query.body.as_ref() else {
                panic!("select")
            };
            let ast::SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
                panic!("expression")
            };
            assert!(projection_column.alias.is_none(), "anonymous projection");
            let expr = &projection_column.expression;
            let error = context.analyze_expr(expr, &scope).unwrap_err();
            assert_eq!(error.kind(), expected_error, "{sql}: {error}");
            if expected_error == AnalyzeErrorKind::UnknownFunction {
                assert_eq!(error.message(), "no matching declared overload");
            }
        }
    }
    let catalog = UnaryInputCatalog {
        key_type: DataType::FixedSizeBinary(16),
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::LargeInt),
    };
    let registry = sql_catalog![Numeric];
    let negate =
        analyze_projection_expr_with_catalog("select -k from unary_input", &catalog, registry)
            .unwrap();
    assert_eq!(negate.value_type.logical_type(), ValueLogicalType::LargeInt);
    assert!(!negate.value_type.nullable());

    let query = novarocks_sql_parser::parser::parse_query("select bitwise_not(k) from unary_input")
        .unwrap();
    let error = super::super::analyze_with_function_catalog(
        &query,
        &catalog,
        "default",
        registry,
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::UnknownFunction
    );
}

#[test]
fn signed_unary_plus_preserves_literals_nulls_and_real_negate_effects() {
    for (sql, carrier) in [
        ("SELECT +1", DataType::Int32),
        ("SELECT +2147483648", DataType::Int64),
        ("SELECT +(-2147483648)", DataType::Int32),
        ("SELECT +CAST(7 AS TINYINT)", DataType::Int8),
        ("SELECT +CAST(7 AS SMALLINT)", DataType::Int16),
        ("SELECT +CAST(NULL AS INTEGER)", DataType::Int32),
        ("SELECT +CAST(NULL AS BIGINT)", DataType::Int64),
    ] {
        let expected = analyze_projection_expr(
            sql_catalog![Numeric],
            &sql.replacen("SELECT +", "SELECT ", 1),
        )
        .unwrap();
        let actual = analyze_projection_expr(sql_catalog![Numeric], sql).unwrap();
        assert_eq!(actual.value_type, expected.value_type, "{sql}");
        assert_eq!(actual.value_type.data_type(), &carrier, "{sql}");
        assert!(
            crate::analysis::expr_identity::typed_expr_semantically_eq(
                &actual,
                &expected,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap(),
            "original expression identity: {sql}"
        );
    }
    let expression =
        analyze_projection_expr(sql_catalog![Numeric], "SELECT + - -2147483648").unwrap();
    assert_eq!(expression.value_type.data_type(), &DataType::Int32);
    assert!(
        matches!(
            crate::common::negation::typed_operand(&expression).map(|operand| &operand.kind),
            Some(ExprKind::Literal(LiteralValue::Int(-2147483648)))
        ),
        "positive identity cannot erase the original INTEGER negate overflow"
    );
    assert_eq!(super::signed_int_literal_value(&expression), None);
}

#[test]
fn signed_unary_plus_keeps_column_ids_and_anonymous_frozen_output_names() {
    for carrier in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        for nullable in [false, true] {
            let catalog = UnaryInputCatalog {
                key_type: carrier.clone(),
                nullable,
                logical_type: None,
            };
            let query = &novarocks_sql_parser::parser::parse_query("SELECT k, +k FROM unary_input")
                .unwrap();
            let (resolved, ctes, mut factory) =
                super::super::analyze(sql_catalog![Numeric], query, &catalog, "default").unwrap();
            let fields = resolved.output_columns.clone();
            assert_eq!(fields[0].field_name.as_deref(), Some("k"));
            assert_eq!(
                fields[1].field_name, None,
                "AST positive expression remains anonymous"
            );
            let QueryBody::Select(select) = &resolved.body else {
                panic!("select");
            };
            let ExprKind::ColumnRef {
                column_id: first, ..
            } = select.projection[0].expr.kind
            else {
                panic!("original column");
            };
            let ExprKind::ColumnRef {
                column_id: positive,
                ..
            } = select.projection[1].expr.kind
            else {
                panic!("identity keeps original reference");
            };
            assert_eq!(first, positive);
            assert_eq!(
                select.projection[0].expr.value_type,
                select.projection[1].expr.value_type
            );
            assert_eq!(fields[1].value_type.data_type(), &carrier);
            assert_eq!(fields[1].value_type.nullable(), nullable);
            let plan = crate::planner::plan_query(
                resolved,
                ctes,
                &Default::default(),
                &mut factory,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
            let columns = crate::planner::plan_output_columns(&plan).unwrap();
            let root = crate::compiler::root_output::RootOutputSemantics::bind_analyzed(
                &fields, &columns, &factory,
            )
            .unwrap();
            assert_eq!(
                root.field_names(&columns).unwrap(),
                &[Some("k".to_owned()), None]
            );
            let query = &novarocks_sql_parser::parser::parse_query(
                "SELECT k FROM (SELECT +k FROM unary_input) p",
            )
            .unwrap();
            let error = super::super::analyze(sql_catalog![Numeric], query, &catalog, "default")
                .unwrap_err();
            assert_eq!(
                error.kind(),
                crate::analyze_error::AnalyzeErrorKind::UnknownColumn,
                "source identity cannot grant the anonymous output a field name"
            );
        }
    }
}

#[test]
fn signed_unary_plus_retains_admitted_constant_creator_field_and_selected_ordinal() {
    use arrow::array::Array;
    let value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true);
    let control = crate::compiler::SqlCompileControl::unbounded();
    let pool = novarocks_constant_types::ConstantPool::try_new(
        std::sync::Arc::new(value_type.try_to_field("original_positive").unwrap()),
        value_type.clone(),
        arrow::array::Int32Array::from(vec![None, Some(7), None]).to_data(),
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        &control,
    )
    .unwrap();
    let query = &novarocks_sql_parser::parser::parse_query("SELECT +1").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("select");
    };
    let ast::SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
        panic!("expression");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let syntax = &projection_column.expression;
    for ordinal in [1, 2] {
        let original = pool.value(ordinal).unwrap();
        let source = TypedExpr {
            kind: ExprKind::Constant(original.clone()),
            value_type: value_type.clone(),
        };
        let (_, mut operands) = super::super::expression_typing::type_value_node_with_catalog(
            sql_catalog![Numeric],
            novarocks_expression::typing::NodeShape::UnaryPlus,
            vec![source],
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            crate::constant::test_constant_policy(),
            &control,
            syntax.span(),
        )
        .unwrap();
        let actual = operands.pop().expect("original unary operand");
        assert_eq!(
            actual.value_type, value_type,
            "do not strengthen the original NULL promise"
        );
        let ExprKind::Constant(value) = actual.kind else {
            panic!("original CV, no new pool or cast");
        };
        assert_eq!(value.ordinal(), ordinal);
        assert!(std::sync::Arc::ptr_eq(
            value.pool().array(),
            original.pool().array()
        ));
        assert!(std::sync::Arc::ptr_eq(
            value.pool().field_ref(),
            original.pool().field_ref()
        ));
    }
}

#[test]
fn unary_plus_rejects_unsupported_domains() {
    for sql in ["SELECT +1.5", "SELECT +'x'", "SELECT +true", "SELECT +NULL"] {
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let error = super::super::analyze(sql_catalog![Numeric], query, &EmptyCatalog, "default")
            .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch,
            "{sql}"
        );
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("select");
        };
        assert_eq!(
            error.span(),
            Some(select.projection[0].span()),
            "original unary source span"
        );
    }
    let sql = "SELECT +CAST(1 AS LARGEINT)";
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let error =
        super::super::analyze(sql_catalog![Numeric], &query, &EmptyCatalog, "default").unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::TypeMismatch
    );
    let span = error.span().expect("retired type's source span");
    assert_eq!(&sql[span.start()..span.end()], "LARGEINT");

    let catalog = UnaryInputCatalog {
        key_type: DataType::FixedSizeBinary(16),
        nullable: false,
        logical_type: None,
    };
    assert!(
        analyze_projection_expr_with_catalog(
            "SELECT +k FROM unary_input",
            &catalog,
            sql_catalog![Numeric]
        )
        .unwrap_err()
        .contains("unary plus requires")
    );
}

#[test]
fn strict_unary_typed_null_and_nonnull_literal_controls() {
    for (sql, data_type, nullable) in [
        (
            "select -cast(null as decimal(18,9))",
            DataType::Decimal128(18, 9),
            true,
        ),
        (
            "select bitwise_not(cast(null as bigint))",
            DataType::Int64,
            true,
        ),
        ("select -1.25", DataType::Decimal128(3, 2), false),
        ("select -1.25e2", DataType::Float64, false),
        ("select bitwise_not(1)", DataType::Int64, true),
    ] {
        let expression = analyze_projection_expr(sql_catalog![Numeric], sql).unwrap();
        assert_eq!(
            expression.value_type.data_type().clone(),
            data_type,
            "{sql}"
        );
        assert_eq!(expression.value_type.nullable(), nullable, "{sql}");
    }
}

#[test]
fn strict_unary_decimal_key_is_nullable_in_exact_aggregate_channels() {
    let key_type = DataType::Decimal128(18, 9);
    for nullable in [false, true] {
        let catalog = UnaryInputCatalog {
            key_type: key_type.clone(),
            nullable,
            logical_type: None,
        };
        for sql in [
            "select max_by(v,-k) from unary_input",
            "select min_by(v,-k) from unary_input",
            "select array_agg(v order by -k) from unary_input",
        ] {
            let expression = analyze_projection_expr_with_catalog(
                sql,
                &catalog,
                sql_catalog![Numeric, Aggregate],
            )
            .unwrap();
            let ExprKind::AggregateCall {
                args,
                order_by,
                resolved,
                ..
            } = expression.kind
            else {
                panic!("expected aggregate");
            };
            let key = if order_by.is_empty() {
                &args[1]
            } else {
                &order_by[0].expr
            };
            assert_eq!(key.value_type.data_type().clone(), key_type, "{sql}");
            assert_eq!(key.value_type.nullable(), nullable, "{sql}");
            let novarocks_functions::FunctionArgumentType::Value(bound) =
                &resolved.selected.argument_types[1]
            else {
                panic!("expected scalar key channel");
            };
            assert_eq!(bound.data_type().clone(), key_type, "{sql}");
            assert_eq!(bound.nullable(), nullable, "{sql}");
        }
    }
}

#[test]
fn signed_integer_literal_boundaries_preserve_exact_values_and_types() {
    use crate::analysis::{ExprKind, LiteralValue};

    for value in [i64::MIN, i64::MAX] {
        let expr = analyze_projection_expr(sql_catalog![Conversion], &format!("select {value}"))
            .expect("signed BIGINT boundary should analyze");
        assert_eq!(expr.value_type.data_type().clone(), DataType::Int64);
        assert!(!expr.value_type.nullable());
        assert!(
            matches!(expr.kind, ExprKind::Literal(LiteralValue::Int(actual)) if actual == value)
        );
    }

    let error = analyze_projection_expr(sql_catalog![Conversion], "select cast('1' as largeint)")
        .unwrap_err();
    assert_eq!(error, "Unknown type: largeint");
    for value in [
        i128::MIN,
        i128::MAX,
        i64::MIN as i128 - 1,
        i64::MAX as i128 + 1,
    ] {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        let retired = format!("SELECT CAST('{value}' AS LARGEINT)");
        assert!(
            analyze_projection_expr(sql_catalog![Conversion], &retired)
                .unwrap_err()
                .contains("Unknown type: largeint")
        );

        let control = crate::compiler::SqlCompileControl::unbounded();
        let ctx = logical_context(sql_catalog![Conversion], &control);
        let source =
            analyze_projection_expr(sql_catalog![Conversion], &format!("SELECT '{value}'"))
                .unwrap();
        let target = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH),
            true,
            ValueLogicalType::LargeInt,
        )
        .unwrap();
        let expr = ctx
            .cast_to_value_type(source, target.clone(), novarocks_sql_parser::SYNTHETIC)
            .expect("the internal text conversion retains the full signed range");
        assert_eq!(expr.value_type, target);
        let ExprKind::FunctionCall { binding, args, .. } = expr.kind else {
            panic!("exact LARGEINT domain converter");
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__value_domain_conversion/v1"
        );
        assert!(
            matches!(&args[0].kind, ExprKind::Literal(LiteralValue::String(text)) if text == &value.to_string())
        );
    }
}

#[test]
fn ordinary_integer_boundaries_are_shared_by_arrays_and_typeof() {
    for (literal, expected) in [
        ("-2147483648", DataType::Int32),
        ("2147483647", DataType::Int32),
        ("2147483648", DataType::Int64),
        ("-2147483649", DataType::Int64),
        ("-(2147483648)", DataType::Int64),
        ("-(-2147483648)", DataType::Int32),
    ] {
        let expression = analyze_projection_expr(
            sql_catalog![Numeric, Collection, Value],
            &format!("select {literal}"),
        )
        .unwrap();
        assert_eq!(expression.value_type.data_type(), &expected, "{literal}");
        let array = analyze_projection_expr(
            sql_catalog![Numeric, Collection, Value],
            &format!("select [{literal}]"),
        )
        .unwrap();
        let DataType::List(item) = array.value_type.data_type() else {
            panic!("list");
        };
        assert_eq!(item.data_type(), &expected, "{literal}");
        let typeof_expression = analyze_projection_expr(
            sql_catalog![Numeric, Collection, Value],
            &format!("select typeof({literal})"),
        )
        .unwrap();
        assert_eq!(
            typeof_argument(&typeof_expression).value_type.data_type(),
            &expected
        );
    }
    for literal in ["9223372036854775808", "-9223372036854775809"] {
        assert!(novarocks_sql_parser::parser::parse_query(&format!("select {literal}")).is_err());
    }
}

#[test]
fn sql_decimal_type_producer_freezes_standard_cast_before_explicit_string_output() {
    use crate::analysis::ExprKind;
    let expression = analyze_projection_expr(
        sql_catalog![Aggregate],
        "SELECT CAST(CAST('100000000000000000000000000000000000.00' AS DECIMAL(38,2)) AS VARCHAR)",
    )
    .unwrap();
    assert_eq!(
        expression.value_type.data_type().clone(),
        DataType::Utf8View
    );
    let ExprKind::Cast {
        expr: decimal,
        target: DataType::Utf8View,
        ..
    } = &expression.kind
    else {
        panic!("expected explicit string output cast");
    };
    assert_eq!(
        decimal.value_type.data_type().clone(),
        DataType::Decimal128(38, 2)
    );
    assert!(matches!(
        decimal.kind,
        ExprKind::Cast {
            target: DataType::Decimal128(38, 2),
            ..
        }
    ));
    let expression = analyze_projection_expr(
        sql_catalog![Aggregate],
        "SELECT array_agg(CAST('1.00' AS DECIMAL(38,2)))",
    )
    .unwrap();
    let ExprKind::AggregateCall { args, resolved, .. } = expression.kind else {
        panic!("expected aggregate");
    };
    assert_eq!(
        args[0].value_type.data_type().clone(),
        DataType::Decimal128(38, 2)
    );
    let novarocks_functions::FunctionArgumentType::Value(bound) =
        &resolved.selected.argument_types[0]
    else {
        panic!("expected bound value argument");
    };
    assert_eq!(bound.data_type().clone(), DataType::Decimal128(38, 2));
    assert_eq!(bound.nullable(), args[0].value_type.nullable());
}

#[test]
fn negative_decimal_and_exponent_literals_keep_existing_numeric_types() {
    use crate::analysis::{ExprKind, LiteralValue};

    let decimal = analyze_projection_expr(sql_catalog![Numeric], "select -123456789.123456789")
        .expect("negative decimal should analyze");
    assert_eq!(
        decimal.value_type.data_type().clone(),
        DataType::Decimal128(18, 9)
    );
    assert!(matches!(
        decimal.kind,
        ExprKind::Literal(LiteralValue::Decimal(ref value))
            if value == "-123456789.123456789"
    ));

    for sql in ["select -1.25e2", "select -1.25E2"] {
        let exponent = analyze_projection_expr(sql_catalog![Numeric], sql)
            .expect("negative exponent should analyze");
        assert_eq!(exponent.value_type.data_type().clone(), DataType::Float64);
        assert!(matches!(
            exponent.kind,
            ExprKind::Literal(LiteralValue::Float(value)) if value == -125.0
        ));
    }
}

#[test]
fn hidden_aggregate_window_uses_user_visibility_error_before_capability_check() {
    let mut builder = novarocks_functions::EngineFunctionCatalogBuilder::new();
    let overload = novarocks_functions::AggregateOverloadMetadata::try_new(
        "iceberg/theta-stat/int64/v1",
        [DataType::Int64],
        DataType::Binary,
        DataType::Binary,
        "iceberg/theta-compact/v1",
    )
    .expect("hidden aggregate overload should be valid");
    let definition = novarocks_functions::FunctionDefinition::try_new_exact_aggregate(
        "hidden_theta_stat_fixture",
        novarocks_functions::FunctionVisibility::Hidden,
        novarocks_functions::FunctionVolatility::Immutable,
        [overload],
    )
    .expect("hidden aggregate definition should be valid");
    builder
        .register(definition)
        .expect("hidden aggregate should register");
    let catalog = builder.seal().expect("test catalog should seal");

    let error = analyze_projection_expr_with_function_catalog(
        "select hidden_theta_stat_fixture(1) over ()",
        &catalog,
    )
    .expect_err("hidden aggregate must not be admitted as a window function");

    assert!(error.contains("Unknown function"), "{error}");
    assert!(!error.contains("aggregate function"));
}

#[test]
fn every_normalizes_to_the_executable_bool_and_aggregate() {
    let expr = analyze_projection_expr(sql_catalog![Aggregate], "select every(true)")
        .expect("EVERY should analyze");
    let crate::analysis::ExprKind::AggregateCall { name, .. } = expr.kind else {
        panic!("expected aggregate call, got {:?}", expr.kind);
    };
    assert_eq!(name, "bool_and");
    assert_eq!(expr.value_type.data_type().clone(), DataType::Boolean);
}

#[test]
fn array_sort_comparator_keeps_integer_body_and_statement_clock() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_scalar_types::{StatementStartUtc, StatementTimeEnvironment, TimeZoneKey};

    let settings = crate::sql_mode::SqlSemanticSettings::default().with_statement_time(
        StatementTimeEnvironment {
            locale: novarocks_scalar_types::TemporalLocale::English,
            start: StatementStartUtc::try_new(1_700_000_000, 0).unwrap(),
            zone: TimeZoneKey::UTC,
        },
    );
    let control = crate::compiler::SqlCompileControl::unbounded();
    for clock in [
        "CURRENT_DATE",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        "now()",
    ] {
        let sql = format!("SELECT array_sort([2, 1], (x, y) -> IF({clock} IS NULL, -1, 0))");
        let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let (resolved, _, _) = super::super::analyze_with_function_catalog_and_sql_semantics(
            &query,
            &EmptyCatalog,
            "default",
            sql_catalog![Collection, Temporal, Value],
            &settings,
            crate::constant::test_constant_policy(),
            &control,
        )
        .unwrap();
        let QueryBody::Select(select) = &resolved.body else {
            panic!("SELECT projection");
        };
        let ExprKind::FunctionCall { binding, args, .. } = &select.projection[0].expr.kind else {
            panic!("selected array_sort: {sql}");
        };
        assert_eq!(
            binding.selected.overload.as_str(),
            "builtin.scalar/array_sort/(array(T),function(T,T,integer))->array(T)"
        );
        let ExprKind::LambdaFunction { params, body } = &args[1].kind else {
            panic!("bound comparator: {sql}");
        };
        assert_eq!(params.len(), 2);
        assert_eq!(body.value_type.data_type(), &DataType::Int32, "{sql}");
    }
    for body in ["NULL", "BIGINT '0'", "true"] {
        let sql = format!("SELECT array_sort(ARRAY[2, 1], (x, y) -> {body})");
        let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let error = super::super::analyze(
            sql_catalog![Collection, Temporal, Value],
            &query,
            &EmptyCatalog,
            "default",
        )
        .unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction, "{sql}");
    }
}

#[test]
fn lambda_body_resolves_nearest_parameter_ancestor_and_qualified_column() {
    let sql = "SELECT transform(t.a, x -> transform(t.a, y -> x + y + t.x)), \
                          transform(t.a, x -> transform(t.a, x -> x + t.x)) \
                   FROM (VALUES (ARRAY[1, 2], 10)) AS t(a, x)";
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let (resolved, _, _) = super::super::analyze(
        sql_catalog![Numeric, Collection],
        &query,
        &EmptyCatalog,
        "default",
    )
    .unwrap();
    let QueryBody::Select(select) = &resolved.body else {
        panic!("SELECT projection");
    };
    fn lambda(call: &crate::analysis::TypedExpr) -> &crate::analysis::TypedExpr {
        let ExprKind::FunctionCall { args, .. } = &call.kind else {
            panic!("higher-order call");
        };
        &args[1]
    }
    fn plus(
        value: &crate::analysis::TypedExpr,
    ) -> (&crate::analysis::TypedExpr, &crate::analysis::TypedExpr) {
        let Some((novarocks_scalar_types::OperatorFunction::Add, [left, right])) =
            crate::common::binary_operator::typed_operands(value)
        else {
            panic!("bound addition");
        };
        (left, right)
    }
    for (index, item) in select.projection.iter().enumerate() {
        let ExprKind::LambdaFunction {
            params: outer,
            body,
        } = &lambda(&item.expr).kind
        else {
            panic!("outer lexical frame");
        };
        let ExprKind::LambdaFunction {
            params: inner,
            body,
        } = &lambda(body).kind
        else {
            panic!("inner lexical frame");
        };
        let (local, captured) = plus(body);
        assert!(
            matches!(captured.kind, ExprKind::ColumnRef { ref qualifier, ref column, .. }
                if qualifier.as_deref() == Some("t") && column == "x")
        );
        assert_ne!(inner[0].slot_id, outer[0].slot_id);
        if index == 0 {
            let (outer_ref, inner_ref) = plus(local);
            assert!(
                matches!(outer_ref.kind, ExprKind::LambdaParamRef { slot_id, .. }
                    if slot_id == outer[0].slot_id)
            );
            assert!(
                matches!(inner_ref.kind, ExprKind::LambdaParamRef { slot_id, .. }
                    if slot_id == inner[0].slot_id)
            );
        } else {
            assert!(
                matches!(local.kind, ExprKind::LambdaParamRef { slot_id, .. }
                    if slot_id == inner[0].slot_id)
            );
        }
    }
}

fn assert_substring_bigint_arguments(sql: &str, expected_name: &str, expected_arity: usize) {
    let expr = analyze_projection_expr(sql_catalog![Text], sql).expect("substring should analyze");
    let crate::analysis::ExprKind::FunctionCall { name, args, .. } = expr.kind else {
        panic!("expected FunctionCall, got {:?}", expr.kind);
    };
    assert_eq!(name, expected_name);
    assert_eq!(args.len(), expected_arity);
    assert_eq!(args[0].value_type.data_type().clone(), DataType::Utf8View);
    for arg in &args[1..] {
        assert_eq!(arg.value_type.data_type(), &DataType::Int64);
    }
}

fn assert_substring_bigint_literal(argument: &TypedExpr, expected: i64) {
    use novarocks_scalar_types::TrinoCastMode;

    assert_eq!(argument.value_type.data_type(), &DataType::Int64);
    assert!(!argument.value_type.nullable());
    let original = if i32::try_from(expected).is_ok() {
        let ExprKind::Cast {
            expr,
            target: DataType::Int64,
            cast_mode: Some(TrinoCastMode::Implicit),
            ..
        } = &argument.kind
        else {
            panic!("expected implicit widening of the INTEGER literal {expected}");
        };
        assert_eq!(expr.value_type.data_type(), &DataType::Int32);
        assert!(!expr.value_type.nullable());
        expr.as_ref()
    } else {
        argument
    };
    assert_eq!(super::signed_int_literal_value(original), Some(expected));
}

#[test]
fn statement_clock_syntax_keeps_the_original_statement_parameters() {
    use novarocks_functions::authoring::TemporalSyntax;
    use novarocks_scalar_types::{
        SemanticParameterValue, StatementStartUtc, StatementTimeEnvironment, TimeZoneKey,
    };

    let start = StatementStartUtc::try_new(1_700_000_000, 0).unwrap();
    let zone = TimeZoneKey::UTC;
    let settings = crate::sql_mode::SqlSemanticSettings::default().with_statement_time(
        StatementTimeEnvironment {
            start,
            zone,
            locale: novarocks_scalar_types::TemporalLocale::English,
        },
    );
    let control = crate::compiler::SqlCompileControl::unbounded();
    for (spelling, syntax) in [
        ("CURRENT_DATE", TemporalSyntax::CurrentDate),
        ("CURRENT_TIME", TemporalSyntax::CurrentTime),
        ("CURRENT_TIMESTAMP", TemporalSyntax::CurrentTimestamp),
        ("LOCALTIME", TemporalSyntax::LocalTime),
        ("LOCALTIMESTAMP", TemporalSyntax::LocalTimestamp),
    ] {
        let query =
            novarocks_sql_parser::parser::parse_query(&format!("SELECT {spelling}")).unwrap();
        let (resolved, _, _) = super::super::analyze_with_function_catalog_and_sql_semantics(
            &query,
            &EmptyCatalog,
            "default",
            sql_catalog![Temporal],
            &settings,
            crate::constant::test_constant_policy(),
            &control,
        )
        .unwrap();
        let QueryBody::Select(select) = &resolved.body else {
            panic!("projection");
        };
        let ExprKind::FunctionCall { binding, args, .. } = &select.projection[0].expr.kind else {
            panic!("installed statement clock: {spelling}");
        };
        assert!(args.is_empty(), "{spelling}");
        assert_eq!(
            binding.selected.overload,
            novarocks_functions::authoring::ExactPattern::Syntax(syntax)
                .identity()
                .unwrap(),
            "{spelling}"
        );
        assert_eq!(
            binding
                .statement_time_parameters()
                .map(|(_, value)| value)
                .collect::<Vec<_>>(),
            [
                SemanticParameterValue::StatementStartUtc(start),
                SemanticParameterValue::TimeZone(zone)
            ],
            "{spelling}"
        );
    }
}

#[test]
fn substring_function_syntax_binds_integer_literals_to_bigint() {
    for (sql, values) in [
        ("select substring('STARROCKS', 2, 3)", &[2, 3][..]),
        ("select substring('x', 2147483647)", &[2147483647][..]),
        ("select substring('x', -2147483648)", &[-2147483648][..]),
        (
            "select substring('x', 9223372036854775807)",
            &[i64::MAX][..],
        ),
    ] {
        let expr = analyze_projection_expr(sql_catalog![Text], sql)
            .expect("in-range literals should analyze");
        let crate::analysis::ExprKind::FunctionCall { args, .. } = expr.kind else {
            panic!("expected FunctionCall, got {:?}", expr.kind);
        };
        assert_eq!(args.len(), values.len() + 1);
        for (arg, expected) in args.iter().skip(1).zip(values) {
            assert_substring_bigint_literal(arg, *expected);
        }
    }
}

#[test]
fn substring_normal_and_special_syntax_bind_identical_arguments() {
    use novarocks_scalar_types::{CharacterKind, ValueKind};

    let ordinary =
        analyze_projection_expr(sql_catalog![Text], "SELECT substring('x', 2, 3)").unwrap();
    let special =
        analyze_projection_expr(sql_catalog![Text], "SELECT substring('x' FROM 2 FOR 3)").unwrap();
    assert_eq!(ordinary.value_type, special.value_type);
    for (expression, expected_name) in [(ordinary, "substring"), (special, "substr")] {
        let ExprKind::FunctionCall { name, args, .. } = &expression.kind else {
            panic!("expected the selected substring overload");
        };
        assert_eq!(name, expected_name);
        assert_eq!(args.len(), 3);
        assert!(
            matches!(
                args[0].value_type.value_type().kind(),
                ValueKind::BoundedCharacter(character)
                    if character.kind() == CharacterKind::Varchar && character.length() == 1
            ),
            "{name}"
        );
        assert!(!args[0].value_type.nullable());
        assert!(
            matches!(&args[0].kind, ExprKind::Literal(LiteralValue::String(value)) if value == "x")
        );
        for (argument, expected) in args.iter().skip(1).zip([2, 3]) {
            assert_substring_bigint_literal(argument, expected);
        }
    }
}

#[test]
fn substring_special_syntax_uses_the_same_binding() {
    assert_substring_bigint_arguments("select substring('STARROCKS' from 2 for 3)", "substr", 3);
    assert_substring_bigint_arguments("select substring('STARROCKS' from 2)", "substr", 2);
}

#[test]
fn substring_keeps_explicit_integer_casts_for_out_of_range_positions() {
    use novarocks_scalar_types::TrinoCastMode;

    for (sql, value) in [
        (
            "SELECT substring('x', CAST(2147483648 AS INTEGER))",
            2147483648,
        ),
        (
            "SELECT substring('x' FROM CAST(-2147483649 AS INTEGER) FOR 1)",
            -2147483649,
        ),
    ] {
        let expression = analyze_projection_expr(sql_catalog![Text], sql).unwrap();
        let ExprKind::FunctionCall { args, .. } = &expression.kind else {
            panic!("expected substring: {sql}");
        };
        let ExprKind::Cast {
            expr: integer,
            target: DataType::Int64,
            ..
        } = &args[1].kind
        else {
            panic!("expected the BIGINT parameter to widen its INTEGER input: {sql}");
        };
        let ExprKind::Cast {
            expr: original,
            cast_mode: Some(TrinoCastMode::Explicit),
            target: DataType::Int32,
            ..
        } = &integer.kind
        else {
            panic!("expected explicit CAST to INTEGER: {sql}");
        };
        assert_eq!(original.value_type.data_type(), &DataType::Int64);
        assert!(
            matches!(original.kind, ExprKind::Literal(LiteralValue::Int(actual)) if actual == value)
        );
        assert!(!args[1].value_type.nullable());
    }
}

#[test]
fn listagg_keeps_trino_argument_and_distinct_order_boundaries() {
    use crate::analyze_error::AnalyzeErrorKind;

    let analyze_error = |sql| {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        analyze(sql_catalog![Aggregate], &query, &EmptyCatalog, "default").unwrap_err()
    };
    for sql in [
        "SELECT LISTAGG(NULL) WITHIN GROUP (ORDER BY 1)",
        r#"SELECT "listagg"(NULL, '|', true, '...', false)"#,
    ] {
        let error = analyze_error(sql);
        assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch, "{sql}");
    }

    let error = analyze_error("SELECT LISTAGG(DISTINCT 'a') WITHIN GROUP (ORDER BY 'A')");
    assert_eq!(error.kind(), AnalyzeErrorKind::ExpressionNotInDistinct);

    for sql in [
        "SELECT LISTAGG(CAST(NULL AS VARCHAR)) WITHIN GROUP (ORDER BY 1)",
        r#"SELECT "listagg"(DISTINCT 'a', '|', true, '...', false ORDER BY '|')"#,
    ] {
        assert_eq!(
            analyze_projection_expr(sql_catalog![Aggregate], sql)
                .unwrap()
                .value_type
                .data_type(),
            &DataType::Utf8View
        );
    }
}

#[test]
fn substring_keeps_bigint_columns_as_the_selected_argument() {
    let expression = analyze_projection_expr_with_catalog(
        "SELECT substring('x', offset) FROM offsets",
        &BigintOffsetCatalog,
        sql_catalog![Text],
    )
    .unwrap();
    let ExprKind::FunctionCall { args, .. } = expression.kind else {
        panic!("expected substring");
    };
    assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
    assert!(matches!(args[1].kind, ExprKind::ColumnRef { .. }));
}

#[test]
fn substring_keeps_the_explicit_integer_cast_of_a_bigint_column() {
    let query = &novarocks_sql_parser::parser::parse_query(
        "SELECT substring('x', CAST(offset AS INTEGER)) FROM offsets",
    )
    .expect("substring query should parse");
    let (resolved, _registry, _factory) =
        analyze(sql_catalog![Text], query, &BigintOffsetCatalog, "default")
            .expect("the explicit CAST supplies the INTEGER expression for the BIGINT parameter");
    let QueryBody::Select(select) = resolved.body else {
        panic!("expected select");
    };
    let expr = select
        .projection
        .into_iter()
        .next()
        .expect("expected projection")
        .expr;
    let crate::analysis::ExprKind::FunctionCall { args, .. } = expr.kind else {
        panic!("expected FunctionCall, got {:?}", expr.kind);
    };
    let offset = args.into_iter().nth(1).expect("expected offset argument");
    assert_eq!(offset.value_type.data_type(), &DataType::Int64);
    assert!(!offset.value_type.nullable());
    let ExprKind::Cast {
        expr: integer,
        target: DataType::Int64,
        ..
    } = offset.kind
    else {
        panic!("expected the original INTEGER expression to be widened");
    };
    let crate::analysis::ExprKind::Cast {
        expr,
        target: DataType::Int32,
        cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
        ..
    } = &integer.kind
    else {
        panic!("expected BIGINT offset runtime cast");
    };
    assert!(
        !expr.value_type.nullable(),
        "test setup must use a genuinely non-null BIGINT ColumnRef"
    );
    assert!(matches!(
        expr.kind,
        crate::analysis::ExprKind::ColumnRef { .. }
    ));
}

#[test]
fn ordered_aggregate_binding_freezes_every_update_channel() {
    let expr = analyze_projection_expr(
        sql_catalog![Aggregate],
        "SELECT LISTAGG('v', '|') WITHIN GROUP (ORDER BY 1, BIGINT '7')",
    )
    .expect("ordered LISTAGG should analyze");
    let crate::analysis::ExprKind::AggregateCall {
        args,
        order_by,
        resolved,
        ..
    } = expr.kind
    else {
        panic!("expected AggregateCall, got {:?}", expr.kind);
    };
    assert_eq!(args.len(), 5);
    assert_eq!(order_by.len(), 2);
    assert_eq!(
        resolved.selected.overload.as_str(),
        "builtin.aggregate/listagg/(utf8,utf8,bool,utf8,bool)->utf8"
    );
    let update_types: Vec<_> = args
        .iter()
        .chain(order_by.iter().map(|key| &key.expr))
        .map(|expr| novarocks_functions::FunctionArgumentType::Value(expr.value_type.clone()))
        .collect();
    assert_eq!(resolved.selected.argument_types.as_ref(), update_types);
}

#[test]
fn generic_fixed_offset_binding_preserves_the_literal_and_its_widening() {
    let expression = analyze_projection_expr(
        sql_catalog![Window],
        "SELECT lead('a', 1, 'b') OVER (ORDER BY 1)",
    )
    .unwrap();
    let ExprKind::WindowCall { args, binding, .. } = expression.kind else {
        panic!("window");
    };
    assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
    assert!(!args[1].value_type.nullable());
    let ExprKind::Cast {
        expr: original,
        target: DataType::Int64,
        cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
        ..
    } = &args[1].kind
    else {
        panic!("expected implicit BIGINT widening: {:?}", args[1].kind);
    };
    assert!(matches!(
        original.kind,
        ExprKind::Literal(LiteralValue::Int(1))
    ));
    assert_eq!(
        binding.resolved().selected.argument_types[1],
        novarocks_functions::FunctionArgumentType::Value(args[1].value_type.clone())
    );
    // An already-admitted CV follows the separate runtime-cast path.
    // Keep its original creator's Field, array, and selected ordinal.
    use arrow::array::Array;
    let control = crate::compiler::SqlCompileControl::unbounded();
    let policy = crate::constant::test_constant_policy();
    let source_type = novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false);
    let pool = novarocks_constant_types::ConstantPool::try_new(
        std::sync::Arc::new(source_type.try_to_field("original").unwrap()),
        source_type.clone(),
        arrow::array::Int32Array::from(vec![99, 7]).to_data(),
        policy,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        &control,
    )
    .unwrap();
    let original = pool.value(1).unwrap();
    let source = TypedExpr {
        kind: ExprKind::Constant(original.clone()),
        value_type: source_type.clone(),
    };
    let target = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false);
    let converted = super::coerce_selected_function_argument(
        &super::super::BindingFinalizer::ordinary(
            sql_catalog![Window],
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            &control,
        ),
        source,
        &target,
        policy,
        novarocks_sql_parser::SYNTHETIC,
    )
    .unwrap();
    assert_eq!(converted.value_type, target);
    let ExprKind::Cast { expr: source, .. } = converted.kind else {
        panic!("admitted CV needs an actual runtime cast");
    };
    assert_eq!(source.value_type, source_type);
    let ExprKind::Constant(actual) = source.into_inner().kind else {
        panic!("original admitted constant");
    };
    assert_eq!(actual.ordinal(), 1);
    assert!(std::sync::Arc::ptr_eq(
        actual.pool().array(),
        original.pool().array()
    ));
    assert!(std::sync::Arc::ptr_eq(
        actual.pool().field_ref(),
        original.pool().field_ref()
    ));
}

#[test]
fn fixed_wide_parameters_do_not_erase_original_unary_integer_overflow() {
    let safe = analyze_projection_expr(
        sql_catalog![Numeric, Window],
        "SELECT lead('a', - -1, 'b') OVER (ORDER BY 1)",
    )
    .unwrap();
    let ExprKind::WindowCall { args, .. } = safe.kind else {
        panic!("window");
    };
    let ExprKind::Cast { expr: original, .. } = &args[1].kind else {
        panic!("expected implicit BIGINT widening: {:?}", args[1].kind);
    };
    assert_eq!(super::signed_int_literal_value(original), Some(1));
    assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
    for sql in [
        "SELECT lead('a', - -2147483648, 'b') OVER (ORDER BY 1)",
        "SELECT lead('a', -(-2147483648), 'b') OVER (ORDER BY 1)",
    ] {
        let expression = analyze_projection_expr(sql_catalog![Numeric, Window], sql).unwrap();
        let ExprKind::WindowCall { args, .. } = expression.kind else {
            panic!("window");
        };
        let ExprKind::Cast {
            expr: source,
            target,
            ..
        } = &args[1].kind
        else {
            panic!("runtime conversion keeps the original operation");
        };
        assert_eq!(target, &DataType::Int64);
        assert_eq!(source.value_type.data_type(), &DataType::Int32);
        let inner =
            crate::common::negation::typed_operand(source).expect("original numeric negation");
        let literal = if let ExprKind::Nested(inner) = &inner.kind {
            inner.as_ref()
        } else {
            inner
        };
        assert!(matches!(
            literal.kind,
            ExprKind::Literal(LiteralValue::Int(-2147483648))
        ));
        assert_eq!(
            super::signed_int_literal_value(source),
            None,
            "the original INTEGER overflow cannot become a BIGINT constant"
        );
    }
    for (carrier, minimum) in [
        (DataType::Int8, i64::from(i8::MIN)),
        (DataType::Int16, i64::from(i16::MIN)),
        (DataType::Int32, i64::from(i32::MIN)),
        (DataType::Int64, i64::MIN),
    ] {
        let literal = TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(minimum)),
            value_type: novarocks_scalar_types::FunctionValueType::new(carrier.clone(), false),
        };
        let unary = crate::analyzer::negation_for_test(
            sql_catalog![Numeric, Window],
            literal,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(super::signed_int_literal_value(&unary), None);
    }
}

#[test]
fn substring_does_not_constant_fold_arithmetic_for_literal_range_checking() {
    let expr = analyze_projection_expr(
        sql_catalog![Numeric, Text],
        "select substring('x', 2147483647 + 1)",
    )
    .expect("arithmetic expression should retain its runtime INTEGER arithmetic");
    let crate::analysis::ExprKind::FunctionCall { args, .. } = expr.kind else {
        panic!("expected FunctionCall, got {:?}", expr.kind);
    };
    assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
    let ExprKind::Cast {
        expr: arithmetic,
        target: DataType::Int64,
        ..
    } = &args[1].kind
    else {
        panic!("expected the original INTEGER expression to be widened");
    };
    assert_eq!(arithmetic.value_type.data_type(), &DataType::Int32);
    let (operator, [left, right]) =
        crate::common::binary_operator::typed_operands(arithmetic).expect("runtime arithmetic");
    assert_eq!(operator, novarocks_scalar_types::OperatorFunction::Add);
    assert_eq!(left.value_type.data_type(), &DataType::Int32);
    assert_eq!(right.value_type.data_type(), &DataType::Int32);
    assert!(matches!(
        left.kind,
        crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Int(2147483647))
    ));
    assert!(matches!(
        right.kind,
        crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Int(1))
    ));
}

#[test]
fn substring_null_offset_binds_to_nullable_bigint() {
    for sql in [
        "select substring('x', NULL)",
        "select substring('x' FROM NULL)",
    ] {
        let expr = analyze_projection_expr(sql_catalog![Text], sql)
            .expect("NULL should bind to the signature target");
        let crate::analysis::ExprKind::FunctionCall { args, .. } = expr.kind else {
            panic!("expected FunctionCall, got {:?}", expr.kind);
        };
        assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
        assert!(args[1].value_type.nullable());
    }
}

#[test]
fn col_op_col_numeric_comparison_coerced_to_common_type() {
    // Int32 vs Int64 comparison: the analyzer should coerce BOTH operands to
    // Int64 (StarRocks ImplicitCastRule analog) before emitting the
    // comparison, so a mixed-type equi-join key carries matching types into
    // runtime-filter planning. (casts stand in for differently-typed columns,
    // since the test catalog has no tables.)
    let expr = analyze_projection_expr(
        sql_catalog![Value],
        "select cast(1 as int) = cast(1 as bigint)",
    )
    .expect("comparison should analyze");
    assert_eq!(expr.value_type.data_type().clone(), DataType::Boolean);
    match crate::common::binary_operator::typed_comparison(&expr) {
        Some((_, [left, right])) => {
            assert_eq!(
                left.value_type.data_type().clone(),
                DataType::Int64,
                "left operand coerced to common type"
            );
            assert_eq!(
                right.value_type.data_type().clone(),
                DataType::Int64,
                "right operand coerced to common type"
            );
        }
        other => panic!("expected bound comparison, got {:?}", other),
    }
}

#[test]
fn date_plus_day_interval_comparison_keeps_date_operands() {
    let expr = analyze_projection_expr(
        sql_catalog![Numeric, Temporal, Value, Conversion],
        "SELECT DATE '1999-01-06' > DATE '1999-01-01' + INTERVAL '5' DAY",
    )
    .expect("date comparison should analyze");

    assert_eq!(expr.value_type.data_type().clone(), DataType::Boolean);
    match crate::common::binary_operator::typed_comparison(&expr) {
        Some((_, [left, right])) => {
            assert_eq!(left.value_type.data_type().clone(), DataType::Date32);
            assert_eq!(right.value_type.data_type().clone(), DataType::Date32);
        }
        other => panic!("expected bound comparison, got {:?}", other),
    }
}

#[test]
fn abs_analysis_preserves_input_binding_and_keeps_result_width() {
    for input in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal128(18, 3),
    ] {
        for nullable in [false, true] {
            let catalog = UnaryInputCatalog {
                key_type: input.clone(),
                nullable,
                logical_type: None,
            };
            let expression = analyze_projection_expr_with_catalog(
                "select abs(k) from unary_input",
                &catalog,
                sql_catalog![Numeric],
            )
            .unwrap();
            assert_eq!(expression.value_type.data_type(), &input);
            assert_eq!(expression.value_type.nullable(), nullable);
            let ExprKind::FunctionCall {
                name,
                args,
                binding,
                ..
            } = &expression.kind
            else {
                panic!("ABS must remain a bound scalar call");
            };
            assert_eq!(name, "abs");
            let [arg] = args.as_slice() else {
                panic!("ABS must have one argument")
            };
            assert!(
                matches!(arg.kind, ExprKind::ColumnRef { .. }),
                "exact signed overloads must not receive a speculative input CAST"
            );
            assert_eq!(arg.value_type.data_type().clone(), input);
            assert_eq!(arg.value_type.nullable(), nullable);
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                &[novarocks_functions::FunctionArgumentType::Value(
                    novarocks_functions::FunctionValueType::new(input.clone(), nullable)
                )]
            );
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                panic!("ABS has a scalar result");
            };
            assert_eq!(result.data_type(), &input);
            assert_eq!(result.nullable(), nullable);
        }
    }
}

#[test]
fn abs_typed_null_and_outer_decimal_cast_keep_the_original_width() {
    for (spelling, input) in [
        ("tinyint", DataType::Int8),
        ("smallint", DataType::Int16),
        ("int", DataType::Int32),
        ("bigint", DataType::Int64),
    ] {
        let expression = analyze_projection_expr(
            sql_catalog![Numeric],
            &format!("select abs(cast(null as {spelling}))"),
        )
        .unwrap();
        assert_eq!(expression.value_type.data_type(), &input);
        assert!(expression.value_type.nullable());
        let ExprKind::FunctionCall { args, .. } = expression.kind else {
            panic!("expected ABS call");
        };
        assert_eq!(args[0].value_type.data_type().clone(), input);
        assert!(args[0].value_type.nullable());
    }
    let catalog = UnaryInputCatalog {
        key_type: DataType::FixedSizeBinary(16),
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::LargeInt),
    };
    let registry = sql_catalog![Numeric];
    let nominal = analyze_projection_expr_with_catalog(
        "SELECT CASE WHEN TRUE THEN NULL ELSE k END FROM unary_input",
        &catalog,
        registry,
    )
    .unwrap();
    assert_eq!(
        nominal.value_type.logical_type(),
        novarocks_scalar_types::ValueLogicalType::LargeInt,
    );
    assert_eq!(
        nominal.value_type.data_type(),
        &DataType::FixedSizeBinary(16)
    );
    assert!(nominal.value_type.nullable());
    assert!(matches!(nominal.kind, ExprKind::Case { .. }));
    let error = analyze_projection_expr_with_catalog(
        "SELECT abs(CASE WHEN TRUE THEN NULL ELSE k END) FROM unary_input",
        &catalog,
        registry,
    )
    .unwrap_err();
    assert_eq!(error, "no matching declared overload");

    let control = crate::compiler::SqlCompileControl::unbounded();
    let query = novarocks_sql_parser::parser::parse_query("select abs(NULL)").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("select");
    };
    let ast::SelectItem::SingleColumn(column) = &select.projection[0] else {
        panic!("ABS projection");
    };
    let ast::Expr::FunctionCall(call) = &column.expression else {
        panic!("ABS source");
    };
    let null = checked_largeint_null(&control);
    let mut materialized =
        crate::compiler::materialized_values::MaterializedSourceBorrow::empty(&query);
    materialized
        .insert_context_constant(&call.arguments[0].value, null.clone(), &control)
        .unwrap();
    let mut context = logical_context(sql_catalog![Numeric], &control);
    context.materialized_values = Some(materialized.view());
    let error = context
        .analyze_expr(&column.expression, &context.new_scope())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::UnknownFunction
    );

    let expression = analyze_projection_expr(
        sql_catalog![Numeric],
        "select cast(abs(cast(-127 as tinyint)) as decimal(38,15))",
    )
    .unwrap();
    assert_eq!(
        expression.value_type.data_type().clone(),
        DataType::Decimal128(38, 15)
    );
    let ExprKind::Cast { expr, .. } = expression.kind else {
        panic!("expected outer Decimal CAST")
    };
    assert_eq!(expr.value_type.data_type(), &DataType::Int8);
    let ExprKind::FunctionCall { args, .. } = expr.into_inner().kind else {
        panic!("expected inner ABS")
    };
    assert_eq!(args[0].value_type.data_type().clone(), DataType::Int8);
}

#[test]
fn concat_array_family_preserves_the_exact_argument_shapes() {
    for (sql, list_arguments) in [
        (
            "SELECT concat('a', CAST(ARRAY[] AS ARRAY(VARCHAR)))",
            &[false, true][..],
        ),
        ("SELECT concat(ARRAY['a'], 'b')", &[true, false][..]),
        (
            "SELECT concat(ARRAY['a'], ARRAY['b'], ARRAY['c'])",
            &[true, true, true][..],
        ),
        (
            "SELECT concat(CAST(NULL AS VARCHAR), ARRAY['b'])",
            &[false, true][..],
        ),
        (
            "SELECT concat(CAST(9223372036854775807 AS BIGINT), CAST(ARRAY[1] AS ARRAY(BIGINT)))",
            &[false, true][..],
        ),
        ("SELECT concat(1, ARRAY[2147483648])", &[false, true][..]),
    ] {
        let expression = analyze_projection_expr(sql_catalog![Text, Collection, Conversion], sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let ExprKind::FunctionCall {
            name,
            args,
            binding,
            ..
        } = &expression.kind
        else {
            panic!("expected original concat call")
        };
        assert_eq!(name, "concat");
        assert_eq!(binding.function_id.as_str(), "builtin.scalar/concat/v1");
        assert!(matches!(
            expression.value_type.data_type(),
            DataType::List(_)
        ));
        assert_eq!(args.len(), list_arguments.len());
        for ((arg, target), &is_array) in args
            .iter()
            .zip(binding.selected.argument_types.iter())
            .zip(list_arguments)
        {
            let novarocks_functions::FunctionArgumentType::Value(value) = target else {
                panic!("concat value argument")
            };
            assert_eq!(arg.value_type.data_type(), value.data_type());
            assert_eq!(
                matches!(arg.value_type.data_type(), DataType::List(_)),
                is_array
            );
        }
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("concat result")
        };
        assert_eq!(result, &expression.value_type);
    }
}

#[test]
fn concat_without_an_array_retains_string_binding() {
    let expression =
        analyze_projection_expr(sql_catalog![Text, Collection], "select concat('a','b')")
            .expect("string concat");
    assert_eq!(
        expression.value_type.data_type().clone(),
        DataType::Utf8View
    );
    assert!(matches!(expression.kind, ExprKind::FunctionCall { name, .. } if name == "concat"));
}

#[test]
fn standard_decimal_multiply_preserves_the_original_overload_and_result_scale() {
    for (sql, expected) in [
        (
            "SELECT CAST(0 AS DECIMAL(30,10))*CAST(0 AS DECIMAL(18,9))",
            DataType::Decimal128(38, 9),
        ),
        (
            "SELECT CAST(NULL AS DECIMAL(30,10))*CAST(1 AS DECIMAL(18,9))",
            DataType::Decimal128(38, 9),
        ),
        (
            "SELECT CAST(1 AS DECIMAL(20,0))*CAST(1 AS INT)",
            DataType::Decimal128(30, 0),
        ),
        (
            "SELECT CAST(1 AS DECIMAL(38,20))*CAST(1 AS DECIMAL(20,19))",
            DataType::Decimal128(38, 19),
        ),
    ] {
        let expression = analyze_projection_expr(sql_catalog![Numeric], sql).unwrap();
        assert_eq!(expression.value_type.data_type(), &expected, "{sql}");
        let (operator, _) = crate::common::binary_operator::typed_operands(&expression)
            .expect("original selected multiplication");
        assert_eq!(operator, novarocks_scalar_types::OperatorFunction::Multiply);
    }
    assert!(
        analyze_projection_expr(
            sql_catalog![Numeric],
            "SELECT CAST(1 AS DECIMAL(76,0))*CAST(1 AS DECIMAL(76,0))"
        )
        .is_err()
    );
}

#[test]
fn standard_decimal_multiply_covers_cte_derived_correlated_and_union_siblings() {
    fn resolved(
        sql: &str,
        settings: &crate::sql_mode::SqlSemanticSettings,
    ) -> (
        crate::analysis::ResolvedQuery,
        crate::analysis::cte::CTERegistry,
    ) {
        let original_settings = settings.clone();
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (query, registry, _) = super::super::analyze_with_function_catalog_and_sql_semantics(
            query,
            &EmptyCatalog,
            "default",
            sql_catalog![Numeric, Value, Aggregate, Window, System],
            settings,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(settings, &original_settings);
        (query, registry)
    }
    let product = "CAST(0 AS DECIMAL(30,10))*CAST(0 AS DECIMAL(18,9))";
    let expected_type = DataType::Decimal128(38, 9);
    let settings = crate::sql_mode::SqlSemanticSettings::default();
    // All producers inherit the same query policy; identities stay independent.
    let (query, registry) = resolved(
        &format!(
            "WITH a AS (SELECT {product} x), b AS (SELECT {product} y) SELECT a.x,b.y,{product} z FROM a CROSS JOIN b"
        ),
        &settings,
    );
    assert_eq!(
        query
            .output_columns
            .iter()
            .map(|c| c.value_type.data_type().clone())
            .collect::<Vec<_>>(),
        vec![expected_type.clone(); 3]
    );
    assert_eq!(query.local_cte_ids.len(), 2);
    assert_ne!(query.local_cte_ids[0], query.local_cte_ids[1]);
    for id in &query.local_cte_ids {
        assert!(registry.get(*id).is_some());
    }
    let (query, _) = resolved(
        &format!("SELECT t.x,{product} y FROM (SELECT {product} x) t"),
        &settings,
    );
    assert_eq!(
        query.output_columns[0].value_type.data_type(),
        &expected_type
    );
    assert_eq!(
        query.output_columns[1].value_type.data_type(),
        &expected_type
    );
    let (query, _) = resolved(
        &format!("SELECT (SELECT {product}) x,(SELECT {product}) y,{product} z"),
        &settings,
    );
    assert_eq!(
        query
            .output_columns
            .iter()
            .map(|c| c.value_type.data_type().clone())
            .collect::<Vec<_>>(),
        vec![expected_type.clone(); 3]
    );
    let QueryBody::Select(select) = &query.body else {
        panic!("select");
    };
    assert_eq!(select.subqueries.len(), 2);
    assert_ne!(
        select.subqueries[0].output_column.column_id,
        select.subqueries[1].output_column.column_id
    );
    assert_ne!(
        select.subqueries[0].output_column.column_id,
        select.subqueries[1].output_column.column_id
    );
    let (query, _) = resolved(
        "SELECT (SELECT CAST(i.n AS DECIMAL(30,10))*CAST(1 AS DECIMAL(18,9)) FROM (SELECT 1 n) i WHERE i.n=o.n) x, (SELECT CAST(i.n AS DECIMAL(30,10))*CAST(1 AS DECIMAL(18,9)) FROM (SELECT 1 n) i WHERE i.n=o.n) y FROM (SELECT 1 n) o",
        &settings,
    );
    assert_eq!(
        query.output_columns[0].value_type.data_type(),
        &expected_type
    );
    assert_eq!(
        query.output_columns[1].value_type.data_type(),
        &expected_type
    );
    let QueryBody::Select(select) = &query.body else {
        panic!("select");
    };
    assert_eq!(select.subqueries.len(), 2);
    let Some(crate::analysis::Relation::Subquery { output_columns, .. }) = &select.from else {
        panic!("outer derived relation");
    };
    assert_eq!(output_columns.len(), 1);
    for spec in &select.subqueries {
        assert_eq!(spec.outer_columns, vec![output_columns[0].column_id]);
    }
    assert_ne!(
        select.subqueries[0].output_column.column_id,
        select.subqueries[1].output_column.column_id
    );
    // UNION policy is an explicit analysis input, never a first-branch hint.
    let (query, _) = resolved(
        &format!("SELECT {product} x UNION ALL SELECT {product} x"),
        &settings,
    );
    let QueryBody::SetOperation(set) = query.body else {
        panic!("set operation");
    };
    let QueryBody::Select(left) = set.left.into_inner().body else {
        panic!("left select");
    };
    let QueryBody::Select(right) = set.right.into_inner().body else {
        panic!("right select");
    };
    assert_eq!(
        left.projection[0].expr.value_type.data_type(),
        &expected_type
    );
    assert_eq!(
        right.projection[0].expr.value_type.data_type(),
        &expected_type
    );
    let legacy = crate::sql_mode::SqlSemanticSettings::default().with_sql_mode(
        crate::sql_mode::SqlMode::from_assignment("ERROR_IF_OVERFLOW"),
    );
    for sql in [
        "WITH t AS (SELECT LISTAGG('a', '-') WITHIN GROUP (ORDER BY 1) x) SELECT x FROM t",
        "SELECT x FROM (SELECT LISTAGG('a', '-') WITHIN GROUP (ORDER BY 1) x) t",
        "SELECT LISTAGG('a', '-') WITHIN GROUP (ORDER BY 1) UNION ALL SELECT LISTAGG('b', '-') WITHIN GROUP (ORDER BY 1)",
    ] {
        resolved(sql, &legacy);
    }
}

#[test]
fn standard_arithmetic_and_cast_types_survive_root_mode_inheritance() {
    use novarocks_scalar_types::{OperatorFunction, TrinoCastMode};
    fn resolve(
        sql: &str,
        settings: &crate::sql_mode::SqlSemanticSettings,
    ) -> (
        crate::analysis::ResolvedQuery,
        crate::analysis::cte::CTERegistry,
    ) {
        let original_settings = settings.clone();
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (query, registry, _) = super::super::analyze_with_function_catalog_and_sql_semantics(
            query,
            &EmptyCatalog,
            "default",
            sql_catalog![Numeric],
            settings,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(settings, &original_settings);
        (query, registry)
    }
    fn assert_standard_product(expression: &TypedExpr) {
        let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
            panic!("expected selected addition");
        };
        assert_eq!(binding.function_id, OperatorFunction::Add.function_id());
        assert_eq!(
            expression.value_type.data_type(),
            &DataType::Decimal128(38, 0)
        );
        for arg in args {
            assert!(matches!(
                arg.kind,
                ExprKind::Cast {
                    cast_mode: Some(TrinoCastMode::Explicit),
                    ..
                }
            ));
        }
    }
    fn assert_project(query: &crate::analysis::ResolvedQuery) {
        let QueryBody::Select(select) = &query.body else {
            panic!("select");
        };
        assert_standard_product(&select.projection[0].expr);
    }
    let expression = "CAST(1 AS DECIMAL(38,0))+CAST(1 AS DECIMAL(9,0))";
    for mode in ["32", "ERROR_IF_OVERFLOW", "34359738368"] {
        let settings = crate::sql_mode::SqlSemanticSettings::default()
            .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(mode));
        let (query, _) = resolve(&format!("SELECT {expression} x"), &settings);
        assert_project(&query);
        let (query, _) = resolve(
            &format!("SELECT {expression} x UNION ALL SELECT {expression} x"),
            &settings,
        );
        let QueryBody::SetOperation(set) = &query.body else {
            panic!("union")
        };
        assert_project(&set.left);
        assert_project(&set.right);
        let (query, registry) = resolve(
            &format!(
                "WITH a AS (SELECT {expression} x), b AS (SELECT {expression} y) SELECT a.x,b.y FROM a CROSS JOIN b"
            ),
            &settings,
        );
        assert_eq!(query.local_cte_ids.len(), 2);
        assert_ne!(query.local_cte_ids[0], query.local_cte_ids[1]);
        let a = registry
            .entries
            .iter()
            .find(|entry| entry.name == "a")
            .unwrap();
        let b = registry
            .entries
            .iter()
            .find(|entry| entry.name == "b")
            .unwrap();
        assert_project(&a.resolved_query);
        assert_project(&b.resolved_query);
        let (query, _) = resolve(
            &format!("SELECT ({expression}) x FROM (SELECT {expression} y) t"),
            &settings,
        );
        let QueryBody::Select(select) = &query.body else {
            panic!("select")
        };
        let Some(crate::analysis::Relation::Subquery { query: inner, .. }) = &select.from else {
            panic!("derived")
        };
        assert_project(inner);
        assert_standard_product(&select.projection[0].expr);
    }
}
#[test]
fn explicit_array_nested_decimal_cast_keeps_its_report_boundary_at_analysis() {
    let query = &novarocks_sql_parser::parser::parse_query(
            "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT CAST(CAST([1] AS ARRAY<DECIMAL(4,0)>) AS ARRAY<DECIMAL(3,0)>)"
        ).unwrap();
    let (resolved, _, _) = super::super::analyze_with_function_catalog_and_sql_semantics(
        query,
        &EmptyCatalog,
        "default",
        sql_catalog![Collection],
        &crate::sql_mode::SqlSemanticSettings::default(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let QueryBody::Select(select) = &resolved.body else {
        panic!("select")
    };
    let mut expression = &select.projection[0].expr;
    for precision in [3, 4] {
        let ExprKind::Cast {
            expr,
            target,
            decimal_overflow_policy,
            cast_mode,
        } = &expression.kind
        else {
            panic!("explicit array conversion")
        };
        assert_eq!(
            *cast_mode,
            Some(novarocks_scalar_types::TrinoCastMode::Explicit)
        );
        assert_eq!(
            *decimal_overflow_policy,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError
        );
        let DataType::List(field) = target else {
            panic!("array target")
        };
        assert_eq!(field.data_type(), &DataType::Decimal128(precision, 0));
        assert_eq!(expression.value_type.data_type(), target);
        expression = expr;
    }
    let DataType::List(field) = expression.value_type.data_type() else {
        panic!("original array")
    };
    assert_eq!(field.data_type(), &DataType::Int32);
    // Analysis preserves the boundary. Its actual runtime capability is
    // still checked by the prepared conversion author during lowering.
}

#[test]
fn nested_decimal_cast_admits_array_map_and_row_child_conversion() {
    use novarocks_scalar_types::TrinoCastMode;

    for (name, mode) in [
        ("CAST", TrinoCastMode::Explicit),
        ("TRY_CAST", TrinoCastMode::Try),
    ] {
        for (source, target, child) in [
            ("ARRAY[DECIMAL '123.5']", "ARRAY(DECIMAL(3,0))", 0),
            ("ROW(DECIMAL '123.5')", "ROW(a DECIMAL(3,0))", 0),
            (
                "MAP(ARRAY[1], ARRAY[DECIMAL '123.5'])",
                "MAP(INTEGER, DECIMAL(3,0))",
                1,
            ),
        ] {
            let sql = format!("SELECT {name}({source} AS {target})");
            let expression = analyze_projection_expr(sql_catalog![Collection], &sql).unwrap();
            assert!(
                matches!(expression.kind, ExprKind::Cast { cast_mode: Some(actual), .. } if actual == mode),
                "{sql}"
            );
            assert_eq!(
                expression.value_type.child_at(child).unwrap().data_type(),
                &DataType::Decimal128(3, 0),
                "{sql}"
            );
            assert_eq!(
                expression.value_type.nullable(),
                mode == TrinoCastMode::Try,
                "{sql}"
            );
        }
    }
}

#[test]
fn internal_integer_columns_have_no_binary_arithmetic_overload() {
    let catalog = UnaryInputCatalog {
        key_type: DataType::FixedSizeBinary(16),
        nullable: false,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::LargeInt),
    };
    for sql in [
        "select k + 1 from unary_input",
        "select k - k from unary_input",
        "select cast(1 as decimal(38,15)) + k from unary_input",
        "select k - cast(1 as decimal(38,15)) from unary_input",
        "select cast(0 as decimal(38,37)) + k from unary_input",
        "select cast(1 as decimal(38,15)) * k from unary_input",
        "select cast(1 as decimal(38,15)) / k from unary_input",
        "select cast(1 as decimal(38,15)) % k from unary_input",
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let error =
            super::super::analyze(sql_catalog![Numeric], &query, &catalog, "default").unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch,
            "{sql}"
        );
        assert!(
            error.message().starts_with("operator ")
                && error.message().contains("does not accept")
                && error.message().to_ascii_lowercase().contains("largeint"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn unavailable_builtin_is_explicitly_rejected_before_false_filter_pruning() {
    analyze_projection_expr(
        sql_catalog![Numeric, Text, Collection],
        "select reverse(ARRAY[1,2]) where false",
    )
    .unwrap();
    let cosh = analyze_projection_expr(
        sql_catalog![Numeric, Text, Collection],
        "select cosh(1) where false",
    )
    .unwrap_err();
    assert!(cosh.contains("builtin.scalar/cosh/(f64)->f64"), "{cosh}");
    assert!(cosh.contains("has no installed implementation"), "{cosh}");
    let unknown = analyze_projection_expr(
        sql_catalog![Numeric, Text, Collection],
        "select not_an_advertised_builtin(1) where false",
    )
    .unwrap_err();
    assert!(unknown.contains("Unknown function"), "{unknown}");
}

#[test]
fn authoritative_lowering_retains_alias_and_non_row_boundaries() {
    for (sql, expected) in [
        ("select every(true)", "bool_and"),
        ("select max_by(1,2)", "max_by"),
    ] {
        let typed =
            analyze_projection_expr(sql_catalog![Numeric, Value, Window, Aggregate], sql).unwrap();
        let ExprKind::AggregateCall { name, resolved, .. } = typed.kind else {
            panic!("{sql}: expected aggregate boundary")
        };
        assert_eq!(name, expected);
        assert_eq!(resolved.kind, novarocks_functions::FunctionKind::Aggregate);
        assert_eq!(
            resolved.semantics.intrinsic_row_error,
            novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated
        );
    }
    let typed = analyze_projection_expr(
        sql_catalog![Numeric, Value, Window, Aggregate],
        "select row_number() over ()",
    )
    .unwrap();
    let ExprKind::WindowCall { binding, .. } = typed.kind else {
        panic!("expected window boundary")
    };
    assert_eq!(binding.kind, novarocks_functions::FunctionKind::Window);
    assert_eq!(
        binding.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated
    );
    let typeof_call = analyze_projection_expr(
        sql_catalog![Numeric, Value, Window, Aggregate],
        "select typeof(cast(1 as tinyint))",
    )
    .unwrap();
    assert_eq!(
        typeof_argument(&typeof_call).value_type.data_type(),
        &DataType::Int8
    );
    let negation = analyze_projection_expr(
        sql_catalog![Numeric, Value, Window, Aggregate],
        "select -cast(1 as smallint)",
    )
    .unwrap();
    let operand = crate::common::negation::typed_operand(&negation)
        .expect("unary minus selects the dedicated scalar operator");
    assert_eq!(negation.value_type, operand.value_type);
    assert!(matches!(
        operand.kind,
        ExprKind::Cast {
            target: DataType::Int16,
            ..
        }
    ));
    assert!(matches!(
        analyze_projection_expr(
            sql_catalog![Numeric, Value, Window, Aggregate],
            "select case when true then 1 else 2 end"
        )
        .unwrap()
        .kind,
        ExprKind::Case { .. }
    ));
    // Existing grouping-marker tests prove GROUPING is replaced by exact ColumnId.
}

#[test]
fn full_outer_using_freezes_the_common_decimal_type_and_operand_conversions() {
    use crate::analysis::ExprKind;
    use novarocks_scalar_types::TrinoCastMode;

    let sql = "SELECT k AS merged FROM (SELECT CAST(1 AS DECIMAL(3,0)) k) l FULL OUTER JOIN (SELECT CAST(1000 AS BIGINT) k) r USING(k)";
    let resolved = resolve_call_policy_query(sql);
    let QueryBody::Select(select) = resolved.body else {
        panic!("expected a SELECT");
    };
    let Some(crate::analysis::Relation::Join(join)) = &select.from else {
        panic!("expected a join");
    };
    let typed = join.using[0].value.clone();
    let common_type = DataType::Decimal128(19, 0);
    assert_eq!(typed.value_type.data_type(), &common_type);
    let ExprKind::FunctionCall {
        name,
        args,
        binding,
        ..
    } = typed.kind
    else {
        panic!("expected synthesized COALESCE: {sql}");
    };
    assert_eq!(name, "coalesce");
    assert_eq!(args.len(), 2);
    assert!(
        binding
            .selected
            .argument_types
            .iter()
            .all(|arg| matches!(arg,
                novarocks_functions::FunctionArgumentType::Value(value)
                    if value.data_type() == &common_type
            ))
    );
    for (arg, original_type) in args
        .iter()
        .zip([DataType::Decimal128(3, 0), DataType::Int64])
    {
        let ExprKind::Cast {
            cast_mode: Some(TrinoCastMode::Implicit),
            expr,
            target,
            ..
        } = &arg.kind
        else {
            panic!("expected widening implicit cast: {arg:?}");
        };
        assert!(matches!(expr.kind, ExprKind::ColumnRef { .. }));
        assert_eq!(expr.value_type.data_type(), &original_type);
        assert_eq!(target, &common_type);
    }
}

fn resolve_call_policy_query(sql: &str) -> crate::analysis::ResolvedQuery {
    let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    super::super::analyze_with_function_catalog_and_sql_semantics(
        query,
        &EmptyCatalog,
        "default",
        sql_catalog![Numeric, Collection, Value, Window, Aggregate],
        &crate::sql_mode::SqlSemanticSettings::default(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap_or_else(|error| panic!("{sql}: {error}"))
    .0
}

fn expression_call_binding(expression: &TypedExpr) -> &crate::binding::SqlFunctionBinding {
    match &expression.kind {
        ExprKind::FunctionCall { binding, .. } => binding,
        ExprKind::AggregateCall { resolved, .. } => resolved,
        ExprKind::WindowCall {
            binding,
            aggregate_binding,
            ..
        } => {
            if let Some(aggregate) = aggregate_binding {
                assert!(std::ptr::eq(binding.resolved(), aggregate.resolved()));
                assert_eq!(
                    binding.decimal_overflow_policy(),
                    aggregate.decimal_overflow_policy()
                );
            }
            binding
        }
        ExprKind::Cast { expr, .. } | ExprKind::Nested(expr) => expression_call_binding(expr),
        other => panic!("expected an actual resolved call: {other:?}"),
    }
}

#[test]
fn query_policy_is_frozen_for_nested_scalar_aggregate_window_and_empty_array_calls() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let strict = "WITH SESSION sql_mode='ERROR_IF_OVERFLOW'";
    let relaxed = "WITH SESSION sql_mode=32";
    for expression in [
        "abs(1)",
        "max(1)",
        "row_number() OVER ()",
        "sum(1) OVER ()",
        "CAST([] AS ARRAY<INT>)",
    ] {
        for (root, expected) in [(strict, ReportError), (relaxed, OutputNull)] {
            let sql = format!("{root} SELECT {expression} AS x FROM (SELECT {expression} AS y) q");
            let query = resolve_call_policy_query(&sql);
            let QueryBody::Select(select) = &query.body else {
                panic!("select");
            };
            let Some(crate::analysis::Relation::Subquery { query: inner, .. }) = &select.from
            else {
                panic!("derived query");
            };
            let QueryBody::Select(inner) = &inner.body else {
                panic!("inner select");
            };
            let outer = expression_call_binding(&select.projection[0].expr);
            let inner = expression_call_binding(&inner.projection[0].expr);
            assert_eq!(outer.decimal_overflow_policy(), expected, "{sql}");
            assert_eq!(inner.decimal_overflow_policy(), expected, "{sql}");
            assert_eq!(outer.function_id, inner.function_id, "{sql}");
            assert_eq!(outer.selected, inner.selected, "{sql}");
            // The same query policy preserves equal binding facts at both call sites.
            assert_eq!(outer, inner, "{sql}");
        }
    }
}

#[test]
fn unnest_and_nested_array_calls_inherit_query_policy() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let strict = "WITH SESSION sql_mode='ERROR_IF_OVERFLOW'";
    let relaxed = "WITH SESSION sql_mode=32";
    for (root, expected) in [(strict, ReportError), (relaxed, OutputNull)] {
        let sql = format!(
            "{root} SELECT abs(u.x) AS x FROM (SELECT [1] AS a) q CROSS JOIN UNNEST(q.a) AS u(x)"
        );
        let query = resolve_call_policy_query(&sql);
        let QueryBody::Select(select) = &query.body else {
            panic!("select");
        };
        let Some(crate::analysis::Relation::Join(join)) = &select.from else {
            panic!("join");
        };
        let crate::analysis::Relation::Unnest(unnest) = &join.right else {
            panic!("unnest");
        };
        assert_eq!(unnest.binding.decimal_overflow_policy(), expected, "{sql}");
        assert_eq!(
            expression_call_binding(&select.projection[0].expr).decimal_overflow_policy(),
            expected,
            "{sql}"
        );
        let crate::analysis::Relation::Subquery { query: inner, .. } = &join.left else {
            panic!("derived query");
        };
        let QueryBody::Select(inner) = &inner.body else {
            panic!("inner select");
        };
        assert_eq!(
            expression_call_binding(&inner.projection[0].expr).decimal_overflow_policy(),
            expected,
            "{sql}"
        );
    }
}
#[test]
fn implicit_common_numeric_coercions_preserve_nonnull_literals_before_folding() {
    use novarocks_scalar_types::{FunctionValueType, TrinoCastMode};
    let control = crate::compiler::SqlCompileControl::unbounded();
    for sql in [
        "SELECT 0.1 = 0.25",
        "SELECT 0.1 IN (0.25)",
        "SELECT 0.1 BETWEEN 0.25 AND 0.75",
        "SELECT CASE 0.1 WHEN 0.25 THEN 1 ELSE 0 END",
    ] {
        let query = resolve_call_policy_query(sql);
        let QueryBody::Select(select) = &query.body else {
            panic!("SELECT")
        };
        let output = &select.projection[0].expr;
        let coerced = comparison_operands(output)[0];
        if !matches!(output.kind, ExprKind::Case { .. }) {
            assert!(!output.value_type.nullable(), "{sql}");
        }
        assert_eq!(
            coerced.value_type,
            FunctionValueType::new(DataType::Decimal128(2, 2), false),
            "{sql}"
        );
        let ExprKind::Cast {
            cast_mode: Some(TrinoCastMode::Implicit),
            expr,
            target,
            ..
        } = &coerced.kind
        else {
            panic!("real CAST")
        };
        assert_eq!(
            expr.value_type,
            FunctionValueType::new(DataType::Decimal128(1, 1), false)
        );
        assert_eq!(target, &DataType::Decimal128(2, 2));
        novarocks_functions::PreparedCastRecipe::try_new_trino(
            &expr.value_type,
            &coerced.value_type,
            TrinoCastMode::Implicit,
            &control,
        )
        .expect("real prepared cast accepts the common-type producer declaration");
    }
    let query = resolve_call_policy_query("SELECT 0.25 = 0.75");
    let QueryBody::Select(select) = &query.body else {
        panic!("SELECT")
    };
    let output = &select.projection[0].expr;
    assert!(
        !output.value_type.nullable(),
        "equal carriers need no new row operation"
    );
    let Some((BinOp::Eq, [left, right])) = crate::common::binary_operator::typed_comparison(output)
    else {
        panic!("comparison")
    };
    assert!(matches!(left.kind, ExprKind::Literal(_)));
    assert!(matches!(right.kind, ExprKind::Literal(_)));
}

#[test]
fn decimal_sink_guard_comparison_preserves_the_numeric_literal_cast_contract() {
    use novarocks_scalar_types::FunctionValueType;
    let query = resolve_call_policy_query(
        "SELECT ABS(CAST(99999999.9949 AS DECIMAL(13,4))) > 99999999.9999",
    );
    let QueryBody::Select(select) = &query.body else {
        panic!("SELECT")
    };
    let Some((BinOp::Lt, [right, _])) =
        crate::common::binary_operator::typed_comparison(&select.projection[0].expr)
    else {
        panic!("comparison")
    };
    assert_eq!(
        right.value_type,
        FunctionValueType::new(DataType::Decimal128(13, 4), false)
    );
    let ExprKind::Cast {
        expr,
        cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
        target: DataType::Decimal128(13, 4),
        ..
    } = &right.kind
    else {
        panic!("literal's genuine common-type CAST")
    };
    assert_eq!(
        expr.value_type,
        FunctionValueType::new(DataType::Decimal128(12, 4), false)
    );
}

mod aggregate_state_source;
mod signed_cast_nullability;

/// Inspect the original typed key beside the coerced comparison and the
/// null-extended fields. SQL results alone cannot distinguish these stages.
#[test]
fn nearest_keeps_the_authored_operand_and_the_direction_of_the_candidate() {
    use crate::analysis::Relation;
    use crate::common::binary_operator::typed_comparison;
    for (expression, op, ascending) in [
        ("q.k <= t.k", BinOp::Le, false),
        ("t.k > q.k", BinOp::Lt, false),
        ("q.k > t.k", BinOp::Lt, true),
        ("t.k <= q.k", BinOp::Le, true),
    ] {
        let sql = format!(
            "SELECT * FROM (VALUES DOUBLE '9007199254740994') t(k) LEFT JOIN NEAREST (FROM (VALUES BIGINT '9007199254740993') q(k) MATCH {expression}) best(price) ON TRUE"
        );
        let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let (resolved, _, _) = analyze(
            sql_catalog![Value, Numeric, Conversion, Window],
            &query,
            &EmptyCatalog,
            "default",
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let QueryBody::Select(select) = &resolved.body else {
            panic!("expected SELECT")
        };
        let Some(Relation::Join(join)) = &select.from else {
            panic!("expected JOIN")
        };
        let nearest = join.nearest.as_ref().unwrap();
        assert_eq!(nearest.ascending, ascending);
        assert!(!nearest.where_present);
        assert_eq!(nearest.key.value_type.data_type(), &DataType::Int64);
        let (actual, args) = typed_comparison(join.condition.as_ref().unwrap()).unwrap();
        assert_eq!(actual, op);
        for arg in args {
            assert_eq!(arg.value_type.data_type(), &DataType::Float64);
        }
        let [field] = nearest.output.as_slice() else {
            panic!("expected one right output")
        };
        assert!(field.value_type.nullable());
        assert_eq!(field.field_name.as_deref(), Some("price"));
        // The comparison normalizes > to <. The coerced candidate must
        // still refer to the field used by the uncoerced ranking key.
        for (index, arg) in args.iter().enumerate() {
            assert_eq!(
                crate::analysis::any_expression(arg, &|node| {
                    matches!(&node.kind, ExprKind::ColumnRef { column_id, .. } if *column_id == field.column_id)
                }),
                index == usize::from(ascending)
            );
        }
        assert!(
            matches!(&nearest.key.kind, ExprKind::ColumnRef { column_id, .. } if *column_id == field.column_id)
        );
        assert_eq!(resolved.output_columns.len(), 2);
        assert_eq!(
            resolved.output_columns[1].field_name.as_deref(),
            Some("price")
        );
    }
}

#[test]
fn nearest_records_one_subquery_per_occurrence_for_condition_and_key() {
    use crate::analysis::{Relation, any_expression};
    for (expression, count) in [
        ("IF(q.k IN (SELECT 1), 2, 1) <= t.k", 1),
        (
            "IF(q.k IN (SELECT q.k FROM (VALUES 1) q(k)), 2, 1) <= t.k",
            1,
        ),
        ("q.k + (SELECT 0) + (SELECT 0) <= t.k", 2),
    ] {
        let sql = format!(
            "SELECT t.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH {expression}) ON TRUE"
        );
        let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let (resolved, _, _) = analyze(
            sql_catalog![Value, Aggregate, Numeric, Collection, Window, System],
            &query,
            &EmptyCatalog,
            "default",
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let QueryBody::Select(select) = &resolved.body else {
            panic!("expected SELECT")
        };
        let Some(Relation::Join(join)) = &select.from else {
            panic!("expected JOIN")
        };
        let nearest = join.nearest.as_ref().unwrap();
        assert!(nearest.where_present);
        assert_eq!(join.subqueries.len(), count);
        let mut ids = std::collections::HashSet::new();
        for request in &join.subqueries {
            let id = request.output_column.column_id;
            assert!(ids.insert(id));
            assert!(request.outer_columns.is_empty());
            for expr in [join.condition.as_ref().unwrap(), &nearest.key] {
                assert!(any_expression(
                    expr,
                    &|e| matches!(&e.kind, ExprKind::ColumnRef { column_id, .. } if *column_id == id)
                ));
                assert!(!any_expression(expr, &|e| matches!(
                    &e.kind,
                    ExprKind::SubqueryPlaceholder { .. }
                )));
            }
        }
    }
}
